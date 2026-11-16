//
// Copyright 2026 Tabsdata Inc.
//

use super::Locks;
use crate::sea_query::builder::SeaQueryExt;
use crate::sea_query::executor::SeaExecutor;
use sea_query::{Alias, Cond, Expr, ExprTrait, JoinType, Query, SelectStatement};
use sqlx::Error;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::OnceCell;

/// Each table of the current schema, once with every other table one of its
/// foreign keys references and whether deleting that parent row deletes the
/// table's rows with it, or once with none.
fn tables_and_parents() -> SelectStatement {
    let (table, key, parent) = (Alias::new("c"), Alias::new("k"), Alias::new("p"));
    let col = |of: &Alias, name: &str| Expr::col((of.clone(), Alias::new(name)));
    Query::select()
        .expr(col(&table, "relname").cast_as("text"))
        .expr(col(&parent, "relname").cast_as("text"))
        .expr(col(&key, "confdeltype").cast_as("text").eq("c"))
        .from_as(Alias::new("pg_class"), table.clone())
        .join_as(
            JoinType::LeftJoin,
            Alias::new("pg_constraint"),
            key.clone(),
            Cond::all()
                .add(col(&key, "conrelid").eq(col(&table, "oid")))
                .add(col(&key, "contype").cast_as("text").eq("f"))
                .add(col(&key, "confrelid").ne(col(&table, "oid"))),
        )
        .join_as(
            JoinType::LeftJoin,
            Alias::new("pg_class"),
            parent.clone(),
            col(&parent, "oid").eq(col(&key, "confrelid")),
        )
        .and_where(col(&table, "relkind").cast_as("text").is_in(["r", "p"]))
        .and_where(col(&table, "relnamespace").eq(Expr::cust("current_schema()::regnamespace")))
        .take()
}

#[derive(Debug)]
struct Ranked {
    name: String,
    rank: u32,
    parents: Vec<usize>,
    cascades: Vec<usize>,
}

/// Where each table of a schema comes in the order: by its depth under the
/// tables its foreign keys reference, then by name.
#[derive(Debug, Default)]
pub struct LockRanks {
    tables: Vec<Ranked>,
    by_name: HashMap<String, usize>,
}

impl LockRanks {
    /// From each table paired with a table one of its foreign keys
    /// references and whether that key cascades a delete, or with none.
    pub fn of(keys: impl IntoIterator<Item = (String, Option<String>, Option<bool>)>) -> Self {
        let mut ranks = Self::default();
        let mut edges = Vec::new();
        for (table, parent, cascades) in keys {
            let table = ranks.index(table);
            if let Some(parent) = parent {
                let parent = ranks.index(parent);
                if parent != table {
                    edges.push((table, parent, cascades.unwrap_or(false)));
                }
            }
        }
        for (table, parent, cascades) in edges {
            if !ranks.tables[table].parents.contains(&parent) {
                ranks.tables[table].parents.push(parent);
            }
            if cascades && !ranks.tables[parent].cascades.contains(&table) {
                ranks.tables[parent].cascades.push(table);
            }
        }
        let mut depths = vec![None; ranks.tables.len()];
        for table in 0..ranks.tables.len() {
            ranks.depth(table, &mut depths);
        }
        for table in 0..ranks.tables.len() {
            let mut parents = std::mem::take(&mut ranks.tables[table].parents);
            parents.sort_by(|a, b| ranks.key(*a).cmp(&ranks.key(*b)));
            ranks.tables[table].parents = parents;
        }
        ranks
    }

    async fn read<E: SeaExecutor>(executor: &mut E) -> Result<Self, Error> {
        let keys: Vec<(String, Option<String>, Option<bool>)> = tables_and_parents()
            .build_query_as()
            .fetch_all(executor)
            .await?;
        Ok(Self::of(keys))
    }

    fn index(&mut self, name: String) -> usize {
        if let Some(index) = self.by_name.get(&name) {
            return *index;
        }
        let index = self.tables.len();
        self.by_name.insert(name.clone(), index);
        self.tables.push(Ranked {
            name,
            rank: 0,
            parents: Vec::new(),
            cascades: Vec::new(),
        });
        index
    }

    /// A foreign-key cycle is cut where the walk meets a table it is still
    /// ranking.
    fn depth(&mut self, table: usize, depths: &mut [Option<u32>]) -> u32 {
        if let Some(depth) = depths[table] {
            return depth;
        }
        depths[table] = Some(0);
        let mut depth = 0;
        for parent in self.tables[table].parents.clone() {
            depth = Ord::max(depth, self.depth(parent, depths) + 1);
        }
        depths[table] = Some(depth);
        self.tables[table].rank = depth;
        depth
    }

    fn key(&self, table: usize) -> (u32, &str) {
        let ranked = &self.tables[table];
        (ranked.rank, &ranked.name)
    }

    /// The tables a delete of `table`'s rows reaches through cascading
    /// foreign keys, in the order.
    fn cascaded(&self, table: usize) -> Vec<usize> {
        let mut reached = Vec::new();
        let mut pending = self.tables[table].cascades.clone();
        while let Some(next) = pending.pop() {
            if next != table && !reached.contains(&next) {
                reached.push(next);
                pending.extend(self.tables[next].cascades.iter().copied());
            }
        }
        reached.sort_by(|a, b| self.key(*a).cmp(&self.key(*b)));
        reached
    }
}

/// A pool's ranks, read by the first of its units that locks a row.
#[derive(Debug, Clone, Default)]
pub struct SharedLockRanks(Arc<OnceCell<LockRanks>>);

/// The tables one unit has locked so far, against its pool's [`LockRanks`].
#[derive(Debug, Default)]
pub struct LockOrder {
    ranks: SharedLockRanks,
    taken: Vec<usize>,
    highest: Option<usize>,
}

impl LockOrder {
    pub(crate) fn sharing(ranks: SharedLockRanks) -> Self {
        Self {
            ranks,
            ..Self::default()
        }
    }

    /// Checks a statement of the unit behind `executor` that locks rows of
    /// `relation`; the inner error names the two tables it breaks the order
    /// between. A bare pool runs each statement on its own, and is not
    /// checked.
    pub async fn check<E: SeaExecutor>(
        executor: &mut E,
        relation: &str,
        locks: Locks,
    ) -> Result<Result<(), String>, Error> {
        let Some(order) = executor.lock_order() else {
            return Ok(Ok(()));
        };
        let shared = order.ranks.0.clone();
        let ranks = shared.get_or_try_init(|| LockRanks::read(executor)).await?;
        Ok(match executor.lock_order() {
            Some(order) => order.record(ranks, relation, locks),
            None => Ok(()),
        })
    }

    /// A locking read or an update locks rows of `relation`; a delete also
    /// the rows its cascading foreign keys delete. An insert locks the rows
    /// its foreign keys reference, parents in the order; the rows it adds
    /// are its own, which no other unit waits on.
    fn record(&mut self, ranks: &LockRanks, relation: &str, locks: Locks) -> Result<(), String> {
        let Some(&table) = ranks.by_name.get(relation) else {
            return Err(format!(
                "`{relation}` is not a table of the schema the lock order was read from"
            ));
        };
        match locks {
            Locks::Rows => self.take(ranks, table),
            Locks::Insert => {
                for &parent in &ranks.tables[table].parents {
                    self.take(ranks, parent)?;
                }
                Ok(())
            }
            Locks::Delete => {
                self.take(ranks, table)?;
                for child in ranks.cascaded(table) {
                    self.take(ranks, child)?;
                }
                Ok(())
            }
        }
    }

    /// The unit's first lock on a table must not come after one on a higher
    /// table; later locks on a table it already holds rows of are free, so a
    /// unit reports a table out of order once.
    fn take(&mut self, ranks: &LockRanks, table: usize) -> Result<(), String> {
        if self.taken.contains(&table) {
            return Ok(());
        }
        self.taken.push(table);
        if let Some(highest) = self.highest
            && ranks.key(table) < ranks.key(highest)
        {
            let (rank, name) = ranks.key(table);
            let (highest_rank, highest_name) = ranks.key(highest);
            return Err(format!(
                "`{name}` (rank {rank}) is locked after `{highest_name}` (rank {highest_rank}); \
                 lock parent tables first"
            ));
        }
        self.highest = Some(table);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ranks() -> LockRanks {
        LockRanks::of(
            [
                ("roles", None),
                ("users", None),
                ("sessions", Some("users")),
                ("users_roles", Some("users")),
                ("users_roles", Some("roles")),
            ]
            .map(|(table, parent)| (table.to_owned(), parent.map(str::to_owned), None)),
        )
    }

    #[test]
    fn parents_before_children_pass() {
        let ranks = ranks();
        let mut order = LockOrder::default();
        for table in ["roles", "users", "sessions", "users_roles"] {
            assert!(order.record(&ranks, table, Locks::Rows).is_ok());
        }
    }

    #[test]
    fn a_parent_after_a_child_fails_naming_both() {
        let ranks = ranks();
        let mut order = LockOrder::default();
        order.record(&ranks, "sessions", Locks::Rows).unwrap();
        let error = order.record(&ranks, "users", Locks::Rows).unwrap_err();
        assert!(
            error.contains("`users`") && error.contains("`sessions`"),
            "{error}"
        );
    }

    #[test]
    fn a_table_already_held_is_free() {
        let ranks = ranks();
        let mut order = LockOrder::default();
        order.record(&ranks, "users", Locks::Rows).unwrap();
        order.record(&ranks, "users_roles", Locks::Rows).unwrap();
        assert!(order.record(&ranks, "users", Locks::Rows).is_ok());
    }

    #[test]
    fn siblings_follow_their_names() {
        let ranks = ranks();
        let mut order = LockOrder::default();
        order.record(&ranks, "users_roles", Locks::Rows).unwrap();
        assert!(order.record(&ranks, "sessions", Locks::Rows).is_err());
    }

    #[test]
    fn an_insert_locks_its_parents() {
        let ranks = ranks();
        let mut order = LockOrder::default();
        order.record(&ranks, "sessions", Locks::Rows).unwrap();
        let error = order
            .record(&ranks, "users_roles", Locks::Insert)
            .unwrap_err();
        assert!(error.contains("`roles`"), "{error}");
    }

    #[test]
    fn an_insert_does_not_hold_its_own_table() {
        let ranks = ranks();
        let mut order = LockOrder::default();
        order.record(&ranks, "users", Locks::Insert).unwrap();
        order.record(&ranks, "users_roles", Locks::Insert).unwrap();
        assert!(order.record(&ranks, "roles", Locks::Rows).is_ok());
    }

    #[test]
    fn a_table_under_a_child_ranks_past_it() {
        let ranks = LockRanks::of(
            [
                ("a", None),
                ("b", Some("a")),
                ("c", Some("b")),
                ("c", Some("a")),
            ]
            .map(|(table, parent)| (table.to_owned(), parent.map(str::to_owned), None)),
        );
        let rank = |name: &str| ranks.tables[ranks.by_name[name]].rank;
        assert_eq!((rank("a"), rank("b"), rank("c")), (0, 1, 2));
    }

    #[test]
    fn a_delete_locks_what_it_cascades_to() {
        let ranks = LockRanks::of(
            [
                ("users", None, None),
                ("service_tokens", Some("users"), Some(false)),
                ("sessions", Some("users"), Some(true)),
                ("session_marks", Some("sessions"), Some(true)),
            ]
            .map(|(table, parent, cascades)| {
                (table.to_owned(), parent.map(str::to_owned), cascades)
            }),
        );
        let mut order = LockOrder::default();
        order.record(&ranks, "users", Locks::Delete).unwrap();
        let error = order
            .record(&ranks, "service_tokens", Locks::Rows)
            .unwrap_err();
        assert!(error.contains("`session_marks`"), "{error}");
        assert!(order.taken.contains(&ranks.by_name["sessions"]));
    }

    #[test]
    fn a_table_the_schema_lacks_fails() {
        let mut order = LockOrder::default();
        assert!(order.record(&ranks(), "nowhere", Locks::Rows).is_err());
    }
}
