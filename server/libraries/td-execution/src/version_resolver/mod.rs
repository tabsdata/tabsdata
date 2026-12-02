//
// Copyright 2026 Tabsdata Inc.
//

//! Logical-version resolver over the LTDV timeline
//! (`logical_table_data_versions`). Plan-build pins logical ids on the
//! dependency-binding rows, so the resolver hands out LTDVs directly.
//!
//! ### Versions semantics
//!
//! | Version op            | resolution                                                                  |
//! |-----------------------|-----------------------------------------------------------------------------|
//! | `None`                | latest LTDV at `triggered_on` in the timeline                               |
//! | `Single(Head(0))`     | identical to `None`                                                         |
//! | `Single(Head(-k))`    | (k+1)-th most recent LTDV                                                   |
//! | `Single(Initial(k))`  | (k+1)-th oldest LTDV                                                        |
//! | `Single(Fixed(id))`   | the LTDV identity row for `id` (active view)                                |
//! | `Range` / `List`      | composed from the single-version cases                                      |
//! | `New`                 | LTDVs after where the last not-Canceled/Yanked run left the table           |
//! | `New` from a version  | `New`, minus the LTDVs older than an id or `INITIAL~k`                      |
//! | `New` with a batch    | the oldest `batch` LTDVs of `New`                                           |
//!
//! A run leaves a table after the newest LTDV it read through a `New`
//! dependency of the function version it ran, the one in that dependency's
//! last version slot. A run that read none that way leaves it after the
//! newest LTDV it could see, its own plan's unpinned write excluded.
//!
//! ### Canceled/Yanked-produced LTDVs disappear
//!
//! The planner pins the latest LTDV whatever its producer's status; the
//! dispatcher's readiness and initial-status queries judge what that status
//! means. A Canceled/Yanked *producer* produced no data, so its LTDV
//! disappears from every read: all go through one timeline over
//! `logical_table_data_versions__active`, at `triggered_on` and without the
//! plan's own unpinned write. `Head(0)` falls back to the previous live
//! version, `Initial(k)` counts live versions only, and a `Fixed` id of such
//! an LTDV, pinned or starting a `New`, resolves to
//! `FixedTableDataVersionsNotFound`. A cancel reaches every unfinished run
//! reading the cancelled run's outputs, so no live run read such an LTDV: a
//! previous run's `New` read of one is `ConsumedVersionNotLive`.

use td_database::access::{AccessMode, SeesProjectRows};

use derive_builder::Builder;
use itertools::Itertools;
use std::collections::{HashMap, HashSet};
use std::num::NonZeroU32;
use std::ops::Deref;
use std::slice;
use td_database::domain::{Apiserver, DomainConnection};
use td_error::DisplayVec;
use td_error::{TdError, td_error};
use td_objects::dxo::function::FunctionDB;
use td_objects::dxo::logical::{
    ActiveLogicalTableDataVersionDB, LogicalFunctionRunDB, LogicalFunctionRunInputDB,
};
use td_objects::types::basic::{
    AtTime, DependencyPos, ExecutionId, FunctionId, LogicalTableDataVersionId, TableId,
};
use td_objects::types::table_ref::{NewFrom, Version, Versions};
use td_queries::{DataVersion, Queries, Since, Without};

#[td_error]
pub enum VersionResolverError {
    #[error("Could not find the following logical table data versions: [{0}]")]
    FixedTableDataVersionsNotFound(DisplayVec<LogicalTableDataVersionId>) = 0,
    #[error("In a range, the left version must be older than the right version.")]
    InvalidRange(Versions),
    #[error("The previous run read the logical table data version {0}, which is no longer live.")]
    ConsumedVersionNotLive(LogicalTableDataVersionId) = 5000,
}

#[derive(Clone, Copy, Default)]
pub enum PreviousRun<'a> {
    #[default]
    Lookup,
    Known(Option<&'a LogicalFunctionRunDB>),
}

#[derive(Builder)]
#[builder(build_fn(error = "TdError"))]
pub struct VersionResolver<'a> {
    function_id: &'a FunctionId,
    table_id: &'a TableId,
    versions: &'a Versions,
    triggered_on: &'a AtTime,
    #[builder(default)]
    before_execution: Option<&'a ExecutionId>,
    #[builder(default)]
    previous_run: PreviousRun<'a>,
    #[builder(default = "false")]
    error_on_desc_range: bool,
}

impl<'a> VersionResolver<'a> {
    pub fn builder() -> VersionResolverBuilder<'a> {
        VersionResolverBuilder::default()
    }

    /// What `Versions::None` resolves to, for each of `tables` at once: its
    /// newest active version at `triggered_on` (excluding `before_execution`
    /// when given), when it has one.
    pub async fn resolve_heads<S: SeesProjectRows, M: AccessMode>(
        conn: &mut DomainConnection<Apiserver, S, M>,
        tables: &[TableId],
        triggered_on: &AtTime,
        before_execution: Option<&ExecutionId>,
    ) -> Result<HashMap<TableId, ActiveLogicalTableDataVersionDB>, TdError> {
        let heads: Vec<ActiveLogicalTableDataVersionDB> = conn
            .timeline()
            .heads_at(triggered_on, tables)
            .without(before_execution)
            .fetch_all()
            .await?;
        Ok(heads
            .into_iter()
            .map(|ltdv| (ltdv.table_id, ltdv))
            .collect())
    }

    /// Resolves the requested versions to LTDV rows.
    ///
    /// Returns one entry per requested version; the entry is `None` when
    /// the requested coordinate doesn't exist (e.g. an `Initial(0)` on an
    /// empty timeline).
    pub async fn resolve<S: SeesProjectRows, M: AccessMode>(
        &self,
        conn: &mut DomainConnection<Apiserver, S, M>,
    ) -> Result<Vec<Option<ActiveLogicalTableDataVersionDB>>, TdError> {
        let resolved = match self.versions {
            Versions::None | Versions::Single(Version::Head(_) | Version::Initial(_)) => {
                vec![
                    self.timeline(conn)
                        .fetch_optional::<ActiveLogicalTableDataVersionDB>(self.versions)
                        .await?,
                ]
            }
            Versions::Single(Version::Fixed(ltdv_id)) => {
                let ltdv = self.fetch_ftdv_for_fixed(conn, ltdv_id).await?;
                vec![Some(ltdv)]
            }
            Versions::List(versions) => self.resolve_list(conn, versions).await?,
            Versions::Range(_, _) => self.resolve_range(conn).await?,
            Versions::New { from, batch } => self.resolve_new(conn, from.as_ref(), *batch).await?,
        };

        Ok(resolved)
    }

    /// Reads the active view, so a pin to a Canceled/Yanked-produced LTDV
    /// (or a missing id) yields the not-found domain error — callers like
    /// register-time validation match on it.
    async fn fetch_ftdv_for_fixed<S: SeesProjectRows, M: AccessMode>(
        &self,
        conn: &mut DomainConnection<Apiserver, S, M>,
        ltdv_id: &LogicalTableDataVersionId,
    ) -> Result<ActiveLogicalTableDataVersionDB, TdError> {
        let ltdv = self
            .fetch_fixed(conn, slice::from_ref(ltdv_id))
            .await?
            .remove(ltdv_id)
            .ok_or_else(|| {
                VersionResolverError::FixedTableDataVersionsNotFound(vec![ltdv_id.clone()].into())
            })?;
        Ok(ltdv)
    }

    async fn fetch_fixed<S: SeesProjectRows, M: AccessMode>(
        &self,
        conn: &mut DomainConnection<Apiserver, S, M>,
        ids: &[LogicalTableDataVersionId],
    ) -> Result<HashMap<LogicalTableDataVersionId, ActiveLogicalTableDataVersionDB>, TdError> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        let versions = Versions::List(ids.iter().cloned().map(Version::Fixed).collect());
        Ok(self
            .timeline(conn)
            .fetch_all::<ActiveLogicalTableDataVersionDB>(&versions)
            .await?
            .into_iter()
            .map(|ltdv| (ltdv.id.clone(), ltdv))
            .collect())
    }

    /// Resolve a Fixed LTDV id to its `Head(-offset)` position in the
    /// partition's timeline at `self.triggered_on`.
    async fn fixed_to_head_offset<S: SeesProjectRows, M: AccessMode>(
        &self,
        conn: &mut DomainConnection<Apiserver, S, M>,
        ltdv_id: &LogicalTableDataVersionId,
    ) -> Result<Version, TdError> {
        let rn = self
            .timeline(conn)
            .fetch_relative_offset::<ActiveLogicalTableDataVersionDB>(&Version::Fixed(
                ltdv_id.clone(),
            ))
            .await?
            .ok_or_else(|| {
                VersionResolverError::FixedTableDataVersionsNotFound(vec![ltdv_id.clone()].into())
            })?;
        Ok(Version::Head(-((rn - 1) as isize)))
    }

    async fn resolve_list<S: SeesProjectRows, M: AccessMode>(
        &self,
        conn: &mut DomainConnection<Apiserver, S, M>,
        versions: &[Version],
    ) -> Result<Vec<Option<ActiveLogicalTableDataVersionDB>>, TdError> {
        let mut resolved = vec![None; versions.len()];
        let mut fixed = Vec::new();
        let mut head = Vec::new();
        let mut initial = Vec::new();
        for (index, version) in versions.iter().enumerate() {
            match version {
                Version::Fixed(id) => fixed.push((index, id)),
                Version::Head(back) if *back <= 0 => head.push((index, *back)),
                Version::Initial(forward) if *forward >= 0 => initial.push((index, *forward)),
                Version::Head(_) | Version::Initial(_) => {}
            }
        }

        if !fixed.is_empty() {
            let ids: Vec<LogicalTableDataVersionId> =
                fixed.iter().map(|(_, id)| (*id).clone()).collect();
            let by_id = self.fetch_fixed(conn, &ids).await?;
            let mut not_found = Vec::new();
            for (index, id) in fixed {
                match by_id.get(id) {
                    Some(ltdv) => resolved[index] = Some(ltdv.clone()),
                    None => not_found.push(id.clone()),
                }
            }
            if !not_found.is_empty() {
                Err(VersionResolverError::FixedTableDataVersionsNotFound(
                    not_found.into(),
                ))?
            }
        }

        if let Some((&(_, oldest), &(_, newest))) =
            head.iter().minmax_by_key(|(_, b)| *b).into_option()
        {
            let mut found: Vec<ActiveLogicalTableDataVersionDB> = self
                .timeline(conn)
                .fetch_all(&Versions::Range(
                    Version::Head(oldest),
                    Version::Head(newest),
                ))
                .await?;
            found.reverse();
            for (index, back) in head {
                resolved[index] = found.get((newest - back) as usize).cloned();
            }
        }

        if let Some((&(_, oldest), &(_, newest))) =
            initial.iter().minmax_by_key(|(_, f)| *f).into_option()
        {
            let found: Vec<ActiveLogicalTableDataVersionDB> = self
                .timeline(conn)
                .fetch_all(&Versions::Range(
                    Version::Initial(oldest),
                    Version::Initial(newest),
                ))
                .await?;
            for (index, forward) in initial {
                resolved[index] = found.get((forward - oldest) as usize).cloned();
            }
        }

        Ok(resolved)
    }

    /// Fixed boundaries convert to Head offsets first; the result is padded
    /// with `None` when the timeline is shorter than the requested range.
    async fn resolve_range<S: SeesProjectRows, M: AccessMode>(
        &self,
        conn: &mut DomainConnection<Apiserver, S, M>,
    ) -> Result<Vec<Option<ActiveLogicalTableDataVersionDB>>, TdError> {
        let (from, to) = match self.versions {
            Versions::Range(f, t) => (f, t),
            _ => unreachable!(),
        };

        let relative_from = match from {
            Version::Fixed(id) => self.fixed_to_head_offset(conn, id).await?,
            _ => from.clone(),
        };
        let relative_to = match to {
            Version::Fixed(id) => self.fixed_to_head_offset(conn, id).await?,
            _ => to.clone(),
        };

        // Descending ranges are best-effort (empty list) unless the caller
        // opted into `error_on_desc_range` (register-time validation).
        let is_desc_range = match (&relative_from, &relative_to) {
            (Version::Head(f), Version::Head(t)) => f > t,
            (Version::Initial(f), Version::Initial(t)) => f > t,
            _ => false,
        };
        if is_desc_range {
            if self.error_on_desc_range {
                Err(VersionResolverError::InvalidRange(self.versions.clone()))?
            }
            return Ok(vec![]);
        }

        let substituted = Versions::Range(relative_from.clone(), relative_to.clone());
        let mut found = self
            .timeline(conn)
            .fetch_all::<ActiveLogicalTableDataVersionDB>(&substituted)
            .await?
            .into_iter()
            .map(Some)
            .collect::<Vec<_>>();

        let found_size = found.len();
        match (&relative_from, &relative_to) {
            (Version::Head(f), Version::Head(t)) => {
                let range_size = (t - f).unsigned_abs() + 1;
                if range_size > found_size {
                    found.resize(range_size, None);
                    found.rotate_right(range_size - found_size);
                }
            }
            (Version::Initial(f), Version::Initial(t)) => {
                let range_size = (t - f).unsigned_abs() + 1;
                if range_size > found_size {
                    found.resize(range_size, None);
                }
            }
            _ => {
                // Mixed Head/Initial bounds don't define a deterministic
                // range size; leave the result as-is.
            }
        }
        Ok(found)
    }

    /// `Versions::New`: the LTDVs after where the requesting function's
    /// previous not-Canceled/Yanked run left this table, oldest first. The
    /// previous run is the prior LFR for `self.function_id`: LFRs partition on
    /// the function actually running, while `executions` partitions on the
    /// plan's trigger function, so only the LFR source surfaces a downstream
    /// consumer's prior runs. With `from`, the LTDVs older than `from` are
    /// left out; with `batch`, only the oldest `batch` are read.
    async fn resolve_new<S: SeesProjectRows, M: AccessMode>(
        &self,
        conn: &mut DomainConnection<Apiserver, S, M>,
        from: Option<&NewFrom>,
        batch: Option<NonZeroU32>,
    ) -> Result<Vec<Option<ActiveLogicalTableDataVersionDB>>, TdError> {
        let from = match from {
            None => None,
            Some(NewFrom::Fixed(id)) => Some(self.fetch_ftdv_for_fixed(conn, id).await?),
            Some(NewFrom::Initial(forward)) => {
                let initial = self
                    .timeline(conn)
                    .fetch_optional::<ActiveLogicalTableDataVersionDB>(&Versions::Single(
                        Version::Initial(*forward),
                    ))
                    .await?;
                match initial {
                    Some(initial) => Some(initial),
                    None => return Ok(vec![]),
                }
            }
        };

        let looked_up;
        let last_lfr = match self.previous_run {
            PreviousRun::Lookup => {
                looked_up = conn
                    .logical_runs()
                    .previous_for_function_at(self.function_id, self.triggered_on)
                    .await?;
                looked_up.as_ref()
            }
            PreviousRun::Known(last) => last,
        };

        let consumed = match last_lfr {
            Some(last) => self.consumed_by(conn, last).await?,
            None => None,
        };

        let since = Since {
            after: consumed.as_ref(),
            from: from.as_ref(),
            limit: batch.map(|batch| u64::from(batch.get())),
        };
        Ok(self
            .timeline(conn)
            .fetch_since::<ActiveLogicalTableDataVersionDB>(since)
            .await?
            .into_iter()
            .map(Some)
            .collect())
    }

    async fn consumed_by<S: SeesProjectRows, M: AccessMode>(
        &self,
        conn: &mut DomainConnection<Apiserver, S, M>,
        last: &LogicalFunctionRunDB,
    ) -> Result<Option<ActiveLogicalTableDataVersionDB>, TdError> {
        let inputs: Vec<LogicalFunctionRunInputDB> = conn.fetch_all(&last.id).await?;
        if let Some(read) = self.newest_read_through_new(conn, last, &inputs).await? {
            return Ok(Some(read));
        }
        self.newest_given(conn, last, &inputs).await
    }

    async fn newest_read_through_new<S: SeesProjectRows, M: AccessMode>(
        &self,
        conn: &mut DomainConnection<Apiserver, S, M>,
        last: &LogicalFunctionRunDB,
        inputs: &[LogicalFunctionRunInputDB],
    ) -> Result<Option<ActiveLogicalTableDataVersionDB>, TdError> {
        let function: FunctionDB = conn.timeline().fetch_one(&last.function_version_id).await?;
        let new_positions: HashSet<DependencyPos> = conn
            .dependencies()
            .active_for_function_at(
                &last.function_id,
                &AtTime::from(function.interval.valid_from),
            )
            .await?
            .into_iter()
            .filter(|dependency| dependency.table_id == *self.table_id)
            .filter(|dependency| matches!(dependency.table_versions.deref(), Versions::New { .. }))
            .map(|dependency| dependency.dep_pos)
            .collect();
        let last_slots: Vec<LogicalTableDataVersionId> = inputs
            .iter()
            .filter_map(|input| {
                let pos = input.requirement_dependency_pos?;
                let id = input.requirement_logical_table_data_version_id.as_ref()?;
                new_positions
                    .contains(&pos)
                    .then_some((pos, (*input.requirement_version_pos, id)))
            })
            .into_grouping_map()
            .max_by_key(|_, (slot, _)| *slot)
            .into_values()
            .map(|(_, id)| id.clone())
            .collect();
        let live = self.fetch_fixed(conn, &last_slots).await?;
        let read: Vec<&ActiveLogicalTableDataVersionDB> = last_slots
            .into_iter()
            .map(|id| {
                live.get(&id)
                    .ok_or(VersionResolverError::ConsumedVersionNotLive(id))
            })
            .try_collect()?;
        Ok(read
            .into_iter()
            .max_by(|a, b| (&a.triggered_on, &a.id).cmp(&(&b.triggered_on, &b.id)))
            .cloned())
    }

    fn timeline<'c, S: SeesProjectRows, M: AccessMode>(
        &self,
        conn: &'c mut DomainConnection<Apiserver, S, M>,
    ) -> DataVersion<
        'a,
        &'c mut DomainConnection<Apiserver, S, M>,
        AtTime,
        TableId,
        Without<'a, ExecutionId>,
    > {
        conn.timeline()
            .at(self.triggered_on, self.table_id)
            .without(self.before_execution)
    }

    async fn newest_given<S: SeesProjectRows, M: AccessMode>(
        &self,
        conn: &mut DomainConnection<Apiserver, S, M>,
        last: &LogicalFunctionRunDB,
        inputs: &[LogicalFunctionRunInputDB],
    ) -> Result<Option<ActiveLogicalTableDataVersionDB>, TdError> {
        let mut recent: Vec<ActiveLogicalTableDataVersionDB> = conn
            .timeline()
            .at(&last.triggered_on, self.table_id)
            .fetch_all(&Versions::Range(Version::Head(-1), Version::Head(0)))
            .await?;
        let Some(newest) = recent.pop() else {
            return Ok(None);
        };
        let pinned = inputs.iter().any(|input| {
            input.requirement_dependency_pos.is_some()
                && input.requirement_logical_table_data_version_id.as_ref() == Some(&newest.id)
        });
        if newest.execution_id != last.execution_id || pinned {
            return Ok(Some(newest));
        }
        Ok(recent.pop())
    }
}

#[cfg(test)]
mod tests;
