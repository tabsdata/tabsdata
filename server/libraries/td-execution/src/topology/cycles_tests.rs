//
// Copyright 2026 Tabsdata Inc.
//

use crate::ExecutionPlan;
use crate::graph::CycleError;
use crate::test_utils::TestTransactionBy;
use crate::topology::tags::TagIndex;
use crate::topology::{FunctionState, ProjectTopology};
use std::collections::{HashMap, HashSet, VecDeque};
use td_error::TdError;
use td_objects::dxo::collection::{CollectionDB, CollectionInsertDB};
use td_objects::dxo::scd2_interval::Scd2Interval;
use td_objects::dxo::topology::{TopologyFunction, TopologyTable, TopologyTrigger};
use td_objects::test_utils::graph::version;
use td_objects::types::basic::{
    CollectionId, CollectionName, CollectionType, CollectionVersionId, Decorator, Description,
    Enabled, FunctionId, FunctionName, FunctionOnly, FunctionStatus, FunctionVersionId, GroupId,
    OverrideDisabledTrigger, Private, TableId, TableName, TableStatus, TableVersionId, TriggerId,
    TriggerStatus, TriggerVersionId, UserId,
};
use td_objects::types::plan::PlanOptions;

fn interval() -> Scd2Interval {
    version().interval
}

#[derive(Clone, Default)]
struct Net {
    collections: Vec<CollectionDB>,
    functions: Vec<TopologyFunction>,
    tables: Vec<TopologyTable>,
    triggers: Vec<TopologyTrigger>,
    parents: HashMap<FunctionId, FunctionId>,
}

impl Net {
    fn collection(&mut self, name: &str) -> CollectionId {
        let collection_id = CollectionId::default();
        self.collections.push(CollectionDB {
            base: CollectionInsertDB {
                id: CollectionVersionId::default(),
                collection_id,
                name: CollectionName::try_from(name).unwrap(),
                description: Description::default(),
                base_path: None,
                group_id: GroupId::default(),
                collection_type: CollectionType::DataFactory,
                connection_id: None,
                defined_by_id: UserId::default(),
            },
            project_id: version().project_id,
            interval: interval(),
        });
        collection_id
    }

    fn function(&mut self, collection: CollectionId, name: &str) -> FunctionId {
        let function_id = FunctionId::default();
        self.functions.push(TopologyFunction {
            id: FunctionVersionId::new(),
            function_id,
            collection_id: collection,
            name: FunctionName::try_from(name).unwrap(),
            decorator: Decorator::Transformer,
            status: FunctionStatus::Active,
            enabled: Enabled::TRUE,
            interval: interval(),
        });
        function_id
    }

    fn child(&mut self, parent: FunctionId, name: &str) -> FunctionId {
        let collection = self.row(&parent).collection_id;
        let child = self.function(collection, name);
        self.parents.insert(child, parent);
        child
    }

    fn row(&mut self, function: &FunctionId) -> &mut TopologyFunction {
        self.functions
            .iter_mut()
            .find(|f| f.function_id == *function)
            .unwrap()
    }

    fn table(&mut self, writer: FunctionId, status: TableStatus) -> TableId {
        let table_id = TableId::default();
        let function = self.row(&writer);
        let (collection_id, function_version_id) = (function.collection_id, function.id.clone());
        self.tables.push(TopologyTable {
            id: TableVersionId::default(),
            table_id,
            collection_id,
            name: TableName::try_from(format!("t{}", self.tables.len())).unwrap(),
            function_id: writer,
            function_version_id,
            function_param_pos: None,
            private: Private::FALSE,
            status,
            interval: interval(),
        });
        table_id
    }

    fn trigger(&mut self, table: TableId, function: FunctionId) {
        let table = self.tables.iter().find(|t| t.table_id == table).unwrap();
        self.triggers.push(TopologyTrigger {
            id: TriggerVersionId::default(),
            trigger_id: TriggerId::default(),
            function_id: function,
            trigger_by_function_id: table.function_id.into(),
            trigger_by_table_id: table.table_id,
            status: match table.status {
                TableStatus::Active => TriggerStatus::Active,
                _ => TriggerStatus::Frozen,
            },
            interval: interval(),
        });
    }

    fn adopt(&mut self, table: TableId, function: FunctionId) {
        let function_version_id = self.row(&function).id.clone();
        let table = self
            .tables
            .iter_mut()
            .find(|t| t.table_id == table)
            .unwrap();
        table.function_id = function;
        table.function_version_id = function_version_id;
        table.status = TableStatus::Active;
        for trigger in self
            .triggers
            .iter_mut()
            .filter(|t| t.trigger_by_table_id == table.table_id)
        {
            trigger.trigger_by_function_id = function.into();
            trigger.status = TriggerStatus::Active;
        }
    }

    fn feeds(&mut self, writer: FunctionId, function: FunctionId) {
        let table = self.table(writer, TableStatus::Active);
        self.trigger(table, function);
    }

    fn topology(&self) -> ProjectTopology {
        ProjectTopology::new(
            version(),
            self.collections.clone(),
            vec![],
            self.functions.clone(),
            TagIndex::with_parents(self.parents.clone()),
            self.tables.clone(),
            self.triggers.clone(),
            vec![],
        )
    }
}

fn refused(result: Result<(), TdError>) -> String {
    let err = result.expect_err("a cycle is refused");
    err.domain_err::<CycleError>();
    err.to_string()
}

/// What starting `start` runs under the check's model, whatever the edition:
/// everything downstream, every function counting but the frozen ones.
fn downstream_plan(
    topology: &ProjectTopology,
    start: &FunctionId,
) -> Result<(HashSet<FunctionId>, Option<ExecutionPlan>), TdError> {
    let active = |id: &FunctionId| {
        topology
            .functions
            .get(id)
            .is_some_and(|f| f.status == FunctionStatus::Active)
    };
    let mut triggers = Vec::new();
    let mut reached = HashSet::from([*start]);
    let mut frontier = VecDeque::from([*start]);
    while let Some(function) = frontier.pop_front() {
        for &i in topology.triggers_from.get(&function).into_iter().flatten() {
            let trigger = &topology.triggers[i];
            if trigger.status != TriggerStatus::Active {
                continue;
            }
            if !topology
                .tables
                .get(&trigger.trigger_by_table_id)
                .is_some_and(|t| t.status == TableStatus::Active)
            {
                continue;
            }
            if !active(&trigger.function_id) {
                continue;
            }
            triggers.push(trigger);
            if reached.insert(trigger.function_id) {
                frontier.push_back(trigger.function_id);
            }
        }
    }
    if triggers.is_empty() {
        return Ok((reached, None));
    }
    let trigger_node = topology.function_node(start)?;
    let graph = topology.subgraph(triggers, Vec::new(), &reached)?;
    let plan = ExecutionPlan::new(graph, &trigger_node)?;
    Ok((reached, Some(plan)))
}

/// Whether some execution running `function` or a child of it fails planning.
fn oracle_refuses(
    topology: &ProjectTopology,
    function: &FunctionId,
    mapper: &TestTransactionBy,
) -> bool {
    let touched: HashSet<FunctionId> = topology
        .functions
        .keys()
        .filter(|f| *f == function || topology.tags.parent(f) == Some(function))
        .copied()
        .collect();
    topology
        .functions
        .values()
        .filter(|f| f.status == FunctionStatus::Active)
        .any(|f| {
            let (runs, plan) = downstream_plan(topology, &f.function_id).unwrap();
            !runs.is_disjoint(&touched) && plan.is_some_and(|p| p.validate(mapper).is_err())
        })
}

fn oracle_has_cycle(topology: &ProjectTopology, mapper: &TestTransactionBy) -> bool {
    topology
        .functions
        .values()
        .filter(|f| f.status == FunctionStatus::Active)
        .any(|f| {
            downstream_plan(topology, &f.function_id)
                .unwrap()
                .1
                .is_some_and(|plan| plan.validate(mapper).is_err())
        })
}

#[test]
fn a_trigger_cycle_through_the_function_is_refused() {
    let mut net = Net::default();
    let c = net.collection("c");
    let [a, b, d] = ["a", "b", "d"].map(|n| net.function(c, n));
    net.feeds(a, b);
    net.feeds(b, d);
    assert!(
        net.topology()
            .ensure_acyclic(&a, &TestTransactionBy::Name)
            .is_ok()
    );

    net.feeds(d, a);
    let message = refused(net.topology().ensure_acyclic(&a, &TestTransactionBy::Name));
    assert!(message.contains("c/a -> c/b -> c/d -> c/a"), "{message}");
}

/// `x` and `y` loop and trigger `b`, which `a` triggers too: no execution
/// that runs `a` reaches the loop.
#[test]
fn a_loop_outside_the_functions_executions_is_left_alone() {
    let mut net = Net::default();
    let c = net.collection("c");
    let [a, b, x, y] = ["a", "b", "x", "y"].map(|n| net.function(c, n));
    net.feeds(a, b);
    net.feeds(x, y);
    net.feeds(y, x);
    net.feeds(y, b);
    let topology = net.topology();
    assert!(
        topology
            .ensure_acyclic(&a, &TestTransactionBy::Name)
            .is_ok()
    );
    refused(topology.ensure_acyclic(&b, &TestTransactionBy::Name));
}

/// The loop was there first, but running `a` would now hit it.
#[test]
fn joining_an_execution_that_already_loops_is_refused() {
    let mut net = Net::default();
    let c = net.collection("c");
    let [a, x, y] = ["a", "x", "y"].map(|n| net.function(c, n));
    net.feeds(x, y);
    net.feeds(y, x);
    net.feeds(a, x);
    let message = refused(net.topology().ensure_acyclic(&a, &TestTransactionBy::Name));
    assert!(
        message.contains("c/x -> c/y -> c/x") || message.contains("c/y -> c/x -> c/y"),
        "{message}"
    );
}

#[test]
fn a_frozen_table_triggers_nothing() {
    let mut net = Net::default();
    let c = net.collection("c");
    let [a, b] = ["a", "b"].map(|n| net.function(c, n));
    let dropped = net.table(a, TableStatus::Frozen);
    net.trigger(dropped, b);
    net.feeds(b, a);
    assert!(
        net.topology()
            .ensure_acyclic(&a, &TestTransactionBy::Name)
            .is_ok()
    );
}

#[test]
fn disabled_functions_still_count() {
    let mut net = Net::default();
    let c = net.collection("c");
    let [a, b, d] = ["a", "b", "d"].map(|n| net.function(c, n));
    net.feeds(a, b);
    net.feeds(b, d);
    net.feeds(d, a);
    net.row(&b).enabled = Enabled::FALSE;
    refused(net.topology().ensure_acyclic(&a, &TestTransactionBy::Name));
}

#[test]
fn frozen_functions_are_excluded() {
    let mut net = Net::default();
    let c = net.collection("c");
    let [a, b, d] = ["a", "b", "d"].map(|n| net.function(c, n));
    net.feeds(a, b);
    net.feeds(b, d);
    net.feeds(d, a);
    net.row(&d).status = FunctionStatus::Frozen;
    assert!(
        net.topology()
            .ensure_acyclic(&a, &TestTransactionBy::Name)
            .is_ok()
    );

    net.row(&d).status = FunctionStatus::Active;
    refused(net.topology().ensure_acyclic(&d, &TestTransactionBy::Name));
}

#[test]
fn a_cycle_through_a_child_is_refused_for_its_parent() {
    let mut net = Net::default();
    let c = net.collection("c");
    let parent = net.function(c, "parent");
    let [one, two] = ["one", "two"].map(|n| net.child(parent, n));
    net.feeds(parent, one);
    net.feeds(one, two);
    assert!(
        net.topology()
            .ensure_acyclic(&parent, &TestTransactionBy::Name)
            .is_ok()
    );

    net.feeds(two, one);
    refused(
        net.topology()
            .ensure_acyclic(&parent, &TestTransactionBy::Name),
    );
}

#[test]
fn leaving_a_transaction_and_coming_back_is_refused() {
    let mut net = Net::default();
    let c = net.collection("c");
    let [parent, x] = ["parent", "x"].map(|n| net.function(c, n));
    let child = net.child(parent, "child");
    net.feeds(parent, x);
    net.feeds(x, child);
    let topology = net.topology();
    let message = refused(topology.ensure_acyclic(&parent, &TestTransactionBy::Name));
    assert!(
        message.contains("when c/parent runs, through c/parent -> c/x, c/x -> c/child"),
        "{message}"
    );
    refused(topology.ensure_acyclic(&x, &TestTransactionBy::Name));
    assert!(
        topology
            .ensure_acyclic(&parent, &TestTransactionBy::Single)
            .is_ok()
    );
}

#[test]
fn independent_collections_triggering_each_other_are_allowed() {
    let mut net = Net::default();
    let [c1, c2] = ["c1", "c2"].map(|n| net.collection(n));
    let [a, d] = ["a", "d"].map(|n| net.function(c1, n));
    let [b, e] = ["b", "e"].map(|n| net.function(c2, n));
    net.feeds(a, b);
    net.feeds(e, d);
    let topology = net.topology();
    assert!(
        topology
            .ensure_acyclic(&e, &TestTransactionBy::Collection)
            .is_ok()
    );
    assert!(
        topology
            .ensure_acyclic(&d, &TestTransactionBy::Collection)
            .is_ok()
    );
}

#[test]
fn converging_sink_collections_without_a_shared_start_are_allowed() {
    let mut net = Net::default();
    let [c1, c2, c3] = ["c1", "c2", "c3"].map(|n| net.collection(n));
    let [a, d] = ["a", "d"].map(|n| net.function(c1, n));
    let [b, e] = ["b", "e"].map(|n| net.function(c2, n));
    let x = net.function(c3, "x");
    net.feeds(a, b);
    net.feeds(e, d);
    net.feeds(b, x);
    net.feeds(d, x);
    let topology = net.topology();
    for f in [a, b, d, e, x] {
        assert!(
            topology
                .ensure_acyclic(&f, &TestTransactionBy::Collection)
                .is_ok()
        );
    }
}

/// `f` in `c3` bridges `r` (which already reaches `c1/a -> c2/b`) to
/// `c2/e -> c1/d`: the loop uses no edge touching `f`, yet `r`'s execution
/// now runs both directions and must be refused when checking `f`.
#[test]
fn bridging_two_collection_directions_under_one_root_is_refused() {
    let mut net = Net::default();
    let [c0, c1, c2, c3] = ["c0", "c1", "c2", "c3"].map(|n| net.collection(n));
    let r = net.function(c0, "r");
    let [a, d] = ["a", "d"].map(|n| net.function(c1, n));
    let [b, e] = ["b", "e"].map(|n| net.function(c2, n));
    let f = net.function(c3, "f");
    net.feeds(r, a);
    net.feeds(a, b);
    net.feeds(e, d);
    assert!(
        net.topology()
            .ensure_acyclic(&d, &TestTransactionBy::Collection)
            .is_ok()
    );

    net.feeds(r, f);
    net.feeds(f, e);
    let message = refused(
        net.topology()
            .ensure_acyclic(&f, &TestTransactionBy::Collection),
    );
    assert!(
        message.contains("c1/a -> c2/b") && message.contains("c2/e -> c1/d"),
        "{message}"
    );
}

#[test]
fn three_collection_loop_only_refused_when_one_start_reaches_all_three() {
    let mut net = Net::default();
    let [c0, c1, c2, c3] = ["c0", "c1", "c2", "c3"].map(|n| net.collection(n));
    let [r1, r2, r3, top] = ["r1", "r2", "r3", "top"].map(|n| net.function(c0, n));
    let [a1, d1] = ["a1", "d1"].map(|n| net.function(c1, n));
    let [a2, d2] = ["a2", "d2"].map(|n| net.function(c2, n));
    let [a3, d3] = ["a3", "d3"].map(|n| net.function(c3, n));
    net.feeds(a1, d2);
    net.feeds(a2, d3);
    net.feeds(a3, d1);
    net.feeds(r1, a1);
    net.feeds(r1, a3);
    net.feeds(r2, a1);
    net.feeds(r2, a2);
    net.feeds(r3, a2);
    net.feeds(r3, a3);
    let topology = net.topology();
    for f in [r1, r2, r3, a1, a2, a3, d1, d2, d3] {
        assert!(
            topology
                .ensure_acyclic(&f, &TestTransactionBy::Collection)
                .is_ok()
        );
    }

    net.feeds(top, r1);
    net.feeds(top, r2);
    refused(
        net.topology()
            .ensure_acyclic(&top, &TestTransactionBy::Collection),
    );
}

/// `u`'s execution runs `ch1`, `x` and `ch2` without their parent, so each
/// child is its own transaction. Once `parent` triggers `u`, its execution
/// holds all of them and `parent -> x -> parent` loops.
#[test]
fn child_without_parent_in_execution_gets_its_own_transaction() {
    let mut net = Net::default();
    let c = net.collection("c");
    let [parent, x, u] = ["parent", "x", "u"].map(|n| net.function(c, n));
    let ch1 = net.child(parent, "ch1");
    let ch2 = net.child(parent, "ch2");
    net.feeds(u, ch1);
    net.feeds(ch1, x);
    net.feeds(x, ch2);
    net.feeds(parent, ch2);
    let topology = net.topology();
    assert!(
        topology
            .ensure_acyclic(&u, &TestTransactionBy::Name)
            .is_ok()
    );
    assert!(
        topology
            .ensure_acyclic(&parent, &TestTransactionBy::Name)
            .is_ok()
    );

    net.feeds(parent, u);
    refused(
        net.topology()
            .ensure_acyclic(&parent, &TestTransactionBy::Name),
    );
}

/// Ten collections crossed in all 90 directions by separate functions, all
/// feeding one sink: one collection loop of 90 crossings that no start runs
/// two of, until `root` triggers c8 -> c9 and c9 -> c8 together.
#[test]
fn more_than_64_crossings_in_one_scc_are_handled() {
    let mut net = Net::default();
    let collections: Vec<CollectionId> =
        (0..10).map(|i| net.collection(&format!("c{i}"))).collect();
    let mut sources = Vec::new();
    for i in 0..10 {
        for j in 0..10 {
            if i == j {
                continue;
            }
            let src = net.function(collections[i], &format!("s_{i}_{j}"));
            let dst = net.function(collections[j], &format!("d_{i}_{j}"));
            net.feeds(src, dst);
            sources.push((i, j, src));
        }
    }
    let sink_col = net.collection("sink");
    let sink = net.function(sink_col, "sink");
    for &(_, _, src) in &sources {
        net.feeds(src, sink);
    }
    assert!(
        net.topology()
            .ensure_acyclic(&sink, &TestTransactionBy::Collection)
            .is_ok()
    );

    let root_col = net.collection("root");
    let root = net.function(root_col, "root");
    let s89 = sources
        .iter()
        .find(|&&(i, j, _)| i == 8 && j == 9)
        .unwrap()
        .2;
    let s98 = sources
        .iter()
        .find(|&&(i, j, _)| i == 9 && j == 8)
        .unwrap()
        .2;
    net.feeds(root, s89);
    net.feeds(root, s98);
    refused(
        net.topology()
            .ensure_acyclic(&root, &TestTransactionBy::Collection),
    );
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.next() % 100 < percent
    }
}

fn random_net(seed: u64) -> (Net, Vec<FunctionId>) {
    let mut rng = Rng(seed);
    let mut net = Net::default();
    let collections: Vec<CollectionId> = (0..1 + rng.below(3))
        .map(|i| net.collection(&format!("c{i}")))
        .collect();
    let mut functions = Vec::new();
    for i in 0..2 + rng.below(9) {
        let name = format!("f{i}");
        let parents: Vec<FunctionId> = functions
            .iter()
            .filter(|f| !net.parents.contains_key(*f))
            .copied()
            .collect();
        let function = if !parents.is_empty() && rng.chance(25) {
            net.child(parents[rng.below(parents.len())], &name)
        } else {
            net.function(collections[rng.below(collections.len())], &name)
        };
        net.row(&function).enabled = Enabled::from(rng.chance(80));
        if rng.chance(15) {
            net.row(&function).status = FunctionStatus::Frozen;
        }
        net.table(function, TableStatus::Active);
        if rng.chance(30) {
            net.table(function, TableStatus::Active);
        }
        if rng.chance(15) {
            net.table(function, TableStatus::Frozen);
        }
        functions.push(function);
    }
    let mut seen = HashSet::new();
    for _ in 0..rng.below(2 * functions.len()) {
        let table = &net.tables[rng.below(net.tables.len())];
        let (table_id, writer) = (table.table_id, table.function_id);
        let function = functions[rng.below(functions.len())];
        if function != writer && seen.insert((table_id, function)) {
            net.trigger(table_id, function);
        }
    }
    (net, functions)
}

/// Each function is refused exactly when some execution running it fails
/// planning, and once none is refused, every real plan validates.
#[test]
fn the_check_refuses_what_planning_would() -> Result<(), TdError> {
    let mappers = [
        TestTransactionBy::Name,
        TestTransactionBy::Single,
        TestTransactionBy::Collection,
    ];
    let mut acyclic = 0;
    let mut cyclic = 0;
    for seed in 1..=600 {
        let (net, functions) = random_net(seed);
        let topology = net.topology();
        let active: Vec<FunctionId> = functions
            .iter()
            .copied()
            .filter(|f| topology.functions[f].status == FunctionStatus::Active)
            .collect();
        for mapper in &mappers {
            let mut check_refuses = false;
            for function in &active {
                let refused = topology.ensure_acyclic(function, mapper).is_err();
                assert_eq!(
                    refused,
                    oracle_refuses(&topology, function, mapper),
                    "seed {seed}, mapper {mapper}, function {}",
                    topology.functions[function].name
                );
                check_refuses |= refused;
            }
            assert_eq!(
                check_refuses,
                oracle_has_cycle(&topology, mapper),
                "seed {seed}"
            );
            if check_refuses {
                cyclic += 1;
                continue;
            }
            acyclic += 1;
            for start in &active {
                for (function_only, override_disabled_trigger) in
                    [(false, false), (false, true), (true, false), (true, true)]
                {
                    let options = PlanOptions {
                        function_only: FunctionOnly::from(function_only),
                        override_disabled_trigger: OverrideDisabledTrigger::from(
                            override_disabled_trigger,
                        ),
                    };
                    topology
                        .plan(FunctionState::Executable, start, &options)?
                        .validate(mapper)
                        .unwrap_or_else(|err| panic!("seed {seed}, mapper {mapper}: {err}"));
                }
            }
        }
    }
    assert!(
        acyclic > 300 && cyclic > 300,
        "{acyclic} acyclic, {cyclic} cyclic"
    );
    Ok(())
}

#[test]
fn checking_the_written_function_keeps_the_project_acyclic() {
    let mappers = [
        TestTransactionBy::Name,
        TestTransactionBy::Single,
        TestTransactionBy::Collection,
    ];
    let mut refusals = 0;
    for seed in 1..=300 {
        for mapper in &mappers {
            let mut rng = Rng(seed);
            let mut net = Net::default();
            let collections: Vec<CollectionId> = (0..1 + rng.below(3))
                .map(|i| net.collection(&format!("c{i}")))
                .collect();
            let mut functions: Vec<FunctionId> = Vec::new();
            for step in 0..20 {
                let mut next = net.clone();
                let written = match rng.below(5) {
                    3 if !functions.is_empty() => {
                        let parents: Vec<FunctionId> = functions
                            .iter()
                            .filter(|f| !next.parents.contains_key(*f))
                            .copied()
                            .collect();
                        let parent = parents[rng.below(parents.len())];
                        let child = next.child(parent, &format!("f{step}"));
                        next.table(child, TableStatus::Active);
                        let table = next.tables[rng.below(next.tables.len())].clone();
                        if table.function_id != child {
                            next.trigger(table.table_id, child);
                        }
                        parent
                    }
                    0 if !functions.is_empty() => {
                        let function = functions[rng.below(functions.len())];
                        let table = next.tables[rng.below(next.tables.len())].clone();
                        if table.function_id == function {
                            continue;
                        }
                        next.trigger(table.table_id, function);
                        next.row(&function).status = FunctionStatus::Active;
                        function
                    }
                    1 if next.tables.iter().any(|t| t.status == TableStatus::Frozen) => {
                        let frozen: Vec<TableId> = next
                            .tables
                            .iter()
                            .filter(|t| t.status == TableStatus::Frozen)
                            .map(|t| t.table_id)
                            .collect();
                        let adopted = frozen[rng.below(frozen.len())];
                        let function = next.function(
                            collections[rng.below(collections.len())],
                            &format!("f{step}"),
                        );
                        next.adopt(adopted, function);
                        if !next.tables.is_empty() && rng.chance(50) {
                            let table = next.tables[rng.below(next.tables.len())].clone();
                            if table.function_id != function {
                                next.trigger(table.table_id, function);
                            }
                        }
                        function
                    }
                    4 if !functions.is_empty() => {
                        let function = functions[rng.below(functions.len())];
                        if next.row(&function).status == FunctionStatus::Active {
                            net.row(&function).status = FunctionStatus::Frozen;
                            continue;
                        }
                        next.row(&function).status = FunctionStatus::Active;
                        function
                    }
                    _ => {
                        let function = next.function(
                            collections[rng.below(collections.len())],
                            &format!("f{step}"),
                        );
                        let status = if rng.chance(30) {
                            TableStatus::Frozen
                        } else {
                            TableStatus::Active
                        };
                        next.table(function, status);
                        for _ in 0..rng.below(3) {
                            let table = next.tables[rng.below(next.tables.len())].clone();
                            if table.function_id != function {
                                next.trigger(table.table_id, function);
                            }
                        }
                        function
                    }
                };
                if next.topology().ensure_acyclic(&written, mapper).is_ok() {
                    for function in next.functions.iter().map(|f| f.function_id) {
                        if !functions.contains(&function) {
                            functions.push(function);
                        }
                    }
                    net = next;
                } else {
                    refusals += 1;
                }
            }
            assert!(
                !oracle_has_cycle(&net.topology(), mapper),
                "seed {seed}, mapper {mapper}"
            );
        }
    }
    assert!(refusals > 100, "{refusals} refusals");
}
