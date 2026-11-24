//
// Copyright 2026 Tabsdata Inc.
//

use crate::graph::{TransactionRoots, ensure_no_transaction_loop, ensure_no_trigger_loop};
use crate::topology::ProjectTopology;
use petgraph::Graph;
use petgraph::algo::{tarjan_scc, toposort};
use petgraph::prelude::NodeIndex;
use std::collections::{HashMap, HashSet};
use ta_execution::TransactionMapper;
use td_error::TdError;
use td_objects::dxo::graph::FunctionNode;
use td_objects::types::basic::{
    FunctionId, FunctionStatus, TableStatus, TransactionKey, TriggerStatus,
};

impl ProjectTopology {
    /// Refuses `function` when an execution running it or one of its children
    /// could not be planned. An execution is modelled as everything downstream
    /// of its start, every function counting but the frozen ones, so each one
    /// is contained in the execution of a start nothing triggers. Which of
    /// those to look at is decided here; whether one can be planned, by the
    /// same checks an execution runs.
    pub fn ensure_acyclic(
        &self,
        function: &FunctionId,
        mapper: &impl TransactionMapper,
    ) -> Result<(), TdError> {
        let graph = TriggerGraph::of(self);
        let touched = graph.touched(self, function);
        if touched.is_empty() {
            return Ok(());
        }
        let components = Components::of(&graph.inner);
        let starts = components.starts_reaching(&graph.inner, &touched);
        let region = graph.downstream(&starts);
        let nodes = graph.nodes(self, &region)?;
        let prefer = |f: &FunctionNode| touched[graph.index[&f.function_id].index()];

        ensure_no_trigger_loop(&graph.induced(&nodes, &region), prefer)?;

        let Some(crossings) = Crossings::of(&graph, &region, &nodes, mapper)? else {
            return Ok(());
        };
        let reach = crossings.reach(&graph, &components, &region);
        let mut acyclic_masks = HashSet::new();
        for start in starts {
            let mask = &reach[start.index()];
            if mask.is_empty() || acyclic_masks.contains(mask) {
                continue;
            }
            if !crossings.cyclic(mask) {
                acyclic_masks.insert(mask.clone());
                continue;
            }
            let runs = graph.downstream(&[start]);
            let start = nodes[start.index()]
                .as_ref()
                .expect("a start is in the region");
            ensure_no_transaction_loop(&graph.induced(&nodes, &runs), mapper, start, prefer)?;
        }
        Ok(())
    }
}

/// Function to function, through the active tables the triggers read.
struct TriggerGraph {
    inner: Graph<FunctionId, ()>,
    index: HashMap<FunctionId, NodeIndex>,
}

impl TriggerGraph {
    fn of(topology: &ProjectTopology) -> Self {
        let mut ids: Vec<FunctionId> = topology
            .functions
            .values()
            .filter(|f| f.status == FunctionStatus::Active)
            .map(|f| f.function_id)
            .collect();
        ids.sort();
        let mut inner = Graph::with_capacity(ids.len(), topology.triggers.len());
        let index: HashMap<FunctionId, NodeIndex> =
            ids.into_iter().map(|id| (id, inner.add_node(id))).collect();
        let mut seen = HashSet::new();
        for trigger in topology
            .triggers
            .iter()
            .filter(|t| t.status == TriggerStatus::Active)
        {
            let Some(table) = topology
                .tables
                .get(&trigger.trigger_by_table_id)
                .filter(|t| t.status == TableStatus::Active)
            else {
                continue;
            };
            if let (Some(&from), Some(&to)) = (
                index.get(&table.function_id),
                index.get(&trigger.function_id),
            ) && seen.insert((from, to))
            {
                inner.add_edge(from, to, ());
            }
        }
        Self { inner, index }
    }

    /// Empty when neither `function` nor a child of it is in the graph.
    fn touched(&self, topology: &ProjectTopology, function: &FunctionId) -> Vec<bool> {
        let mut touched = vec![false; self.inner.node_count()];
        for (id, node) in &self.index {
            if id == function || topology.tags.parent(id) == Some(function) {
                touched[node.index()] = true;
            }
        }
        if touched.contains(&true) {
            touched
        } else {
            Vec::new()
        }
    }

    fn downstream(&self, starts: &[NodeIndex]) -> Vec<bool> {
        let mut reached = vec![false; self.inner.node_count()];
        for start in starts {
            reached[start.index()] = true;
        }
        let mut stack = starts.to_vec();
        while let Some(node) = stack.pop() {
            for next in self.inner.neighbors(node) {
                if !reached[next.index()] {
                    reached[next.index()] = true;
                    stack.push(next);
                }
            }
        }
        reached
    }

    fn nodes(
        &self,
        topology: &ProjectTopology,
        region: &[bool],
    ) -> Result<Vec<Option<FunctionNode>>, TdError> {
        self.inner
            .node_indices()
            .map(|n| {
                region[n.index()]
                    .then(|| topology.function_node(&self.inner[n]))
                    .transpose()
            })
            .collect()
    }

    /// The triggers between the functions `runs` holds.
    fn induced<'n>(
        &self,
        nodes: &'n [Option<FunctionNode>],
        runs: &[bool],
    ) -> Graph<&'n FunctionNode, ()> {
        let mut induced = Graph::new();
        let mut at = vec![None; self.inner.node_count()];
        for node in self.inner.node_indices().filter(|n| runs[n.index()]) {
            if let Some(function) = &nodes[node.index()] {
                at[node.index()] = Some(induced.add_node(function));
            }
        }
        for node in self.inner.node_indices() {
            let Some(from) = at[node.index()] else {
                continue;
            };
            for next in self.inner.neighbors(node) {
                if let Some(to) = at[next.index()] {
                    induced.add_edge(from, to, ());
                }
            }
        }
        induced
    }
}

/// The strongly connected components, sinks first.
struct Components {
    of: Vec<usize>,
    members: Vec<Vec<NodeIndex>>,
}

impl Components {
    fn of(graph: &Graph<FunctionId, ()>) -> Self {
        let members = tarjan_scc(graph);
        let mut of = vec![0; graph.node_count()];
        for (component, nodes) in members.iter().enumerate() {
            for node in nodes {
                of[node.index()] = component;
            }
        }
        Self { of, members }
    }

    /// One function of each component nothing triggers whose downstream
    /// holds a touched function.
    fn starts_reaching(&self, graph: &Graph<FunctionId, ()>, touched: &[bool]) -> Vec<NodeIndex> {
        let mut reaches = vec![false; self.members.len()];
        let mut triggered = vec![false; self.members.len()];
        for (component, nodes) in self.members.iter().enumerate() {
            for &node in nodes {
                reaches[component] |= touched[node.index()];
                for next in graph.neighbors(node) {
                    let below = self.of[next.index()];
                    if below != component {
                        triggered[below] = true;
                        reaches[component] |= reaches[below];
                    }
                }
            }
        }
        self.members
            .iter()
            .enumerate()
            .filter(|(c, _)| reaches[*c] && !triggered[*c])
            .map(|(_, nodes)| nodes[0])
            .collect()
    }
}

/// The transactions of the region's functions as if all of them ran, which
/// group each execution's the same or coarser, and the pairs triggers cross
/// on a loop between them, one bit each.
struct Crossings {
    coarse: Vec<usize>,
    pairs: Vec<(usize, usize)>,
    bit: HashMap<(usize, usize), usize>,
}

impl Crossings {
    /// None when the coarse transactions hold no loop, so no execution's do.
    fn of(
        graph: &TriggerGraph,
        region: &[bool],
        nodes: &[Option<FunctionNode>],
        mapper: &impl TransactionMapper,
    ) -> Result<Option<Self>, TdError> {
        let roots = TransactionRoots::of(nodes.iter().flatten());
        let mut interned: HashMap<TransactionKey, usize> = HashMap::new();
        let mut coarse = vec![usize::MAX; nodes.len()];
        for (index, function) in nodes.iter().enumerate() {
            if let Some(function) = function {
                let key = roots.key(mapper, function)?;
                let next = interned.len();
                coarse[index] = *interned.entry(key).or_insert(next);
            }
        }
        let mut transactions: Graph<(), ()> = Graph::with_capacity(interned.len(), 0);
        for _ in 0..interned.len() {
            transactions.add_node(());
        }
        let mut seen = HashSet::new();
        for from in graph.inner.node_indices().filter(|n| region[n.index()]) {
            for to in graph.inner.neighbors(from) {
                let pair = (coarse[from.index()], coarse[to.index()]);
                if pair.0 != pair.1 && seen.insert(pair) {
                    transactions.add_edge(NodeIndex::new(pair.0), NodeIndex::new(pair.1), ());
                }
            }
        }
        let mut loop_of = vec![None; interned.len()];
        for (id, component) in tarjan_scc(&transactions).iter().enumerate() {
            if component.len() > 1 {
                for key in component {
                    loop_of[key.index()] = Some(id);
                }
            }
        }
        let mut pairs: Vec<(usize, usize)> = seen
            .into_iter()
            .filter(|(a, b)| loop_of[*a].is_some() && loop_of[*a] == loop_of[*b])
            .collect();
        if pairs.is_empty() {
            return Ok(None);
        }
        pairs.sort();
        let bit = pairs.iter().enumerate().map(|(i, p)| (*p, i)).collect();
        Ok(Some(Self { coarse, pairs, bit }))
    }

    /// The crossings each function's downstream holds, from the sinks up in
    /// one pass: the region holds no trigger loop by now.
    fn reach(&self, graph: &TriggerGraph, components: &Components, region: &[bool]) -> Vec<BitSet> {
        let mut reach = vec![BitSet::new(self.pairs.len()); graph.inner.node_count()];
        for &node in components.members.iter().flatten() {
            if !region[node.index()] {
                continue;
            }
            let mut below = BitSet::new(self.pairs.len());
            for next in graph.inner.neighbors(node) {
                let pair = (self.coarse[node.index()], self.coarse[next.index()]);
                if let Some(&bit) = self.bit.get(&pair) {
                    below.set(bit);
                }
                below.union_with(&reach[next.index()]);
            }
            reach[node.index()] = below;
        }
        reach
    }

    fn cyclic(&self, mask: &BitSet) -> bool {
        let mut nodes: HashMap<usize, NodeIndex> = HashMap::new();
        let mut graph: Graph<(), ()> = Graph::new();
        for bit in mask.ones() {
            let (a, b) = self.pairs[bit];
            let a = *nodes.entry(a).or_insert_with(|| graph.add_node(()));
            let b = *nodes.entry(b).or_insert_with(|| graph.add_node(()));
            graph.add_edge(a, b, ());
        }
        toposort(&graph, None).is_err()
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct BitSet(Vec<u64>);

impl BitSet {
    fn new(bits: usize) -> Self {
        Self(vec![0; bits.div_ceil(64)])
    }

    fn set(&mut self, bit: usize) {
        self.0[bit / 64] |= 1 << (bit % 64);
    }

    fn union_with(&mut self, other: &Self) {
        for (word, other) in self.0.iter_mut().zip(&other.0) {
            *word |= other;
        }
    }

    fn is_empty(&self) -> bool {
        self.0.iter().all(|w| *w == 0)
    }

    fn ones(&self) -> impl Iterator<Item = usize> + '_ {
        self.0.iter().enumerate().flat_map(|(i, &word)| {
            (0..64)
                .filter(move |b| word & (1 << b) != 0)
                .map(move |b| i * 64 + b)
        })
    }
}
