//
// Copyright 2026 Tabsdata Inc.
//

//! The loops that keep an execution from being planned, found the same way
//! for a plan about to run and for the executions a registration checks.

use crate::graph::TransactionRoots;
use itertools::Itertools;
use petgraph::Graph;
use petgraph::algo::tarjan_scc;
use petgraph::prelude::{EdgeRef, NodeIndex};
use std::collections::{HashMap, HashSet, VecDeque};
use ta_execution::TransactionMapper;
use td_error::{TdError, td_error};
use td_objects::dxo::graph::FunctionNode;
use td_objects::types::basic::{TransactionByStr, TransactionKey};

#[td_error]
pub enum CycleError {
    #[error("Triggers would run functions in a cycle: {0}")]
    Trigger(String) = 0,
    #[error("Transactions by '{0}' would wait on each other in a cycle when {1} runs, through {2}")]
    Transaction(TransactionByStr, String, String) = 1,
}

/// Refuses a loop in `triggers`, the triggers between the functions an
/// execution runs, told from a function `prefer` accepts when one is on it.
pub(crate) fn ensure_no_trigger_loop(
    triggers: &Graph<&FunctionNode, ()>,
    prefer: impl Fn(&FunctionNode) -> bool,
) -> Result<(), TdError> {
    let Some(cycle) = find_loop(triggers, |n| prefer(triggers[n])) else {
        return Ok(());
    };
    let path = cycle.iter().map(|n| label(triggers[*n])).join(" -> ");
    Err(CycleError::Trigger(path))?
}

/// Refuses a loop between the transactions of the functions in `triggers`,
/// the triggers of what running `start` runs, told from the transaction of a
/// function `prefer` accepts when one is on it.
pub(crate) fn ensure_no_transaction_loop(
    triggers: &Graph<&FunctionNode, ()>,
    mapper: &impl TransactionMapper,
    start: &FunctionNode,
    prefer: impl Fn(&FunctionNode) -> bool,
) -> Result<(), TdError> {
    let roots = TransactionRoots::of(triggers.node_weights().copied());
    let mut transactions: Graph<TransactionKey, ()> = Graph::new();
    let mut interned: HashMap<TransactionKey, NodeIndex> = HashMap::new();
    let mut transaction_of = Vec::with_capacity(triggers.node_count());
    for function in triggers.node_weights() {
        let key = roots.key(mapper, function)?;
        let transaction = *interned
            .entry(key.clone())
            .or_insert_with(|| transactions.add_node(key));
        transaction_of.push(transaction);
    }
    let mut crossing = HashMap::new();
    for trigger in triggers.edge_references() {
        let pair = (
            transaction_of[trigger.source().index()],
            transaction_of[trigger.target().index()],
        );
        if pair.0 != pair.1 && !crossing.contains_key(&pair) {
            crossing.insert(pair, (trigger.source(), trigger.target()));
            transactions.add_edge(pair.0, pair.1, ());
        }
    }
    let preferred: HashSet<NodeIndex> = triggers
        .node_indices()
        .filter(|n| prefer(triggers[*n]))
        .map(|n| transaction_of[n.index()])
        .collect();
    let Some(cycle) = find_loop(&transactions, |t| preferred.contains(&t)) else {
        return Ok(());
    };
    let through = cycle
        .iter()
        .tuple_windows()
        .filter_map(|(from, to)| crossing.get(&(*from, *to)))
        .map(|(from, to)| format!("{} -> {}", label(triggers[*from]), label(triggers[*to])))
        .join(", ");
    Err(CycleError::Transaction(
        mapper.transaction_by()?,
        label(start),
        through,
    ))?
}

fn label(function: &FunctionNode) -> String {
    format!("{}/{}", function.collection, function.name)
}

/// A loop of `graph`, from a node `prefer` accepts back to it when one is on
/// a loop.
fn find_loop<N, E>(
    graph: &Graph<N, E>,
    prefer: impl Fn(NodeIndex) -> bool,
) -> Option<Vec<NodeIndex>> {
    let (nodes, start) = tarjan_scc(graph)
        .into_iter()
        .filter(|nodes| nodes.len() > 1 || graph.contains_edge(nodes[0], nodes[0]))
        .map(|nodes| {
            let start = nodes.iter().copied().find(|n| prefer(*n));
            (nodes, start)
        })
        .min_by_key(|(_, start)| start.is_none())?;
    let inside: HashSet<NodeIndex> = nodes.iter().copied().collect();
    path_back(graph, start.unwrap_or(nodes[0]), &inside)
}

fn path_back<N, E>(
    graph: &Graph<N, E>,
    start: NodeIndex,
    inside: &HashSet<NodeIndex>,
) -> Option<Vec<NodeIndex>> {
    let mut came_from: HashMap<NodeIndex, NodeIndex> = HashMap::new();
    let mut frontier = VecDeque::from([start]);
    while let Some(node) = frontier.pop_front() {
        for next in graph.neighbors(node) {
            if next == start {
                let mut path = vec![start, node];
                let mut at = node;
                while at != start {
                    at = came_from[&at];
                    path.push(at);
                }
                path.reverse();
                return Some(path);
            }
            if inside.contains(&next) && !came_from.contains_key(&next) {
                came_from.insert(next, node);
                frontier.push_back(next);
            }
        }
    }
    None
}
