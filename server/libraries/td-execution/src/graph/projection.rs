//
// Copyright 2026 Tabsdata Inc.
//

use crate::graph::TopologyGraph;
use petgraph::Direction;
use petgraph::Graph;
use petgraph::prelude::{DiGraph, EdgeRef};
use std::collections::HashMap;
use td_error::TdError;
use td_objects::dxo::graph::{GraphEdge, GraphNode};

/// One kind of node of a graph, with an edge wherever the graph connects two
/// of them through the other kind; the plan checks cycles on these.
pub struct Projection<F> {
    pub inner: Graph<F, ()>,
}

impl<F> Projection<F> {
    pub fn triggers<T, V>(original: &TopologyGraph<F, T, V>) -> Result<Projection<&F>, TdError> {
        let mut new_graph = DiGraph::new();
        let mut node_map = HashMap::new();

        for node_idx in original.inner.node_indices() {
            let node = &original.inner[node_idx];
            if let GraphNode::Function(node) = node {
                let new_idx = new_graph.add_node(node);
                node_map.insert(node_idx, new_idx);
            }
        }

        for node_idx in original.inner.node_indices() {
            let node = &original.inner[node_idx];
            if let GraphNode::Table(_) = node {
                // For each ignored node, connect its predecessors to successors
                let preds: Vec<_> = original
                    .inner
                    .edges_directed(node_idx, Direction::Incoming)
                    .filter(|edge| !matches!(edge.weight(), GraphEdge::Dependency { .. }))
                    .map(|edge| edge.source())
                    .collect();

                let succs: Vec<_> = original
                    .inner
                    .edges_directed(node_idx, Direction::Outgoing)
                    .filter(|edge| !matches!(edge.weight(), GraphEdge::Dependency { .. }))
                    .map(|edge| edge.target())
                    .collect();

                for pred in preds {
                    if let Some(&new_pred) = node_map.get(&pred) {
                        for succ in &succs {
                            if let Some(&new_succ) = node_map.get(succ) {
                                new_graph.add_edge(new_pred, new_succ, ());
                            }
                        }
                    }
                }
            }
        }

        Ok(Projection { inner: new_graph })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::{expected_function_nodes, test_graph};
    use crate::topology::ProjectTopology;
    use crate::topology::tags::TagIndex;
    use itertools::Itertools;
    use td_objects::test_utils::graph::{
        FUNCTION_NAMES, TABLE_NAMES, collection, dependency, function, table, version,
    };
    use td_objects::types::basic::FunctionVersionId;

    #[tokio::test]
    async fn test_triggers() {
        let graph = test_graph();
        let triggers = Projection::triggers(&graph).unwrap();
        assert_eq!(triggers.inner.node_count(), 3);
        assert_eq!(triggers.inner.edge_count(), 1);

        let function_nodes = triggers
            .inner
            .node_indices()
            .map(|node| triggers.inner[node].clone())
            .sorted_by_key(|k| k.name.clone())
            .collect::<Vec<_>>();
        let expected_function_nodes = expected_function_nodes()
            .into_iter()
            .sorted_by_key(|k| k.name.clone())
            .collect::<Vec<_>>();
        assert_eq!(function_nodes, expected_function_nodes);

        let edges: Vec<_> = triggers.inner.edge_references().collect();
        assert_eq!(edges.len(), 1);
        let edge = edges[0];
        let source = triggers.inner[edge.source()];
        assert_eq!(source.name, FUNCTION_NAMES[0]);
        let target = triggers.inner[edge.target()];
        assert_eq!(target.name, FUNCTION_NAMES[1]);
    }

    /// An updated function carries a new version id while its tables keep the
    /// version that defined them; its dependency on its own output is still a
    /// self dependency.
    #[tokio::test]
    async fn test_dependencies_self_dependency_across_versions() {
        let mut updated = function(&FUNCTION_NAMES[0]);
        updated.id = FunctionVersionId::new();
        let graph = ProjectTopology::new(
            version(),
            vec![collection()],
            vec![],
            vec![updated],
            TagIndex::default(),
            vec![table(&FUNCTION_NAMES[0], &TABLE_NAMES[0])],
            vec![],
            vec![dependency(&TABLE_NAMES[0], &FUNCTION_NAMES[0])],
        )
        .graph()
        .unwrap();

        let self_dependencies = graph
            .inner
            .edge_references()
            .filter(|e| e.weight().is_self_dependency())
            .count();
        assert_eq!(self_dependencies, 1);
    }
}
