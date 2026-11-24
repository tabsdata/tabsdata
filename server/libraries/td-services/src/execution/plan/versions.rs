//
// Copyright 2026 Tabsdata Inc.
//

use petgraph::prelude::EdgeRef;
use std::collections::{HashMap, HashSet};
use td_database::access::{AccessMode, SeesProjectRows};
use td_database::domain::{Apiserver, DomainConnection};
use td_error::{ApiError, TdError, api_error};
use td_execution::{ExecutionPlan, PreviousRun, ResolvedExecutionPlan, VersionResolver};
use td_objects::dxo::execution::ExecutionInsertDB;
use td_objects::dxo::graph::{FunctionNode, GraphEdge, GraphNode, ResolvedVersion, TableNode};
use td_objects::dxo::logical::{
    LogicalFunctionRunInputInsertDB, LogicalFunctionRunInsertDB, LogicalTableDataVersionDB,
    LogicalTableDataVersionInsertDB,
};
use td_objects::types::basic::{
    AtTime, FunctionId, LogicalFunctionRunId, LogicalTableDataVersionId, TableId, VersionPos,
};
use td_objects::types::table_ref::{Version, Versions};
use td_queries::Queries;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct ResolveKey<'a> {
    table: TableId,
    versions: &'a Versions,
    reader: Option<FunctionId>,
    before_written: bool,
}

pub async fn resolve_execution_plan_versions<S: SeesProjectRows, M: AccessMode>(
    conn: &mut DomainConnection<Apiserver, S, M>,
    execution: &ExecutionInsertDB,
    execution_plan: &ExecutionPlan,
    minted: &[LogicalTableDataVersionInsertDB],
) -> Result<ResolvedExecutionPlan, TdError> {
    let at_time = AtTime::from(execution.triggered_on);
    let minted_by_table: HashMap<TableId, &LogicalTableDataVersionId> =
        minted.iter().map(|v| (v.table_id, &v.id)).collect();
    let read_before_written = execution_plan.dependencies_read_before_written();

    let mut newest_tables = HashSet::new();
    let mut before_tables = HashSet::new();
    let mut new_readers = HashSet::new();
    let mut non_head_readers: HashMap<ResolveKey<'_>, FunctionId> = HashMap::new();

    for edge in execution_plan.graph.inner.edge_references() {
        let before_written = read_before_written.contains(&edge.id());
        let (versions, function, table) = edge_parts(
            edge.weight(),
            &execution_plan.graph.inner[edge.source()],
            &execution_plan.graph.inner[edge.target()],
        )?;
        if is_head(versions) {
            if before_written {
                before_tables.insert(table.table_id);
            } else if !minted_by_table.contains_key(&table.table_id) {
                newest_tables.insert(table.table_id);
            }
        } else {
            let reader = matches!(versions, Versions::New { .. }).then_some(function.function_id);
            if let Some(reader) = reader {
                new_readers.insert(reader);
            }
            non_head_readers
                .entry(ResolveKey {
                    table: table.table_id,
                    versions,
                    reader,
                    before_written,
                })
                .or_insert(function.function_id);
        }
    }

    let newest_tables: Vec<TableId> = newest_tables.into_iter().collect();
    let before_tables: Vec<TableId> = before_tables.into_iter().collect();
    let new_readers: Vec<FunctionId> = new_readers.into_iter().collect();

    let newest = VersionResolver::resolve_heads(&mut *conn, &newest_tables, &at_time, None).await?;
    let before =
        VersionResolver::resolve_heads(&mut *conn, &before_tables, &at_time, Some(&execution.id))
            .await?;
    let previous_runs = conn
        .logical_runs()
        .previous_for_functions_at(&new_readers, &at_time)
        .await?;

    let mut ltdv_cache: HashMap<ResolveKey<'_>, Vec<Option<LogicalTableDataVersionId>>> =
        HashMap::with_capacity(non_head_readers.len());
    for (key, reader) in non_head_readers {
        let previous_run = key.reader.map_or(PreviousRun::Lookup, |r| {
            PreviousRun::Known(previous_runs.get(&r))
        });
        let ltdvs = VersionResolver::builder()
            .function_id(&reader)
            .table_id(&key.table)
            .versions(key.versions)
            .triggered_on(&at_time)
            .before_execution(key.before_written.then_some(&execution.id))
            .previous_run(previous_run)
            .build()?
            .resolve(&mut *conn)
            .await?
            .into_iter()
            .map(|ltdv| ltdv.map(|ltdv| ltdv.id.clone()))
            .collect();
        ltdv_cache.insert(key, ltdvs);
    }

    let mut edge_ids = execution_plan.graph.inner.edge_indices();
    execution_plan.map(
        |node| Ok(node.clone()),
        |edge, source, target| {
            let edge_id = edge_ids.next().ok_or_else(|| {
                api_error!(
                    ApiError::InternalError,
                    "Execution plan edge count mismatch"
                )
            })?;
            let before_written = read_before_written.contains(&edge_id);
            let (versions, function, table) = edge_parts(edge, source, target)?;
            let inner = if is_head(versions) {
                let id = if before_written {
                    before.get(&table.table_id).map(|ltdv| ltdv.id.clone())
                } else {
                    minted_by_table
                        .get(&table.table_id)
                        .copied()
                        .or_else(|| newest.get(&table.table_id).map(|ltdv| &ltdv.id))
                        .cloned()
                };
                vec![id]
            } else {
                let key = ResolveKey {
                    table: table.table_id,
                    versions,
                    reader: matches!(versions, Versions::New { .. })
                        .then_some(function.function_id),
                    before_written,
                };
                ltdv_cache
                    .get(&key)
                    .ok_or_else(|| {
                        api_error!(
                            ApiError::InternalError,
                            "Resolved versions missing for execution plan edge"
                        )
                    })?
                    .clone()
            };
            Ok(ResolvedVersion {
                inner,
                original: versions.clone().into(),
            })
        },
    )
}

fn edge_parts<'a>(
    edge: &'a GraphEdge<Versions>,
    source: &'a GraphNode,
    target: &'a GraphNode,
) -> Result<(&'a Versions, &'a FunctionNode, &'a TableNode), TdError> {
    let (versions, function, table) = match edge {
        GraphEdge::Output { versions, .. } => (versions, source, target),
        GraphEdge::Trigger { versions } | GraphEdge::Dependency { versions, .. } => {
            (versions, target, source)
        }
    };
    match (function, table) {
        (GraphNode::Function(function), GraphNode::Table(table)) => Ok((versions, function, table)),
        _ => Err(api_error!(
            ApiError::InternalError,
            "Execution plan edge between unexpected nodes"
        ))?,
    }
}

fn is_head(versions: &Versions) -> bool {
    matches!(
        versions,
        Versions::None | Versions::Single(Version::Head(0))
    )
}

/// The versions an execution's plan pinned on each edge, read back from what
/// the plan persisted: its runs' inputs, and the versions its runs produce.
pub async fn pinned_execution_plan_versions<S: SeesProjectRows, M: AccessMode>(
    conn: &mut DomainConnection<Apiserver, S, M>,
    execution_plan: &ExecutionPlan,
    logical_function_runs: &[LogicalFunctionRunInsertDB],
    inputs: &[LogicalFunctionRunInputInsertDB],
) -> Result<ResolvedExecutionPlan, TdError> {
    let producers: Vec<Option<LogicalFunctionRunId>> = logical_function_runs
        .iter()
        .map(|lfr| Some(lfr.id.clone()))
        .collect();
    let produced: Vec<LogicalTableDataVersionDB> =
        conn.timeline().chunked().fetch_all(&producers, ()).await?;
    let produced_by_table: HashMap<TableId, LogicalTableDataVersionId> = produced
        .iter()
        .map(|l| (l.table_id, l.id.clone()))
        .collect();
    let mut table_of: HashMap<LogicalTableDataVersionId, TableId> = produced
        .into_iter()
        .map(|l| (l.base.id, l.base.table_id))
        .collect();
    // A trigger on a table the plan does not write pinned an older version.
    let elsewhere: Vec<LogicalTableDataVersionId> = inputs
        .iter()
        .filter(|i| i.requirement_dependency_pos.is_none())
        .filter_map(|i| i.requirement_logical_table_data_version_id.clone())
        .filter(|id| !table_of.contains_key(id))
        .collect();
    if !elsewhere.is_empty() {
        let read: Vec<LogicalTableDataVersionDB> =
            conn.timeline().chunked().fetch_all(&elsewhere, ()).await?;
        table_of.extend(read.into_iter().map(|l| (l.base.id, l.base.table_id)));
    }

    let lfr_of: HashMap<FunctionId, &LogicalFunctionRunId> = logical_function_runs
        .iter()
        .map(|lfr| (lfr.function_id, &lfr.id))
        .collect();
    let mut inputs_of: HashMap<&LogicalFunctionRunId, Vec<&LogicalFunctionRunInputInsertDB>> =
        HashMap::new();
    for input in inputs {
        inputs_of
            .entry(&input.logical_function_run_id)
            .or_default()
            .push(input);
    }
    for rows in inputs_of.values_mut() {
        rows.sort_by_key(|i| *i.requirement_version_pos);
    }

    let pinned = Pinned {
        produced_by_table,
        table_of,
        lfr_of,
        inputs_of,
    };
    execution_plan.map(
        |node| Ok(node.clone()),
        |edge, source, target| pinned.versions(edge, source, target),
    )
}

struct Pinned<'a> {
    produced_by_table: HashMap<TableId, LogicalTableDataVersionId>,
    table_of: HashMap<LogicalTableDataVersionId, TableId>,
    lfr_of: HashMap<FunctionId, &'a LogicalFunctionRunId>,
    inputs_of: HashMap<&'a LogicalFunctionRunId, Vec<&'a LogicalFunctionRunInputInsertDB>>,
}

impl Pinned<'_> {
    fn versions(
        &self,
        edge: &GraphEdge<Versions>,
        source: &GraphNode,
        target: &GraphNode,
    ) -> Result<ResolvedVersion, TdError> {
        let inner = match (edge, source, target) {
            (GraphEdge::Output { .. }, _, GraphNode::Table(table)) => {
                vec![self.produced_by_table.get(&table.table_id).cloned()]
            }
            (GraphEdge::Trigger { .. }, GraphNode::Table(table), GraphNode::Function(function)) => {
                let pinned = self
                    .inputs(function)?
                    .filter(|i| i.requirement_dependency_pos.is_none())
                    .filter_map(|i| i.requirement_logical_table_data_version_id.clone())
                    .find(|id| self.table_of.get(id) == Some(&table.table_id));
                vec![pinned]
            }
            (
                GraphEdge::Dependency { dependency, .. },
                GraphNode::Table(_),
                GraphNode::Function(function),
            ) => {
                let rows: Vec<_> = self
                    .inputs(function)?
                    .filter(|i| i.requirement_dependency_pos == Some(dependency.dep_pos))
                    .collect();
                if rows
                    .iter()
                    .any(|i| i.requirement_version_pos == VersionPos::NO_VERSIONS)
                {
                    Vec::new()
                } else {
                    rows.iter()
                        .map(|i| i.requirement_logical_table_data_version_id.clone())
                        .collect()
                }
            }
            _ => Err(api_error!(
                ApiError::InternalError,
                "Execution plan edge between unexpected nodes"
            ))?,
        };
        Ok(ResolvedVersion {
            inner,
            original: edge.versions().clone().into(),
        })
    }

    fn inputs(
        &self,
        function: &FunctionNode,
    ) -> Result<impl Iterator<Item = &LogicalFunctionRunInputInsertDB>, TdError> {
        let lfr = self.lfr_of.get(&function.function_id).ok_or_else(|| {
            api_error!(
                ApiError::InternalError,
                "Function '{}' of the execution has no run",
                function.name
            )
        })?;
        Ok(self.inputs_of.get(lfr).into_iter().flatten().copied())
    }
}
