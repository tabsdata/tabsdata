//
// Copyright 2026 Tabsdata Inc.
//

pub mod matrix;
pub mod new_batch;
pub mod new_from;

use crate::Services;
use std::collections::BTreeMap;
use std::ops::RangeInclusive;
use std::str::FromStr;
use td_common::datetime::Timestamp;
use td_common::execution_status::WorkerCallbackStatus;
use td_common::status::ExitStatus;
use td_database::pool::TdPool;
use td_database::pool::scoped::ScopedExt as _;
use td_error::TdError;
use td_objects::and;
use td_objects::dxo::callback::{CallbackRequest, ExecutionCallbackRequest};
use td_objects::dxo::collection::{CollectionDB, CollectionParam};
use td_objects::dxo::crudl::RequestContext;
use td_objects::dxo::execution::ExecutionRequest;
use td_objects::dxo::function::{FunctionDB, FunctionParam, FunctionRegister, FunctionUpdate};
use td_objects::dxo::logical::{
    ActiveLogicalTableDataVersionDB, LogicalFunctionRunDB, LogicalFunctionRunInputDB,
    LogicalTableDataVersionDB,
};
use td_objects::dxo::physical_function_run::{FunctionRunParam, PhysicalFunctionRunDB};
use td_objects::dxo::table::TableDB;
use td_objects::dxo::worker::{WorkerDB, WorkerParam};
use td_objects::types::basic::{
    AccessTokenId, AtTime, CollectionIdName, CollectionName, ExecutionId, FunctionId,
    FunctionIdName, LogicalFunctionRunStatus, LogicalTableDataVersionId, OverrideDisabledTrigger,
    PhysicalFunctionRunId, PhysicalFunctionRunStatus, ProjectId, ProjectName, SkipIfRunning,
    TableId, TableName, TableNameDto, UserId, WorkerId,
};
use td_objects::types::composed::{TableDependencyDto, TableTriggerDto};
use td_queries::test_utils::SeedEntry;
use td_queries::{Queries, Since};

const ROUNDS: usize = 10;

fn admin() -> RequestContext {
    RequestContext::with(AccessTokenId::default(), UserId::admin())
}

fn collection() -> Result<CollectionParam, TdError> {
    Ok(CollectionParam {
        collection: CollectionIdName::from_str("c")?,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Outcome {
    started: Option<usize>,
    status: LogicalFunctionRunStatus,
    given: Vec<usize>,
}

struct Flow {
    services: Services,
    project: ProjectId,
    collection: CollectionDB,
    parent: FunctionDB,
    source: Option<String>,
    names: BTreeMap<FunctionId, String>,
    rounds: BTreeMap<ExecutionId, usize>,
}

impl Flow {
    async fn new(db: &TdPool, services: Services, project: &str) -> Result<Self, TdError> {
        let p = db.seed().project(ProjectName::try_from(project)?).await?;
        let collection = db
            .scoped(p.project_id)
            .seed()
            .collection(&CollectionName::try_from("c")?, &UserId::admin())
            .await?;
        let parent = db
            .scoped(p.project_id)
            .seed()
            .function(&collection, &register("parent"))
            .await?;
        let names = BTreeMap::from([(parent.function_id, "parent".to_string())]);
        Ok(Self {
            services,
            project: p.project_id,
            collection,
            parent,
            source: None,
            names,
            rounds: BTreeMap::new(),
        })
    }

    async fn child(
        &mut self,
        db: &TdPool,
        name: &str,
        triggers: &[&str],
        reads: &[String],
    ) -> Result<(), TdError> {
        self.add(db, name, triggers, reads, true).await
    }

    async fn function(
        &mut self,
        db: &TdPool,
        name: &str,
        triggers: &[&str],
    ) -> Result<(), TdError> {
        self.add(db, name, triggers, &[], false).await
    }

    async fn add(
        &mut self,
        db: &TdPool,
        name: &str,
        triggers: &[&str],
        reads: &[String],
        child: bool,
    ) -> Result<(), TdError> {
        let function = FunctionRegister {
            triggers: Some(
                triggers
                    .iter()
                    .map(|t| TableTriggerDto::try_from(*t))
                    .collect::<Result<_, _>>()?,
            ),
            dependencies: if reads.is_empty() {
                None
            } else {
                Some(dependencies(reads)?)
            },
            ..register(name)
        };
        let scoped = db.scoped(self.project);
        let added = if child {
            scoped
                .seed()
                .child_function(&self.collection, &function, &self.parent.function_id)
                .await?
        } else {
            scoped.seed().function(&self.collection, &function).await?
        };
        self.names.insert(added.function_id, name.to_string());
        Ok(())
    }

    async fn source(&mut self, db: &TdPool, name: &str) -> Result<(), TdError> {
        self.add(db, name, &[], &[], false).await?;
        self.source = Some(name.to_string());
        Ok(())
    }

    async fn reads(&self, name: &str, reads: &[String]) -> Result<(), TdError> {
        let request = admin()
            .update(
                (
                    collection()?,
                    FunctionParam {
                        function: FunctionIdName::from_str(name)?,
                    },
                ),
                FunctionUpdate {
                    dependencies: Some(dependencies(reads)?),
                    ..Default::default()
                },
            )
            .in_project(self.project);
        self.services.update_function(request).await?;
        Ok(())
    }

    async fn execute(&mut self, function: &str, round: usize) -> Result<ExecutionId, TdError> {
        let request = admin()
            .create(
                (
                    collection()?,
                    FunctionParam {
                        function: FunctionIdName::from_str(function)?,
                    },
                ),
                ExecutionRequest {
                    name: None,
                    function_only: false.into(),
                    override_disabled_trigger: OverrideDisabledTrigger::default(),
                    skip_if_running: SkipIfRunning::default(),
                    external_uid: None,
                },
            )
            .in_project(self.project);
        let execution = self.services.execute_function(request).await?.data.id;
        self.rounds.insert(execution.clone(), round);
        Ok(execution)
    }

    async fn drive(
        &self,
        db: &TdPool,
        execution: &ExecutionId,
        watched: &TableId,
    ) -> Result<BTreeMap<String, Outcome>, TdError> {
        let mut started: BTreeMap<FunctionId, usize> = BTreeMap::new();
        for round in 1..=ROUNDS {
            self.services.tick().await?;
            let runs: Vec<LogicalFunctionRunDB> =
                db.scoped(self.project).fetch_all(execution).await?;
            let mut progressed = false;
            for run in &runs {
                let attempts: Vec<PhysicalFunctionRunDB> = db.timeline().fetch_all(&run.id).await?;
                for attempt in attempts
                    .iter()
                    .filter(|a| a.status == PhysicalFunctionRunStatus::Dispatched)
                {
                    started.entry(run.function_id).or_insert(round);
                    let workers: Vec<WorkerDB> = db.fetch_all(&attempt.id).await?;
                    for worker in workers {
                        post_callback(db, &attempt.id, &worker.id, WorkerCallbackStatus::Running)
                            .await?;
                        post_callback(db, &attempt.id, &worker.id, WorkerCallbackStatus::Done)
                            .await?;
                    }
                    progressed = true;
                }
            }
            if !progressed {
                break;
            }
        }
        let runs: Vec<LogicalFunctionRunDB> = db.scoped(self.project).fetch_all(execution).await?;
        let mut outcomes = BTreeMap::new();
        for run in runs {
            let inputs: Vec<LogicalFunctionRunInputDB> = db
                .scoped(self.project)
                .chunked()
                .fetch_all(std::slice::from_ref(&run.id), ())
                .await?;
            let pinned: Vec<LogicalTableDataVersionId> = inputs
                .iter()
                .filter(|i| i.requirement_dependency_pos.is_some())
                .filter_map(|i| i.requirement_logical_table_data_version_id.clone())
                .collect();
            let read: Vec<LogicalTableDataVersionDB> = db
                .scoped(self.project)
                .timeline()
                .chunked()
                .fetch_all(&pinned, ())
                .await?;
            let plan_of: BTreeMap<_, _> = read
                .iter()
                .filter(|v| &v.base.table_id == watched)
                .filter_map(|v| Some((&v.base.id, *self.rounds.get(&v.base.execution_id)?)))
                .collect();
            let mut given: Vec<usize> = pinned
                .iter()
                .filter_map(|id| plan_of.get(id))
                .copied()
                .collect();
            given.sort();
            outcomes.insert(
                self.names[&run.function_id].clone(),
                Outcome {
                    started: started.get(&run.function_id).copied(),
                    status: run.status,
                    given,
                },
            );
        }
        Ok(outcomes)
    }

    async fn table(&self, db: &TdPool, name: &str) -> Result<TableId, TdError> {
        let table: TableDB = db
            .scd2()
            .fetch_first(and!(
                &self.collection.collection_id,
                &TableName::try_from(name)?
            ))
            .await?
            .expect("the watched table is registered");
        Ok(table.table_id)
    }

    /// The version of `table` the execution of `round` wrote.
    async fn version(
        &self,
        db: &TdPool,
        table: &str,
        round: usize,
    ) -> Result<LogicalTableDataVersionId, TdError> {
        let table_id = self.table(db, table).await?;
        let versions: Vec<ActiveLogicalTableDataVersionDB> = db
            .scoped(self.project)
            .timeline()
            .at(&AtTime::now(), &table_id)
            .fetch_since(Since {
                after: None,
                from: None,
                limit: None,
            })
            .await?;
        let version = versions
            .into_iter()
            .find(|v| self.rounds.get(&v.execution_id) == Some(&round))
            .expect("the round wrote the table");
        Ok(version.id.clone())
    }

    /// Executes `function` alone as `round`.
    async fn alone(
        &mut self,
        db: &TdPool,
        function: &str,
        watched: &str,
        round: usize,
    ) -> Result<BTreeMap<String, Outcome>, TdError> {
        let execution = self.execute(function, round).await?;
        let table_id = self.table(db, watched).await?;
        self.drive(db, &execution, &table_id).await
    }

    async fn run(
        &mut self,
        db: &TdPool,
        watched: &str,
        rounds: RangeInclusive<usize>,
        overlapping: bool,
    ) -> Result<Vec<BTreeMap<String, Outcome>>, TdError> {
        let table_id = self.table(db, watched).await?;
        let mut planned = Vec::new();
        let mut outcomes = Vec::new();
        for round in rounds {
            let source = match self.source.clone() {
                Some(source) => Some(self.execute(&source, round).await?),
                None => None,
            };
            let parent = self.execute("parent", round).await?;
            if overlapping {
                planned.push((source, parent));
            } else {
                outcomes.push(self.finish(db, (source, parent), &table_id).await?);
            }
        }
        for round in planned {
            outcomes.push(self.finish(db, round, &table_id).await?);
        }
        Ok(outcomes)
    }

    async fn finish(
        &self,
        db: &TdPool,
        (source, parent): (Option<ExecutionId>, ExecutionId),
        watched: &TableId,
    ) -> Result<BTreeMap<String, Outcome>, TdError> {
        if let Some(source) = source {
            self.drive(db, &source, watched).await?;
        }
        self.drive(db, &parent, watched).await
    }
}

fn dependencies(reads: &[String]) -> Result<Vec<TableDependencyDto>, TdError> {
    reads
        .iter()
        .map(|r| TableDependencyDto::try_from(r.as_str()))
        .collect()
}

fn committed(started: usize, given: &[usize]) -> Outcome {
    Outcome {
        started: Some(started),
        status: LogicalFunctionRunStatus::Committed,
        given: given.to_vec(),
    }
}

fn register(name: &str) -> FunctionRegister {
    FunctionRegister {
        tables: Some(vec![
            TableNameDto::try_from(format!("{name}_t0")).expect("valid test table name"),
        ]),
        ..FunctionRegister::transformer(name, &[])
    }
}

fn callback(status: WorkerCallbackStatus) -> CallbackRequest {
    CallbackRequest {
        start: Some(AtTime::from(
            Timestamp::try_from(123).expect("valid timestamp"),
        )),
        end: Some(AtTime::from(
            Timestamp::try_from(456).expect("valid timestamp"),
        )),
        status,
        error_message: None,
        exit_status: ExitStatus::Success.code(),
        output: None,
    }
}

pub async fn post_callback(
    db: &TdPool,
    function_run: &PhysicalFunctionRunId,
    worker: &WorkerId,
    status: WorkerCallbackStatus,
) -> Result<(), TdError> {
    let request = admin().update(
        (
            FunctionRunParam {
                function_run: function_run.clone(),
            },
            WorkerParam {
                worker: worker.clone(),
            },
        ),
        ExecutionCallbackRequest::report(callback(status)),
    );
    Services::with_defaults(db.clone())
        .execution_callback(request)
        .await
        .map(|_| ())
}
