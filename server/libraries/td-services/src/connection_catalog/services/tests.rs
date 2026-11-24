//
// Copyright 2026 Tabsdata Inc.
//

use self::explorer::found;
use crate::Services;
use crate::collection::services::connection::test_support::{
    collection_param, create_request, seed_dev_user,
};
use crate::connection_catalog::claims::{Settled, settle};
use crate::connection_catalog::ingest::MetadataRead;
use crate::connection_catalog::{ConnectionCatalog, Explorer};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use ta_services::service::Ctx;
use td_bridge::BridgeProviderHandle;
use td_bridge::test::TestBridgeProvider;
use td_database::access::{DbPool, Grant, InProject};
use td_database::pool::TdPool;
use td_database::pool::scoped::ScopedExt as _;
use td_error::{ApiError, TdError};
use td_objects::dxo::connection_catalog::{
    CatalogClaimWriteDB, CatalogWaitParams, ConnectionCatalogDBWithNames, ConnectionCatalogRead,
    EntityListParams, EntityRead,
};
use td_objects::dxo::crudl::{ListParams, ListResponse, RequestContext};
use td_objects::types::basic::{
    AccessTokenId, AtTime, CatalogWaitSecs, ConnectionCatalogId, ConnectionId, GroupName,
    IncludeFields, MetadataAttemptedOn, MetadataFailures, MetadataInFlight, ProjectId, SampleRows,
    TokenScope, UserId,
};
use td_objects::types::catalog::CatalogConfig;
use td_queries::Queries;
use td_queries::test_utils::{SeedEntry, seed_project_viewer};
use tracing::field::{Field, Visit};
use tracing::subscriber::Interest;
use tracing::{Event, Metadata, span};

mod check;
mod explorer;
mod maintain_catalog;
mod sample;
mod sweep;

const HASH_A: &str = "aaaa";
const HASH_B: &str = "bbbb";

/// Services exploring through `explorer`, their connections stored where
/// the services read them.
fn services(db: &TdPool, explorer: Option<Explorer>, config: CatalogConfig) -> Services {
    Services {
        bridge: Ctx::new(BridgeProviderHandle::new(Arc::new(
            TestBridgeProvider::default(),
        ))),
        connection_catalog: Ctx::new(ConnectionCatalog {
            explorer,
            ..ConnectionCatalog::default()
        }),
        catalog_config: Ctx::new(config),
        ..Services::with_defaults(db.clone())
    }
}

/// `services` exploring through `explorer` instead, on the same store.
fn exploring(services: &Services, explorer: Option<Explorer>) -> Services {
    Services {
        connection_catalog: Ctx::new(ConnectionCatalog {
            explorer,
            ..ConnectionCatalog::default()
        }),
        ..services.clone()
    }
}

/// A project with the `crm` source, created by services with no explorer;
/// its creation asks for a schema read, which the tests claim and store.
async fn project_with_source(db: &TdPool, config: CatalogConfig) -> (Services, ProjectId) {
    let project = db.seed().test_project().await.unwrap().project_id;
    let services = services(db, None, config);
    add_source(&services, project, "crm").await;
    (services, project)
}

async fn add_source(services: &Services, project: ProjectId, name: &str) {
    services
        .create_collection(create_request(project, name, Some(GroupName::source())))
        .await
        .unwrap();
}

fn as_user(user: UserId) -> RequestContext {
    RequestContext::with(AccessTokenId::default(), user)
}

fn admin() -> RequestContext {
    as_user(UserId::admin())
}

fn delegated(user: UserId) -> RequestContext {
    RequestContext::service_token(AccessTokenId::default(), user, TokenScope::Delegated)
}

fn rows(rows: i32) -> SampleRows {
    SampleRows::try_from(rows).unwrap()
}

fn wait(seconds: i64) -> CatalogWaitParams {
    CatalogWaitParams {
        wait: Some(CatalogWaitSecs::try_from(seconds).unwrap()),
    }
}

fn entity(fqn: &str, fields: &str) -> serde_json::Value {
    serde_json::json!({
        "fqn": fqn,
        "entity_kind": "table",
        "field_names": fields,
        "field_count": fields.split(' ').count(),
        "doc": {"name": fqn, "columns": fields.split(' ').collect::<Vec<_>>()},
    })
}

async fn connection_of(db: &TdPool, collection: &str) -> ConnectionId {
    let mut conn = db.begin().await.unwrap();
    let id: String = sqlx::query_scalar(
        "SELECT connection_id FROM collections WHERE name = $1 AND valid_to = 'infinity'",
    )
    .bind(collection)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    ConnectionId::try_from(id.as_str()).unwrap()
}

fn grant() -> Grant {
    Grant::asserted("connection catalog tests")
}

/// Claims `connection`'s catalog for a read whether it is due or not, as
/// the next-due route does when it is.
async fn claimed(
    services: &Services,
    project: ProjectId,
    connection: &ConnectionId,
) -> MetadataAttemptedOn {
    let pool = DbPool::new(services.pools.clone(), InProject::new(&project));
    let mut trx = pool.lock_project().begin().await.unwrap();
    let conn = trx.get(grant());
    let names: ConnectionCatalogDBWithNames = conn.fetch_one(connection).await.unwrap();
    let claim = MetadataAttemptedOn::try_from(AtTime::now()).unwrap();
    conn.upsert(&CatalogClaimWriteDB {
        id: ConnectionCatalogId::default(),
        connection_id: names.connection_id,
        collection_id: names.collection_id,
        kind: names.kind,
        metadata_attempted_on: claim,
        metadata_failures: MetadataFailures::try_from(*names.metadata_failures + 1).unwrap(),
        metadata_in_flight: MetadataInFlight::TRUE,
    })
    .await
    .unwrap();
    trx.commit().await.unwrap();
    claim
}

/// Claims `crm` and stores `answer` as its read, as the explorer does.
async fn settle_answer(
    services: &Services,
    db: &TdPool,
    project: ProjectId,
    answer: serde_json::Value,
) {
    let connection = connection_of(db, "crm").await;
    let claim = claimed(services, project, &connection).await;
    let pool = DbPool::new(services.pools.clone(), InProject::new(&project));
    let settled = settle(
        &pool,
        grant(),
        &connection,
        &claim,
        MetadataRead::of(answer.to_string()),
    )
    .await
    .unwrap();
    assert_eq!(settled, Settled::Stored);
}

/// Writes a metadata read of `crm` finding `entities`.
async fn seed(
    services: &Services,
    db: &TdPool,
    project: ProjectId,
    hash: &str,
    entities: Vec<serde_json::Value>,
) {
    settle_answer(services, db, project, found(hash, entities)).await;
}

async fn catalog(
    services: &Services,
    project: ProjectId,
    collection: &str,
    wait: CatalogWaitParams,
) -> Result<ConnectionCatalogRead, TdError> {
    services
        .read_connection_catalog(
            admin()
                .read((collection_param(collection), wait))
                .in_project(project),
        )
        .await
        .map(|response| response.data)
}

async fn refresh(
    services: &Services,
    ctx: RequestContext,
    project: ProjectId,
    collection: &str,
    wait: CatalogWaitParams,
) -> Result<ConnectionCatalogRead, TdError> {
    services
        .refresh_connection(
            ctx.create(collection_param(collection), wait)
                .in_project(project),
        )
        .await
        .map(|response| response.data)
}

async fn entities(
    services: &Services,
    project: ProjectId,
    fields: bool,
) -> Result<ListResponse<EntityRead>, TdError> {
    services
        .list_connection_entities(
            admin()
                .list(
                    (
                        collection_param("crm"),
                        EntityListParams {
                            fields: IncludeFields::from(fields),
                        },
                    ),
                    ListParams::default(),
                )
                .in_project(project),
        )
        .await
        .map(|response| response.data)
}

async fn text_revision(db: &TdPool) -> i64 {
    let mut conn = db.begin().await.unwrap();
    sqlx::query_scalar::<_, i64>("SELECT text_revision FROM connection_catalogs")
        .fetch_one(&mut *conn)
        .await
        .unwrap()
}

async fn entity_ids(db: &TdPool) -> Vec<(String, String)> {
    let mut conn = db.begin().await.unwrap();
    sqlx::query_as::<_, (String, String)>("SELECT fqn, id FROM connection_entities ORDER BY fqn")
        .fetch_all(&mut *conn)
        .await
        .unwrap()
}

/// Collects the `tabsdata::audit` events emitted on this thread.
#[derive(Clone, Default)]
struct AuditLog(Arc<Mutex<Vec<BTreeMap<String, String>>>>);

thread_local! {
    static AUDIT_SINK: std::cell::RefCell<Option<AuditLog>> = const { std::cell::RefCell::new(None) };
}

/// The process default subscriber, handing each audit event to the log of
/// the thread that emitted it. A scoped default would race other tests'
/// threads over each callsite's cached interest and lose events.
struct AuditSink;

impl AuditLog {
    fn capture() -> Self {
        static INSTALLED: std::sync::Once = std::sync::Once::new();
        INSTALLED.call_once(|| {
            tracing::subscriber::set_global_default(AuditSink)
                .expect("no other global subscriber in these tests");
        });
        let log = Self::default();
        AUDIT_SINK.with(|sink| *sink.borrow_mut() = Some(log.clone()));
        log
    }

    fn events(&self, event: &str) -> Vec<BTreeMap<String, String>> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|fields| fields.get("event").map(String::as_str) == Some(event))
            .cloned()
            .collect()
    }
}

struct Fields<'a>(&'a mut BTreeMap<String, String>);

impl Visit for Fields<'_> {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }
}

impl tracing::Subscriber for AuditSink {
    fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
        if self.enabled(metadata) {
            Interest::always()
        } else {
            Interest::never()
        }
    }

    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.target() == "tabsdata::audit"
    }

    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}

    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut fields = BTreeMap::new();
        event.record(&mut Fields(&mut fields));
        AUDIT_SINK.with(|sink| {
            if let Some(log) = sink.borrow().as_ref() {
                log.0.lock().unwrap().push(fields);
            }
        });
    }

    fn enter(&self, _: &span::Id) {}

    fn exit(&self, _: &span::Id) {}
}

#[td_test::test(db)]
async fn a_metadata_read_replaces_entities_unless_the_fingerprint_holds(db: TdPool) {
    let (services, project) = project_with_source(&db, CatalogConfig::default()).await;

    let created = text_revision(&db).await;
    seed(
        &services,
        &db,
        project,
        HASH_A,
        vec![
            entity("crm.public.invoices", "id amount"),
            entity("crm.public.accounts", "id name"),
        ],
    )
    .await;
    let explored = text_revision(&db).await;
    assert!(explored > created, "the first entities change the texts");
    let listed = entities(&services, project, false).await.unwrap();
    assert_eq!(listed.len, 2);
    assert!(listed.data.iter().all(|e| e.doc.is_none()));
    assert!(
        entities(&services, project, true)
            .await
            .unwrap()
            .data
            .iter()
            .all(|e| e.doc.is_some())
    );

    seed(
        &services,
        &db,
        project,
        HASH_A,
        vec![entity("crm.public.other", "x")],
    )
    .await;
    let read = catalog(&services, project, "crm", wait(0)).await.unwrap();
    assert_eq!(*read.entity_count, 2);
    assert_eq!(
        entities(&services, project, false).await.unwrap().len,
        2,
        "an unchanged fingerprint keeps the rows"
    );
    assert_eq!(
        text_revision(&db).await,
        explored,
        "an unchanged fingerprint keeps the texts"
    );

    seed(
        &services,
        &db,
        project,
        HASH_B,
        vec![entity("crm.public.other", "x")],
    )
    .await;
    let listed = entities(&services, project, false).await.unwrap();
    assert_eq!(listed.len, 1);
    assert_eq!(listed.data[0].fqn.to_string(), "crm.public.other");
    assert!(text_revision(&db).await > explored);
}

#[td_test::test(db)]
async fn a_changed_catalog_keeps_the_ids_of_the_entities_found_again(db: TdPool) {
    let (services, project) = project_with_source(&db, CatalogConfig::default()).await;
    seed(
        &services,
        &db,
        project,
        HASH_A,
        vec![
            entity("crm.public.invoices", "id amount"),
            entity("crm.public.orders", "id total"),
            entity("crm.public.retired", "id"),
        ],
    )
    .await;
    let before = entity_ids(&db).await;
    let revision = text_revision(&db).await;

    seed(
        &services,
        &db,
        project,
        HASH_B,
        vec![
            entity("crm.public.invoices", "id amount"),
            entity("crm.public.orders", "id total currency"),
            entity("crm.public.payments", "id"),
        ],
    )
    .await;

    let after = entity_ids(&db).await;
    let fqns: Vec<_> = after.iter().map(|(fqn, _)| fqn.as_str()).collect();
    assert_eq!(
        fqns,
        [
            "crm.public.invoices",
            "crm.public.orders",
            "crm.public.payments"
        ]
    );
    assert_eq!(after[0], before[0], "an unchanged entity keeps its id");
    assert_ne!(after[1].1, before[1].1, "a changed entity is written anew");
    assert!(text_revision(&db).await > revision);
}

#[td_test::test(db)]
async fn entities_past_the_cap_keep_the_first_by_fqn_and_say_truncated(db: TdPool) {
    let (services, project) = project_with_source(&db, CatalogConfig::default()).await;
    settle_answer(
        &services,
        &db,
        project,
        serde_json::json!({"status": "succeeded", "result": {
            "schema_hash": HASH_A, "truncated": true,
            "entities": [entity("crm.public.b", "x"), entity("crm.public.a", "x")]}}),
    )
    .await;
    let read = catalog(&services, project, "crm", wait(0)).await.unwrap();
    assert_eq!(*read.entity_count, 2);
    assert!(*read.truncated);
    let fqns: Vec<_> = entities(&services, project, false)
        .await
        .unwrap()
        .data
        .iter()
        .map(|e| e.fqn.to_string())
        .collect();
    assert_eq!(fqns, ["crm.public.a", "crm.public.b"]);
}

#[td_test::test(db)]
async fn a_delegated_token_develops_but_a_viewer_does_not_refresh(db: TdPool) {
    let (services, project) = project_with_source(&db, CatalogConfig::default()).await;
    let dev = seed_dev_user(&db, project).await;
    services
        .read_connection_catalog(
            delegated(dev)
                .read((collection_param("crm"), wait(0)))
                .in_project(project),
        )
        .await
        .unwrap();
    let viewer = seed_project_viewer(&db, project).await.unwrap().id;
    assert_eq!(
        refresh(&services, as_user(viewer), project, "crm", wait(0))
            .await
            .unwrap_err()
            .api_error(),
        ApiError::Forbidden
    );
    assert_eq!(
        catalog(&services, project, "ghost", wait(0))
            .await
            .unwrap_err()
            .api_error(),
        ApiError::NotFound
    );
}

#[test]
fn maintenance_samples_are_off_unless_configured() {
    let read =
        |yaml: &str| serde_yaml::from_str::<CatalogConfig>(yaml).map(|c| c.maintenance_samples);
    assert!(!read("{}").unwrap());
    assert!(read("maintenance_samples: true").unwrap());
    assert!(read("samples: true").is_err());
}

#[test]
fn the_refresh_interval_reads_durations_and_off() {
    let read = |yaml: &str| serde_yaml::from_str::<CatalogConfig>(yaml).map(|c| c.refresh_interval);
    assert_eq!(
        read("refresh_interval: 24h").unwrap(),
        Some(Duration::from_secs(86_400))
    );
    assert_eq!(read("refresh_interval: 'off'").unwrap(), None);
    assert_eq!(
        read("{}").unwrap(),
        Some(Duration::from_secs(3600)),
        "an hour by default"
    );
    assert!(read("refresh_interval: 0s").is_err());
    assert!(read("refresh_interval: soon").is_err());
}
