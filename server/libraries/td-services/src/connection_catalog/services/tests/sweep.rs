//
// Copyright 2026 Tabsdata Inc.
//

use super::explorer::{explorer_at, fake_explorer_on};
use super::*;
use crate::collection::services::connection::test_support::upsert_request;
use crate::connection_catalog::claims::claim;
use crate::connection_catalog::due::{DueRule, DueState};
use crate::connection_catalog::{
    DUE_PAGE, MAX_ENTITIES, MAX_ENTITIES_BYTES, MAX_READ_IN_FLIGHT, METADATA_GRACE_SECS,
    METADATA_TIMEOUT, STORE_WINDOW_SECS,
};
use td_authz::identity::EXPLORER;
use td_database::access::AcrossProjects;
use td_database::domain::DomainPools;
use td_objects::dxo::connection_catalog::{
    ConnectionIdParam, MetadataClaimParams, MetadataDue, MetadataOutcome,
};
use td_objects::types::basic::{MetadataStatus, TokenScope};

const LONG: i64 = 55;

fn the_explorer() -> RequestContext {
    RequestContext::service_token(
        AccessTokenId::default(),
        EXPLORER.user_id(),
        TokenScope::Identity,
    )
}

/// `base` with an explorer configured; the tests claim and store the
/// schema reads it would pull.
async fn with_explorer(base: &Services) -> Services {
    let (address, _) = fake_explorer_on(&[]).await;
    exploring(base, Some(explorer_at(address)))
}

async fn next_due(services: &Services) -> Option<MetadataDue> {
    services
        .next_due_metadata(the_explorer().read(()))
        .await
        .unwrap()
        .data
}

async fn store_as(
    services: &Services,
    ctx: RequestContext,
    connection: ConnectionId,
    claim: &MetadataAttemptedOn,
    outcome: serde_json::Value,
) -> Result<(), TdError> {
    services
        .store_metadata(ctx.update(
            (
                ConnectionIdParam { connection },
                MetadataClaimParams { claim: *claim },
            ),
            MetadataOutcome(outcome.to_string()),
        ))
        .await
        .map(|response| response.data)
}

async fn store(services: &Services, due: &MetadataDue, outcome: serde_json::Value) {
    store_as(
        services,
        the_explorer(),
        due.connection_id,
        &due.claim,
        outcome,
    )
    .await
    .unwrap();
}

fn one_table() -> serde_json::Value {
    found(HASH_A, vec![entity("crm.public.invoices", "id amount")])
}

/// `collection`'s failures in a row, and whether a re-read is asked for.
async fn catalog_row(db: &TdPool, collection: &str) -> (i32, bool) {
    let connection = connection_of(db, collection).await;
    let mut conn = db.begin().await.unwrap();
    sqlx::query_as::<_, (i32, bool)>(
        "SELECT metadata_failures, refresh_requested_on IS NOT NULL \
         FROM connection_catalogs WHERE connection_id = $1",
    )
    .bind(connection.to_string())
    .fetch_one(&mut *conn)
    .await
    .unwrap()
}

/// Moves `collection`'s catalog stamps `hours` into the past.
async fn age(db: &TdPool, collection: &str, hours: i32) {
    let connection = connection_of(db, collection).await;
    let mut conn = db.begin().await.unwrap();
    sqlx::query(
        "UPDATE connection_catalogs SET \
         metadata_on = metadata_on - make_interval(hours => $2), \
         metadata_attempted_on = metadata_attempted_on - make_interval(hours => $2), \
         refresh_requested_on = refresh_requested_on - make_interval(hours => $2) \
         WHERE connection_id = $1",
    )
    .bind(connection.to_string())
    .bind(hours)
    .execute(&mut *conn)
    .await
    .unwrap();
    conn.commit().await.unwrap();
}

/// `collection`'s catalog failed twice in a row, last attempted `hours` ago.
async fn failed_twice(db: &TdPool, collection: &str, hours: i32) {
    let connection = connection_of(db, collection).await;
    let mut conn = db.begin().await.unwrap();
    sqlx::query(
        "UPDATE connection_catalogs SET metadata_failures = 2, \
         metadata_attempted_on = now() - make_interval(hours => $2) \
         WHERE connection_id = $1",
    )
    .bind(connection.to_string())
    .bind(hours)
    .execute(&mut *conn)
    .await
    .unwrap();
    conn.commit().await.unwrap();
}

/// The connections the due query and the due rule agree are due at `at`,
/// in the order the explorer is handed them.
async fn due_at(db: &TdPool, rule: &DueRule, at: &AtTime) -> Vec<ConnectionId> {
    let bounds = rule.query_bounds(at);
    let pool = DbPool::<AcrossProjects>::new(DomainPools::of_apiserver(db.clone()), AcrossProjects);
    let mut conn = pool.read().await.unwrap();
    let rows = conn
        .get(grant())
        .connection_catalogs()
        .due(
            at,
            &bounds.retried_before,
            &bounds.landed_before,
            bounds.read_before.as_ref(),
            u64::MAX >> 1,
        )
        .await
        .unwrap();
    assert!(
        rows.iter()
            .all(|row| rule.is_due(&DueState::from(row), at.timestamp_millis())),
        "the query selects only due catalogs"
    );
    rows.into_iter().map(|row| row.connection_id).collect()
}

fn millis_after(claim: &MetadataAttemptedOn, millis: i64) -> AtTime {
    AtTime::from(***claim + chrono::Duration::milliseconds(millis))
}

/// More sources than a page of the due query, named `name0`, `name1`, ...
async fn add_page_of_sources(base: &Services, project: ProjectId, name: &str) -> Vec<String> {
    let mut names = vec![];
    for i in 0..=DUE_PAGE {
        let name = format!("{name}{i}");
        add_source(base, project, &name).await;
        names.push(name);
    }
    names
}

/// Every catalog of `services` read once, so none is due.
async fn read_all(services: &Services) {
    while let Some(due) = next_due(services).await {
        store(services, &due, one_table()).await;
    }
}

#[td_test::test(db)]
async fn next_due_hands_each_due_catalog_out_once(db: TdPool) {
    let (base, project) = project_with_source(&db, CatalogConfig::default()).await;
    add_source(&base, project, "crm2").await;
    let services = with_explorer(&base).await;

    let (a, b) = tokio::join!(next_due(&services), next_due(&services));
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_ne!(a.connection_id, b.connection_id);
    assert!(next_due(&services).await.is_none(), "both are claimed");

    let crm = connection_of(&db, "crm").await;
    let due = if a.connection_id == crm { &a } else { &b };
    assert_eq!(due.project_id, project);
    assert_eq!(due.connection["type"], "mysqlSrcConn");
    assert_eq!(due.secrets[0].value.as_deref(), Some("hunter2"));
    assert_eq!(due.known_schema_hash, None);
    assert_eq!(due.max_entities, MAX_ENTITIES);
    assert_eq!(due.max_entities_bytes, MAX_ENTITIES_BYTES);
    assert_eq!(due.timeout_seconds, METADATA_TIMEOUT.as_secs());
    assert_eq!(due.grace_seconds, METADATA_GRACE_SECS);
    assert_eq!(due.store_window_seconds, STORE_WINDOW_SECS);

    add_source(&base, project, "crm3").await;
    let (a, b) = tokio::join!(next_due(&services), next_due(&services));
    assert_eq!(
        a.is_some() as u8 + b.is_some() as u8,
        1,
        "one due catalog goes to one caller"
    );
}

#[td_test::test(db)]
async fn asked_for_catalogs_come_first_then_the_longest_overdue(db: TdPool) {
    let (base, project) = project_with_source(&db, CatalogConfig::default()).await;
    add_source(&base, project, "crm2").await;
    add_source(&base, project, "crm3").await;
    let services = with_explorer(&base).await;
    read_all(&services).await;
    age(&db, "crm", 3).await;
    age(&db, "crm2", 5).await;
    refresh(&services, admin(), project, "crm3", wait(0))
        .await
        .unwrap();

    let mut order = vec![];
    while let Some(due) = next_due(&services).await {
        order.push(due.connection_id);
    }
    assert_eq!(
        order,
        [
            connection_of(&db, "crm3").await,
            connection_of(&db, "crm2").await,
            connection_of(&db, "crm").await,
        ]
    );
}

#[td_test::test(db)]
async fn an_asked_for_catalog_comes_first_past_a_page_of_overdue_ones(db: TdPool) {
    let (base, project) = project_with_source(&db, CatalogConfig::default()).await;
    let overdue = add_page_of_sources(&base, project, "old").await;
    let services = with_explorer(&base).await;
    read_all(&services).await;
    for name in &overdue {
        age(&db, name, 5).await;
    }
    refresh(&services, admin(), project, "crm", wait(0))
        .await
        .unwrap();

    let due = next_due(&services).await.unwrap();
    assert_eq!(due.connection_id, connection_of(&db, "crm").await);
}

#[td_test::test(db)]
async fn catalogs_backing_off_do_not_hide_a_due_one(db: TdPool) {
    let (base, project) = project_with_source(&db, CatalogConfig::default()).await;
    let failing = add_page_of_sources(&base, project, "failing").await;
    add_source(&base, project, "lapsed").await;
    let services = with_explorer(&base).await;
    read_all(&services).await;
    for name in &failing {
        failed_twice(&db, name, 3).await;
    }
    failed_twice(&db, "lapsed", 6).await;
    age(&db, "crm", 2).await;

    let lapsed = next_due(&services).await.unwrap();
    assert_eq!(lapsed.connection_id, connection_of(&db, "lapsed").await);
    let due = next_due(&services).await.unwrap();
    assert_eq!(due.connection_id, connection_of(&db, "crm").await);
    assert!(
        next_due(&services).await.is_none(),
        "two failures back off 4h"
    );
}

#[td_test::test(db)]
async fn a_request_after_a_failure_is_due_at_once_once_settled(db: TdPool) {
    let (base, project) = project_with_source(&db, CatalogConfig::default()).await;
    add_source(&base, project, "crm2").await;
    let services = with_explorer(&base).await;
    let failed = serde_json::json!({"status": "failed",
        "error": {"code": "metadata_failed", "message": "access denied"}});
    while let Some(due) = next_due(&services).await {
        store(&services, &due, failed.clone()).await;
    }
    assert!(next_due(&services).await.is_none(), "one failure: 2h");

    refresh(&services, admin(), project, "crm", wait(0))
        .await
        .unwrap();
    let due = next_due(&services)
        .await
        .expect("asked for right after the stored failure");
    assert_eq!(due.connection_id, connection_of(&db, "crm").await);
    assert!(
        next_due(&services).await.is_none(),
        "the failed catalog nobody asked for still backs off"
    );

    refresh(&services, admin(), project, "crm", wait(0))
        .await
        .unwrap();
    assert!(
        next_due(&services).await.is_none(),
        "asked for while a read is in flight"
    );
    store(&services, &due, failed).await;
    assert_eq!(
        next_due(&services).await.unwrap().connection_id,
        connection_of(&db, "crm").await,
        "once the in-flight failure settles, the pending request is due at once"
    );
}

#[td_test::test(db)]
async fn an_unsupported_connection_is_due_only_when_asked_for(db: TdPool) {
    let (base, project) = project_with_source(&db, CatalogConfig::default()).await;
    let services = with_explorer(&base).await;
    let unsupported = serde_json::json!({"status": "succeeded", "result": {"supported": false}});
    let due = next_due(&services).await.unwrap();
    store(&services, &due, unsupported).await;
    let read = catalog(&services, project, "crm", wait(0)).await.unwrap();
    assert_eq!(read.metadata_status, MetadataStatus::Unsupported);
    assert!(!read.refreshing);
    age(&db, "crm", 1000).await;
    assert!(
        next_due(&services).await.is_none(),
        "no periodic re-read for it"
    );
}

#[td_test::test(db)]
async fn a_refresh_reads_an_unsupported_connection_again(db: TdPool) {
    let (base, project) = project_with_source(&db, CatalogConfig::default()).await;
    let services = with_explorer(&base).await;
    let unsupported = serde_json::json!({"status": "succeeded", "result": {"supported": false}});
    let due = next_due(&services).await.unwrap();
    store(&services, &due, unsupported.clone()).await;
    age(&db, "crm", 1).await;

    let read = refresh(&services, admin(), project, "crm", wait(0))
        .await
        .unwrap();
    assert_eq!(read.metadata_status, MetadataStatus::Unsupported);
    assert!(read.refreshing);
    let due = next_due(&services).await.expect("asked for");
    store(&services, &due, unsupported).await;
    assert!(
        !catalog(&services, project, "crm", wait(0))
            .await
            .unwrap()
            .refreshing
    );
    assert!(next_due(&services).await.is_none());

    refresh(&services, admin(), project, "crm", wait(0))
        .await
        .unwrap();
    next_due(&services).await.expect("asked for again");
    assert!(next_due(&services).await.is_none(), "its read is in flight");
    age(&db, "crm", 1).await;
    assert_eq!(
        next_due(&services).await.map(|due| due.connection_id),
        Some(connection_of(&db, "crm").await),
        "a read that never reported is handed out again for its request"
    );
}

#[td_test::test(db)]
async fn with_the_interval_off_only_new_or_asked_for_catalogs_are_due(db: TdPool) {
    let off = CatalogConfig {
        refresh_interval: None,
        ..CatalogConfig::default()
    };
    let (base, project) = project_with_source(&db, off).await;
    let services = with_explorer(&base).await;
    let due = next_due(&services).await.expect("never read");
    store(&services, &due, one_table()).await;
    refresh(&services, admin(), project, "crm", wait(0))
        .await
        .unwrap();
    let due = next_due(&services).await.expect("asked for");
    store(&services, &due, one_table()).await;

    age(&db, "crm", 1000).await;
    assert!(next_due(&services).await.is_none(), "an old read stays");
    let hourly = Services {
        catalog_config: Ctx::new(CatalogConfig::default()),
        ..services.clone()
    };
    assert!(
        next_due(&hourly).await.is_some(),
        "unless the interval is on"
    );
}

#[td_test::test(db)]
async fn a_claim_counts_a_failure_until_its_outcome_is_stored(db: TdPool) {
    let (base, project) = project_with_source(&db, CatalogConfig::default()).await;
    let services = with_explorer(&base).await;
    assert_eq!(catalog_row(&db, "crm").await, (0, true));

    let due = next_due(&services).await.unwrap();
    assert_eq!(catalog_row(&db, "crm").await, (1, true));
    let read = catalog(&services, project, "crm", wait(0)).await.unwrap();
    assert!(read.refreshing, "asked for at create, not stored yet");
    assert!(
        next_due(&services).await.is_none(),
        "a read in flight is not handed out again"
    );

    store(&services, &due, one_table()).await;
    assert_eq!(catalog_row(&db, "crm").await, (0, false));
    let read = catalog(&services, project, "crm", wait(0)).await.unwrap();
    assert!(!read.refreshing);
    assert_eq!(read.metadata_status, MetadataStatus::Ok);
    assert_eq!(*read.entity_count, 1);

    age(&db, "crm", 1).await;
    let due = next_due(&services).await.unwrap();
    assert_eq!(due.known_schema_hash.as_ref().unwrap().as_str(), HASH_A);
    let failed = serde_json::json!({"status": "failed",
        "error": {"code": "metadata_failed", "message": "access denied"}});
    store(&services, &due, failed).await;
    assert_eq!(catalog_row(&db, "crm").await, (1, false), "counted once");
    let read = catalog(&services, project, "crm", wait(0)).await.unwrap();
    assert_eq!(read.metadata_status, MetadataStatus::Error);
    assert_eq!(read.metadata_error.unwrap().as_str(), "access denied");
    assert_eq!(*read.entity_count, 1, "the last good entities stay");

    age(&db, "crm", 2).await;
    let due = next_due(&services).await.unwrap();
    let timeout = serde_json::json!({"status": "timeout",
        "error": {"code": "timeout", "message": "past 90s"}});
    store(&services, &due, timeout).await;
    assert_eq!(catalog_row(&db, "crm").await, (2, false));
    let read = catalog(&services, project, "crm", wait(0)).await.unwrap();
    assert_eq!(read.metadata_status, MetadataStatus::Timeout);
}

#[td_test::test(db)]
async fn a_claimed_read_that_never_stores_leaves_its_request_pending(db: TdPool) {
    let (base, project) = project_with_source(&db, CatalogConfig::default()).await;
    let services = with_explorer(&base).await;
    read_all(&services).await;
    let connection = connection_of(&db, "crm").await;
    refresh(&services, admin(), project, "crm", wait(0))
        .await
        .unwrap();
    let lost = next_due(&services).await.unwrap();
    assert_eq!(catalog_row(&db, "crm").await, (1, true));
    assert!(
        catalog(&services, project, "crm", wait(0))
            .await
            .unwrap()
            .refreshing
    );

    let rule = DueRule::new(CatalogConfig::default().refresh_interval);
    let window = MAX_READ_IN_FLIGHT.as_millis() as i64;
    let pool = DbPool::new(services.pools.clone(), InProject::new(&project));
    let in_flight = millis_after(&lost.claim, window - 1);
    assert!(due_at(&db, &rule, &in_flight).await.is_empty());
    assert!(
        claim(&pool, grant(), &connection, &rule, &in_flight)
            .await
            .unwrap()
            .is_none(),
        "its read may still be in flight"
    );
    let landed = millis_after(&lost.claim, window);
    assert_eq!(
        due_at(&db, &rule, &landed).await,
        [connection],
        "due again past the read in flight, not the 2h backoff"
    );
    let (_, again) = claim(&pool, grant(), &connection, &rule, &landed)
        .await
        .unwrap()
        .expect("handed out again");
    assert_eq!(catalog_row(&db, "crm").await, (2, true));
    let after = millis_after(&again, window);
    assert_eq!(
        due_at(&db, &rule, &after).await,
        [connection],
        "and again past a 4h backoff, while the request is pending"
    );
    assert!(
        catalog(&services, project, "crm", wait(0))
            .await
            .unwrap()
            .refreshing
    );

    store_as(&services, the_explorer(), connection, &again, one_table())
        .await
        .unwrap();
    assert_eq!(catalog_row(&db, "crm").await, (0, false));
    assert!(
        !catalog(&services, project, "crm", wait(0))
            .await
            .unwrap()
            .refreshing
    );
    assert!(due_at(&db, &rule, &after).await.is_empty());
}

#[td_test::test(db)]
async fn the_due_query_selects_what_the_due_rule_calls_due(db: TdPool) {
    let (base, project) = project_with_source(&db, CatalogConfig::default()).await;
    let services = with_explorer(&base).await;
    read_all(&services).await;
    let connection = connection_of(&db, "crm").await;
    let pool = DbPool::new(services.pools.clone(), InProject::new(&project));
    let now = AtTime::now().timestamp_millis();
    let at = AtTime::from(chrono::DateTime::from_timestamp_millis(now).unwrap());
    let window = MAX_READ_IN_FLIGHT.as_millis() as i64;
    let hour = 3_600_000;

    let attempts = [
        None,
        Some(now),
        Some(now - window + 1),
        Some(now - window),
        Some(now - 2 * hour + 1),
        Some(now - 2 * hour),
        Some(now - 200 * hour),
    ];
    let mut checked = 0;
    for interval in [Some(Duration::from_secs(3600)), None] {
        let rule = DueRule::new(interval);
        for unsupported in [false, true] {
            for failures in [0, 1, 2, 40] {
                for in_flight in [false, true] {
                    for attempted in attempts {
                        let mut requests = vec![None, Some(now + 1), Some(now)];
                        if let Some(attempted) = attempted {
                            requests.extend([
                                Some(attempted - 1),
                                Some(attempted),
                                Some(attempted + 1),
                            ]);
                        }
                        for requested in requests {
                            for explored in [None, Some(now - hour), Some(now - hour + 1)] {
                                let state = DueState {
                                    explored,
                                    attempted,
                                    failures,
                                    in_flight,
                                    requested,
                                    unsupported,
                                };
                                set_due_state(&db, &connection, &state).await;
                                let names: ConnectionCatalogDBWithNames = {
                                    let mut conn = pool.read().await.unwrap();
                                    conn.get(grant()).fetch_one(&connection).await.unwrap()
                                };
                                assert_eq!(DueState::from(&names), state);
                                let selected = due_at(&db, &rule, &at).await.contains(&connection);
                                assert_eq!(
                                    selected,
                                    rule.is_due(&state, now),
                                    "{state:?} with {interval:?}"
                                );
                                checked += 1;
                            }
                        }
                    }
                }
            }
        }
    }
    assert!(checked > 1000, "{checked}");
}

async fn set_due_state(db: &TdPool, connection: &ConnectionId, state: &DueState) {
    let mut conn = db.begin().await.unwrap();
    sqlx::query(
        "UPDATE connection_catalogs SET \
         metadata_on = 'epoch'::timestamptz + $2 * interval '1 millisecond', \
         metadata_attempted_on = 'epoch'::timestamptz + $3 * interval '1 millisecond', \
         metadata_failures = $4, \
         metadata_in_flight = $5, \
         refresh_requested_on = 'epoch'::timestamptz + $6 * interval '1 millisecond', \
         metadata_status = $7 \
         WHERE connection_id = $1",
    )
    .bind(connection.to_string())
    .bind(state.explored)
    .bind(state.attempted)
    .bind(state.failures as i32)
    .bind(state.in_flight)
    .bind(state.requested)
    .bind(if state.unsupported {
        "unsupported"
    } else {
        "ok"
    })
    .execute(&mut *conn)
    .await
    .unwrap();
    conn.commit().await.unwrap();
}

#[td_test::test(db)]
async fn an_unchanged_outcome_keeps_the_entities_and_their_ids(db: TdPool) {
    let (base, project) = project_with_source(&db, CatalogConfig::default()).await;
    let services = with_explorer(&base).await;
    let due = next_due(&services).await.unwrap();
    store(&services, &due, one_table()).await;
    let ids = entity_ids(&db).await;
    let revision = text_revision(&db).await;

    refresh(&services, admin(), project, "crm", wait(0))
        .await
        .unwrap();
    let due = next_due(&services).await.unwrap();
    store(
        &services,
        &due,
        serde_json::json!({"status": "succeeded",
            "result": {"schema_hash": HASH_A, "unchanged": true, "truncated": true}}),
    )
    .await;
    let read = catalog(&services, project, "crm", wait(0)).await.unwrap();
    assert!(*read.truncated);
    assert_eq!(entity_ids(&db).await, ids);
    assert_eq!(text_revision(&db).await, revision);

    refresh(&services, admin(), project, "crm", wait(0))
        .await
        .unwrap();
    let due = next_due(&services).await.unwrap();
    store(
        &services,
        &due,
        found(HASH_B, vec![entity("crm.public.orders", "id")]),
    )
    .await;
    let read = catalog(&services, project, "crm", wait(0)).await.unwrap();
    assert_eq!(read.schema_hash.unwrap().as_str(), HASH_B);
    assert!(text_revision(&db).await > revision);
}

#[td_test::test(db)]
async fn an_unreadable_connection_is_stored_as_a_failed_read(db: TdPool) {
    let (base, project) = project_with_source(&db, CatalogConfig::default()).await;
    let services = with_explorer(&base).await;
    let connection = connection_of(&db, "crm").await;
    services
        .bridge
        .connection_store()
        .delete(&project, &connection)
        .await
        .unwrap();

    assert!(next_due(&services).await.is_none());
    let read = catalog(&services, project, "crm", wait(0)).await.unwrap();
    assert_eq!(read.metadata_status, MetadataStatus::Error);
    assert_eq!(
        read.metadata_error.unwrap().as_str(),
        "the connection could not be read from its store"
    );
    assert_eq!(catalog_row(&db, "crm").await, (1, false));
}

#[td_test::test(db)]
async fn an_outcome_for_a_deleted_or_unclaimed_catalog_is_refused(db: TdPool) {
    let (base, project) = project_with_source(&db, CatalogConfig::default()).await;
    let services = with_explorer(&base).await;
    let connection = connection_of(&db, "crm").await;

    let never = MetadataAttemptedOn::try_from(AtTime::now()).unwrap();
    let refused = store_as(&services, the_explorer(), connection, &never, one_table())
        .await
        .unwrap_err();
    assert_eq!(refused.api_error(), ApiError::Any(409));

    let due = next_due(&services).await.unwrap();
    let again = claimed(&services, project, &connection).await;
    let stale = store_as(
        &services,
        the_explorer(),
        connection,
        &due.claim,
        one_table(),
    )
    .await
    .unwrap_err();
    assert_eq!(stale.api_error(), ApiError::Any(409), "claimed again since");
    for _ in 0..2 {
        store_as(&services, the_explorer(), connection, &again, one_table())
            .await
            .unwrap();
    }

    refresh(&services, admin(), project, "crm", wait(0))
        .await
        .unwrap();
    let due = next_due(&services).await.unwrap();
    services
        .delete_collection(admin().delete(collection_param("crm")).in_project(project))
        .await
        .unwrap();
    let gone = store_as(
        &services,
        the_explorer(),
        connection,
        &due.claim,
        one_table(),
    )
    .await
    .unwrap_err();
    assert_eq!(gone.api_error(), ApiError::NotFound);
}

#[td_test::test(db)]
async fn only_the_explorer_claims_or_stores(db: TdPool) {
    let (base, _) = project_with_source(&db, CatalogConfig::default()).await;
    let services = with_explorer(&base).await;
    let refused = services
        .next_due_metadata(admin().read(()))
        .await
        .unwrap_err();
    assert_eq!(refused.api_error(), ApiError::Forbidden);

    let due = next_due(&services).await.unwrap();
    let refused = store_as(
        &services,
        admin(),
        due.connection_id,
        &due.claim,
        one_table(),
    )
    .await
    .unwrap_err();
    assert_eq!(refused.api_error(), ApiError::Forbidden);
}

#[td_test::test(db)]
async fn create_change_and_refresh_ask_for_a_reread(db: TdPool) {
    let (base, project) = project_with_source(&db, CatalogConfig::default()).await;
    let services = with_explorer(&base).await;
    assert!(catalog_row(&db, "crm").await.1, "create");
    read_all(&services).await;
    assert!(!catalog_row(&db, "crm").await.1);

    services
        .connection_upsert(upsert_request(project, "crm"))
        .await
        .unwrap();
    assert!(catalog_row(&db, "crm").await.1, "change");
    read_all(&services).await;

    let read = refresh(&services, admin(), project, "crm", wait(0))
        .await
        .unwrap();
    assert!(read.refreshing, "refresh");
    assert!(next_due(&services).await.is_some());
}

#[td_test::test(db)]
async fn a_change_during_a_read_is_read_again(db: TdPool) {
    let (base, project) = project_with_source(&db, CatalogConfig::default()).await;
    let services = with_explorer(&base).await;
    let due = next_due(&services).await.unwrap();
    services
        .connection_upsert(upsert_request(project, "crm"))
        .await
        .unwrap();
    store(&services, &due, one_table()).await;

    let read = catalog(&services, project, "crm", wait(0)).await.unwrap();
    assert!(read.refreshing, "the read began before the change");
    let again = next_due(&services).await.unwrap();
    assert_eq!(again.connection_id, due.connection_id);
    store(&services, &again, one_table()).await;
    assert!(
        !catalog(&services, project, "crm", wait(0))
            .await
            .unwrap()
            .refreshing
    );
}

#[td_test::test(db)]
async fn a_catalog_wait_ends_when_the_read_is_stored(db: TdPool) {
    let (base, project) = project_with_source(&db, CatalogConfig::default()).await;
    let services = with_explorer(&base).await;
    let waiting = tokio::spawn({
        let services = services.clone();
        async move { catalog(&services, project, "crm", wait(LONG)).await }
    });
    let due = next_due(&services).await.unwrap();
    store(&services, &due, one_table()).await;

    let read = waiting.await.unwrap().unwrap();
    assert!(!read.refreshing);
    assert_eq!(*read.entity_count, 1);
}

#[td_test::test(db)]
async fn a_refresh_wait_ends_when_the_read_is_stored(db: TdPool) {
    let (base, project) = project_with_source(&db, CatalogConfig::default()).await;
    let services = with_explorer(&base).await;
    read_all(&services).await;
    let waiting = tokio::spawn({
        let services = services.clone();
        async move { refresh(&services, admin(), project, "crm", wait(LONG)).await }
    });
    let due = loop {
        match next_due(&services).await {
            Some(due) => break due,
            None => tokio::task::yield_now().await,
        }
    };
    store(&services, &due, found(HASH_B, vec![])).await;

    let read = waiting.await.unwrap().unwrap();
    assert!(!read.refreshing);
    assert_eq!(read.schema_hash.unwrap().as_str(), HASH_B);
}

#[td_test::test(db)]
async fn without_an_explorer_nothing_is_refreshing(db: TdPool) {
    let (services, project) = project_with_source(&db, CatalogConfig::default()).await;
    assert!(catalog_row(&db, "crm").await.1);
    let read = catalog(&services, project, "crm", wait(LONG))
        .await
        .unwrap();
    assert!(!read.refreshing, "and a wait ends at once");
    let error = refresh(&services, admin(), project, "crm", wait(0))
        .await
        .unwrap_err();
    assert_eq!(error.api_error(), ApiError::Unavailable);
    assert!(
        error.to_string().contains("explorer_unavailable"),
        "{error}"
    );
}

#[td_test::test(db)]
async fn an_unchanged_outcome_for_a_fingerprint_the_catalog_lost_fails(db: TdPool) {
    let (base, project) = project_with_source(&db, CatalogConfig::default()).await;
    let services = with_explorer(&base).await;
    let due = next_due(&services).await.unwrap();
    store(&services, &due, one_table()).await;
    refresh(&services, admin(), project, "crm", wait(0))
        .await
        .unwrap();
    let due = next_due(&services).await.unwrap();
    store(
        &services,
        &due,
        serde_json::json!({"status": "succeeded",
            "result": {"schema_hash": HASH_B, "unchanged": true}}),
    )
    .await;

    let read = catalog(&services, project, "crm", wait(0)).await.unwrap();
    assert_eq!(read.metadata_status, MetadataStatus::Error);
    assert!(
        read.metadata_error
            .unwrap()
            .as_str()
            .starts_with("catalog_changed")
    );
    assert_eq!(*read.entity_count, 1, "the entities stay as they were");
    assert_eq!(catalog_row(&db, "crm").await, (1, false));
}

#[td_test::test(db)]
async fn an_invalid_entity_is_stored_as_a_failed_read(db: TdPool) {
    let (base, project) = project_with_source(&db, CatalogConfig::default()).await;
    let services = with_explorer(&base).await;
    let due = next_due(&services).await.unwrap();
    store(&services, &due, one_table()).await;
    refresh(&services, admin(), project, "crm", wait(0))
        .await
        .unwrap();

    let due = next_due(&services).await.unwrap();
    let mut bad = entity("crm.public.orders", "id");
    bad["entity_kind"] = serde_json::json!("k".repeat(101));
    store(&services, &due, found(HASH_B, vec![bad])).await;

    let read = catalog(&services, project, "crm", wait(0)).await.unwrap();
    assert_eq!(read.metadata_status, MetadataStatus::Error);
    let error = read.metadata_error.unwrap();
    assert!(
        error.as_str().contains("entity 'crm.public.orders'"),
        "{}",
        error.as_str()
    );
    assert_eq!(read.schema_hash.unwrap().as_str(), HASH_A);
    assert_eq!(*read.entity_count, 1, "the last good entities stay");
    assert_eq!(catalog_row(&db, "crm").await, (1, false));
}
