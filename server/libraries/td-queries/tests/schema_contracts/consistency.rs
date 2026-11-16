//
// Copyright 2026 Tabsdata Inc.
//

//! The consistency checks pass on seeded data and catch what they claim to:
//! a session ahead of its user's epoch, and a collection left open in a
//! deleted project, which RLS would hide from a scoped reader.

use td_database::pool::TdPool;
use td_error::TdError;
use td_objects::dxo::auth::SessionDB;
use td_objects::dxo::user::UserDB;
use td_objects::types::basic::{AtTime, CollectionName, SessionEpoch, UserId};
use td_queries::Queries;
use td_queries::test_utils::{SeedEntry, assert_consistent, inconsistencies};

#[td_test::test(db)]
async fn seeded_data_is_consistent(db: TdPool) -> Result<(), TdError> {
    let project = db.seed().test_project().await?;
    db.scoped(project.project_id)
        .seed()
        .collection(&CollectionName::try_from("c_checked")?, &UserId::admin())
        .await?;
    assert_consistent(&db, true).await;
    Ok(())
}

#[td_test::test(db)]
async fn the_checks_catch_planted_faults(db: TdPool) -> Result<(), TdError> {
    let project = db.seed().test_project().await?;
    db.scoped(project.project_id)
        .seed()
        .collection(&CollectionName::try_from("c_orphaned")?, &UserId::admin())
        .await?;
    db.scoped(project.project_id)
        .seed()
        .collection(&CollectionName::try_from("c_backwards")?, &UserId::admin())
        .await?;
    let mut conn = db.begin().await.expect("a connection");
    sqlx::query(
        "UPDATE collections SET valid_to = valid_from - interval '1 day' WHERE name = 'c_backwards'",
    )
    .execute(&mut *conn)
    .await
    .expect("the collection's interval is reversed");
    sqlx::query(
        "UPDATE projects SET valid_to = now() WHERE project_id = $1 AND valid_to = 'infinity'",
    )
    .bind(project.project_id.to_string())
    .execute(&mut *conn)
    .await
    .expect("the project is closed");
    conn.commit().await.expect("committed");
    let admin: UserDB = db.fetch_one(&UserId::admin()).await?;
    let ahead = SessionEpoch::try_from(*admin.session_epoch + 1)?;
    db.insert(&SessionDB::new(
        admin.id,
        ahead,
        AtTime::default(),
        AtTime::default(),
    ))
    .await?;

    let found = inconsistencies(&db, false).await;
    for expected in [
        "structure: open collections of a deleted project",
        "identity: sessions ahead of their user's epoch",
        "scd2: collections: valid_from after valid_to",
    ] {
        assert!(
            found.iter().any(|f| f.starts_with(expected)),
            "`{expected}` not found in {found:?}"
        );
    }
    Ok(())
}
