//
// Copyright 2026 Tabsdata Inc.
//

//! What the locking reads buy, against a live PostgreSQL: `FOR UPDATE` makes a
//! second reader of the same rows **wait**, while a claim makes it **skip**.
//!
//! Primitive level, not service level, on purpose: the same assertion through
//! two concurrent service calls passes whether or not the reads lock, because
//! `tokio::join!` gives no control over the interleaving window.

use crate::Queries;
use crate::test_utils::SeedEntry;
use std::time::Duration;
use ta_objects::Dao;
use td_database::connection::PgConnectionExt;
use td_database::pool::TdPool;
use td_objects::types::basic::{BasePath, ProjectId, ProjectVersionId};

const WITHIN: Duration = Duration::from_secs(10);

/// A read shape over `projects`: the write DAOs there declare no `select`,
/// and what the lock covers is the row, not the projected columns.
#[Dao]
#[dao(table = "projects", ops(select))]
struct LockedProjectDao {
    #[dao(pk)]
    id: ProjectVersionId,
    project_id: ProjectId,
    base_path: BasePath,
}

/// `fetch_all_for_update` blocks a second reader of the same rows until the
/// first transaction ends; the same read without the lock is served while
/// the lock is held. The second half is what makes the first half mean
/// something.
#[td_test::test(db)]
async fn test_fetch_all_for_update_blocks_a_second_reader(db: TdPool) {
    let project = db.seed().test_project().await.unwrap();

    let mut holder = db.begin().await.unwrap();
    let locked = holder
        .for_update()
        .fetch_all::<LockedProjectDao>(&project.project_id)
        .await
        .unwrap();
    assert_eq!(locked.len(), 1, "the holder must have locked its row");

    // Reading the same row *without* the lock completes while the holder
    // still has it, so the wait asserted below comes from the lock and not
    // from the fixture. Released before the next acquire: the test pool
    // holds two connections, which is exactly what a lock waiter parks.
    {
        let mut reader = db.begin().await.unwrap();
        let unlocked: Vec<LockedProjectDao> = reader.fetch_all(&project.project_id).await.unwrap();
        assert_eq!(unlocked.len(), 1);
    }

    let mut waiter = db.begin().await.unwrap();
    let project_id = project.project_id;
    let waiting = tokio::spawn(async move {
        waiter
            .for_update()
            .fetch_all::<LockedProjectDao>(&project_id)
            .await
            .unwrap()
            .len()
    });
    assert!(
        holder.wait_until_blocking(1, WITHIN).await.unwrap(),
        "a second FOR UPDATE reader of the same row must wait"
    );
    holder.rollback().await.unwrap();
    assert_eq!(waiting.await.unwrap(), 1);
}
