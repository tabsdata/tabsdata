//
// Copyright 2026 Tabsdata Inc.
//

//! Project create, rename and delete against each other and against
//! unauthorized callers: the loser gets a clean error, never a deadlock or a
//! raw constraint violation, and no caller without authority holds the
//! project's row.

use crate::Services;
use crate::project::delete_project_roles::delete_project_roles;
use crate::project::rename_project_roles::rename_project_roles;
use crate::project::seed_groups::seed_default_groups;
use crate::project::seed_project_roles::seed_project_roles;
use crate::tests::fixtures::{assert_blocking, assert_queued_on_lock, global_gate, project_gate};
use std::str::FromStr;
use td_database::access::{GatedConnection, Grant, InProject, ProjectLock, RW};
use td_database::pool::TdPool;
use td_error::{ApiError, TdError};
use td_objects::dxo::crudl::RequestContext;
use td_objects::dxo::project::{ProjectCreate, ProjectDB, ProjectParam, ProjectUpdate};
use td_objects::types::basic::{
    AccessTokenId, BasePath, ProjectIdName, ProjectName, UserEnabled, UserId, UserName,
};
use td_queries::Queries;
use td_queries::test_utils::probes::{lock_row_nowait, lock_table_exclusive};
use td_queries::test_utils::{SeedEntry, assert_consistent};

fn admin() -> RequestContext {
    RequestContext::with(AccessTokenId::default(), UserId::admin())
}

fn create(name: &str) -> Result<ProjectCreate, TdError> {
    Ok(ProjectCreate {
        name: ProjectName::try_from(name)?,
        description: "d".try_into()?,
        base_path: BasePath::default(),
        secrets: Vec::new(),
    })
}

fn rename(to: &str) -> Result<ProjectUpdate, TdError> {
    Ok(ProjectUpdate {
        name: Some(ProjectName::try_from(to)?),
        description: None,
        secrets: None,
    })
}

fn describe(as_: &str) -> Result<ProjectUpdate, TdError> {
    Ok(ProjectUpdate {
        name: None,
        description: Some(as_.try_into()?),
        secrets: None,
    })
}

fn param(name: &str) -> Result<ProjectParam, TdError> {
    Ok(ProjectParam {
        project: ProjectIdName::from_str(name)?,
    })
}

async fn create_project(services: &Services, name: &str) -> Result<(), TdError> {
    services
        .clone()
        .create_project(admin().create((), create(name)?))
        .await?;
    Ok(())
}

async fn renamed_under_gate(
    db: &TdPool,
    from: &str,
    to: &str,
) -> Result<(GatedConnection<RW<ProjectLock>, InProject>, ProjectDB), TdError> {
    let ctx = admin();
    let current: ProjectDB = db.scd2().fetch_one(&ProjectName::try_from(from)?).await?;
    let update = rename(to)?;
    let (mut gate, at) = project_gate(db, current.project_id).await?;
    let conn = gate.get(Grant::asserted("rename held open"));
    conn.scd2()
        .open(&current.updated(&update, &ctx), at)
        .await?;
    rename_project_roles(conn, &ctx, &current.project_id, &update, &current).await?;
    Ok((gate, current))
}

/// A user without `manage_project` on P tries to delete it. The
/// attempt must not lock P's row: while it is still deciding (held here on
/// the grants it loads), another unit can take P's row lock without waiting.
#[td_test::test(db)]
async fn test_an_unauthorized_delete_does_not_lock_the_project(db: TdPool) -> Result<(), TdError> {
    let p = db.seed().test_project().await?;
    let stranger = db
        .seed()
        .user(&UserName::try_from("u_stranger")?, &UserEnabled::TRUE)
        .await?;

    let mut gate = global_gate(&db).await?;
    lock_table_exclusive(gate.get(Grant::asserted("grants load held")), "users_roles")
        .await
        .expect("lock permissions");

    let services = Services::with_defaults(db.clone());
    let deleting = tokio::spawn(async move {
        let request =
            RequestContext::with(AccessTokenId::default(), stranger.id).delete(ProjectParam {
                project: ProjectIdName::from_str("test")?,
            });
        services.delete_project(request).await
    });
    assert_blocking(&mut gate, "the unauthorized delete").await;

    let probe = lock_row_nowait(
        gate.get(Grant::asserted("row lock probe")),
        "projects",
        &p.project_id.to_string(),
    )
    .await;
    drop(gate);
    let deleted = deleting.await.expect("delete task");

    assert!(deleted.is_err(), "the unauthorized delete went through");
    assert!(
        probe.is_ok(),
        "an unauthorized delete holds the project's row lock: {probe:?}"
    );
    assert_consistent(&db, false).await;
    Ok(())
}

/// P is renamed to `p_new` while a create of `p_new` is in flight
/// (held here after all its writes). The rename must lose with the same clean
/// error a rename to an already existing name gets, not a raw unique violation
/// or a deadlock.
#[td_test::test(db)]
async fn test_a_rename_racing_a_create_of_its_name_fails_cleanly(
    db: TdPool,
) -> Result<(), TdError> {
    let services = Services::with_defaults(db.clone());
    create_project(&services, "p_old").await?;

    let ctx = admin();
    let project_create = create("p_new")?;
    let project = project_create.to_dao(&ctx);
    let (mut gate, at) = project_gate(&db, project.project_id).await?;
    let conn = gate.get(Grant::asserted("create held open"));
    conn.topology().bump(&project.project_id, at).await?;
    conn.scd2().open(&project, at).await?;
    seed_default_groups(conn, &ctx, at).await?;
    seed_project_roles(conn, &ctx, &project.project_id, &project_create.name).await?;

    let renaming = tokio::spawn({
        let services = services.clone();
        async move {
            services
                .update_project(admin().update(param("p_old")?, rename("p_new")?))
                .await
        }
    });
    assert_blocking(&mut gate, "the rename").await;
    gate.commit().await?;
    let raced = renaming
        .await
        .expect("rename task")
        .expect_err("the name was taken");

    let sequential = services
        .clone()
        .update_project(admin().update(param("p_old")?, rename("p_new")?))
        .await
        .expect_err("the name is taken");
    assert_eq!(
        raced.code(),
        sequential.code(),
        "the racing rename failed with {raced}"
    );
    assert_consistent(&db, false).await;
    Ok(())
}

/// A create of `p_new` while P's rename to `p_new` is in flight
/// (held here after all its writes). The create must lose with the same clean
/// error a create of an already existing name gets, not a raw unique
/// violation or a deadlock.
#[td_test::test(db)]
async fn test_a_create_racing_a_rename_to_its_name_fails_cleanly(
    db: TdPool,
) -> Result<(), TdError> {
    let services = Services::with_defaults(db.clone());
    create_project(&services, "p_old").await?;

    let ctx = admin();
    let current: ProjectDB = db
        .scd2()
        .fetch_one(&ProjectName::try_from("p_old")?)
        .await?;
    let update = rename("p_new")?;
    let (mut gate, at) = project_gate(&db, current.project_id).await?;
    let conn = gate.get(Grant::asserted("rename held open"));
    conn.scd2()
        .open(&current.updated(&update, &ctx), at)
        .await?;
    rename_project_roles(conn, &ctx, &current.project_id, &update, &current).await?;

    let creating = tokio::spawn({
        let services = services.clone();
        async move { create_project(&services, "p_new").await }
    });
    assert_blocking(&mut gate, "the create").await;
    gate.commit().await?;
    let raced = creating
        .await
        .expect("create task")
        .expect_err("the name was taken");

    let sequential = create_project(&services, "p_new")
        .await
        .expect_err("the name is taken");
    assert_eq!(
        raced.code(),
        sequential.code(),
        "the racing create failed with {raced}"
    );
    assert_consistent(&db, false).await;
    Ok(())
}

/// P is renamed while its delete is in flight (held here after it took P's
/// topology and closed P). The rename waits for P; then the delete drops
/// P's roles. Neither may fail with a deadlock: the delete goes through and the
/// rename either finds P gone or fails with a domain error.
#[td_test::test(db)]
async fn test_a_rename_racing_a_delete_does_not_deadlock(db: TdPool) -> Result<(), TdError> {
    let services = Services::with_defaults(db.clone());
    create_project(&services, "p_old").await?;

    let current: ProjectDB = db
        .scd2()
        .fetch_one(&ProjectName::try_from("p_old")?)
        .await?;
    let (mut gate, at) = project_gate(&db, current.project_id).await?;
    let conn = gate.get(Grant::asserted("delete held open"));
    conn.scd2()
        .close::<ProjectDB>(&current.project_id, at)
        .await?;

    let renaming = tokio::spawn({
        let services = services.clone();
        async move {
            services
                .update_project(admin().update(param("p_old")?, rename("p_new")?))
                .await
        }
    });
    assert_queued_on_lock(&current.project_id, "the rename").await;
    let cascade = delete_project_roles(
        gate.get(Grant::asserted("delete held open")),
        &current.project_id,
    )
    .await;
    if cascade.is_ok() {
        gate.commit().await?;
    } else {
        drop(gate);
    }
    let renamed = renaming.await.expect("rename task");

    assert!(
        cascade.is_ok(),
        "the project delete failed: {:?}",
        cascade.err()
    );
    if let Err(error) = renamed {
        assert_ne!(
            error.api_error(),
            ApiError::InternalError,
            "the rename failed: {error:?}"
        );
    }
    assert_consistent(&db, false).await;
    Ok(())
}

/// P is renamed while an update that resolved P by its old name waits for
/// P's lock. The update writes the project it resolved and locked, under its
/// new name.
#[td_test::test(db)]
async fn test_an_update_queued_behind_a_rename_writes_the_project_it_locked(
    db: TdPool,
) -> Result<(), TdError> {
    let services = Services::with_defaults(db.clone());
    create_project(&services, "p_old").await?;
    let (gate, current) = renamed_under_gate(&db, "p_old", "p_moved").await?;

    let updating = tokio::spawn({
        let services = services.clone();
        async move {
            services
                .update_project(admin().update(param("p_old")?, describe("changed")?))
                .await
        }
    });
    assert_queued_on_lock(&current.project_id, "the update").await;
    gate.commit().await?;
    updating.await.expect("update task")?;

    let after: ProjectDB = db.scd2().fetch_one(&current.project_id).await?;
    assert_eq!(after.name.as_str(), "p_moved");
    assert_eq!(after.description.as_str(), "changed");
    assert_consistent(&db, false).await;
    Ok(())
}

/// P is renamed while a delete that resolved P by its old name waits for P's
/// lock. The delete removes the project it resolved and locked.
#[td_test::test(db)]
async fn test_a_delete_queued_behind_a_rename_deletes_the_project_it_locked(
    db: TdPool,
) -> Result<(), TdError> {
    let services = Services::with_defaults(db.clone());
    create_project(&services, "p_old").await?;
    let (gate, current) = renamed_under_gate(&db, "p_old", "p_moved").await?;

    let deleting = tokio::spawn({
        let services = services.clone();
        async move {
            services
                .delete_project(admin().delete(param("p_old")?))
                .await
        }
    });
    assert_queued_on_lock(&current.project_id, "the delete").await;
    gate.commit().await?;
    deleting.await.expect("delete task")?;

    let left: Option<ProjectDB> = db.scd2().fetch_optional(&current.project_id).await?;
    assert!(left.is_none(), "the locked project outlived its delete");
    assert_consistent(&db, false).await;
    Ok(())
}
