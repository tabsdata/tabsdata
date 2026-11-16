//
// Copyright 2026 Tabsdata Inc.
//

//! A role membership belongs to a live user and to a role of the project it
//! was granted on, whatever runs concurrently with the grant.

use crate::Services;
use crate::project::delete_project_roles::delete_project_roles;
use crate::project::rename_project_roles::rename_project_roles;
use crate::project::seed_groups::seed_default_groups;
use crate::project::seed_project_roles::seed_project_roles;
use crate::tests::fixtures::{BLOCKED_WITHIN, assert_blocking, global_gate, project_gate};
use crate::user::delete_user_rows::delete_user_rows;
use std::str::FromStr;
use td_database::access::Grant;
use td_database::connection::PgConnectionExt;
use td_database::pool::TdPool;
use td_error::{ApiError, TdError};
use td_objects::dxo::crudl::RequestContext;
use td_objects::dxo::project::{ProjectCreate, ProjectDB, ProjectUpdate};
use td_objects::dxo::role::{RoleDB, RoleParam};
use td_objects::dxo::simple_permission::SimplePermissionGrant;
use td_objects::dxo::user::{UserDB, UserParam};
use td_objects::dxo::user_role::{UserRoleCreate, UserRoleDB};
use td_objects::types::basic::{
    AccessTokenId, BasePath, Description, ProjectIdName, ProjectName, RoleIdName, RoleKind,
    RoleName, SimplePermissionType, UserEnabled, UserId, UserIdName, UserName,
};
use td_queries::Queries;
use td_queries::test_utils::probes::lock_table_exclusive;
use td_queries::test_utils::{SeedEntry, seed_instant};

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

async fn memberships_of(db: &TdPool, user: &UserId) -> Result<Vec<UserRoleDB>, TdError> {
    let all: Vec<UserRoleDB> = db.fetch_all(()).await?;
    Ok(all.into_iter().filter(|m| &m.user_id == user).collect())
}

/// A role is granted to U while U's delete is in flight (held here
/// after it removed U's memberships and U). Once both commit, U must have no
/// membership left: either the grant fails or the delete removes it.
#[td_test::test(db)]
async fn test_a_grant_racing_a_user_delete_leaves_no_membership(db: TdPool) -> Result<(), TdError> {
    let user = db
        .seed()
        .user(&UserName::try_from("u_leaving")?, &UserEnabled::TRUE)
        .await?;
    db.seed()
        .role(RoleName::try_from("r_member")?, Description::try_from("d")?)
        .await?;

    let services = Services::with_defaults(db.clone());
    let mut gate = global_gate(&db).await?;
    let conn = gate.get(Grant::asserted("user delete held open"));
    let _: UserDB = conn.for_update().fetch_one(&user.id).await?;
    delete_user_rows(conn, &user.id).await?;

    let mut granting = tokio::spawn(async move {
        let request = admin().create(
            RoleParam {
                role: RoleIdName::from_str("r_member")?,
            },
            UserRoleCreate {
                user: UserName::try_from("u_leaving")?,
            },
        );
        services.create_user_role(request).await.map(|_| ())
    });
    let finished = tokio::select! {
        granted = &mut granting => Some(granted),
        _ = gate.get(Grant::asserted("blocking probe")).wait_until_blocking(1, BLOCKED_WITHIN) => None,
    };
    gate.commit().await?;
    let _ = match finished {
        Some(granted) => granted,
        None => granting.await,
    }
    .expect("grant task");

    let left = memberships_of(&db, &user.id).await?;
    assert!(
        left.is_empty(),
        "the deleted user kept {} membership(s)",
        left.len()
    );
    Ok(())
}

/// U holds the admin, dev and view roles of the empty project P
/// (granted in that order). P is deleted while U is deleted: P's delete is
/// held here after its role cascade, U's delete waits on it, then P's delete
/// closes P. Neither delete may fail with a deadlock; U's waits for P's and
/// then goes through.
#[td_test::test(db)]
async fn test_a_project_delete_and_a_user_delete_do_not_deadlock(
    db: TdPool,
) -> Result<(), TdError> {
    let services = Services::with_defaults(db.clone());
    let p = services
        .clone()
        .create_project(admin().create((), create("p_gone")?))
        .await?
        .data;
    let user = db
        .seed()
        .user(&UserName::try_from("u_gone")?, &UserEnabled::TRUE)
        .await?;
    let roles: Vec<RoleDB> = db.fetch_all(Some(p.project_id)).await?;
    for kind in [
        RoleKind::ProjectAdmin,
        RoleKind::ProjectDev,
        RoleKind::ProjectView,
    ] {
        let role = roles
            .iter()
            .find(|r| r.kind == kind)
            .expect("per-project role");
        db.seed().user_role(&user.id, &role.id).await?;
    }

    let (mut gate, at) = project_gate(&db, p.project_id).await?;
    let conn = gate.get(Grant::asserted("project delete held open"));
    let current: ProjectDB = conn
        .scd2()
        .fetch_one(&ProjectName::try_from("p_gone")?)
        .await?;
    delete_project_roles(conn, &current.project_id).await?;

    let deleting_user = tokio::spawn({
        let services = services.clone();
        async move {
            services
                .delete_user(admin().delete(UserParam {
                    user: UserIdName::from_str("u_gone")?,
                }))
                .await
        }
    });
    assert_blocking(&mut gate, "the user delete").await;

    let conn = gate.get(Grant::asserted("project delete held open"));
    conn.scd2()
        .close::<ProjectDB>(&current.project_id, at)
        .await?;
    gate.commit().await?;
    let user_deleted = deleting_user.await.expect("user delete task");

    if let Err(error) = user_deleted {
        assert_ne!(
            error.api_error(),
            ApiError::InternalError,
            "the user delete failed: {error:?}"
        );
    }
    Ok(())
}

/// `manage_project` on project `a` is granted to V while `a` is renamed
/// to `b` and another project is created as `a` (both held here while the
/// grant waits between resolving the project and resolving its role). The
/// membership must land in a role of the project the grant resolved and
/// authorized, or the grant must fail; never in the other project's role.
#[td_test::test(db)]
async fn test_a_simple_grant_lands_in_the_resolved_projects_role(
    db: TdPool,
) -> Result<(), TdError> {
    let services = Services::with_defaults(db.clone());
    let granted_on = services
        .clone()
        .create_project(admin().create((), create("a")?))
        .await?
        .data;
    let user = db
        .seed()
        .user(&UserName::try_from("u_grantee")?, &UserEnabled::TRUE)
        .await?;

    let (mut gate, _) = project_gate(&db, granted_on.project_id).await?;
    lock_table_exclusive(gate.get(Grant::asserted("role resolution held")), "roles")
        .await
        .expect("lock roles");

    let granting = tokio::spawn({
        let services = services.clone();
        async move {
            let grant = SimplePermissionGrant {
                user: UserName::try_from("u_grantee")?,
                permission: SimplePermissionType::ManageProject,
                project: Some(ProjectIdName::from_str("a")?),
            };
            services
                .grant_simple_permission(admin().create((), grant))
                .await
        }
    });
    assert_blocking(&mut gate, "the grant").await;

    let ctx = admin();
    let conn = gate.get(Grant::asserted("rename held open"));
    let current: ProjectDB = conn.scd2().fetch_one(&ProjectName::try_from("a")?).await?;
    let rename = ProjectUpdate {
        name: Some(ProjectName::try_from("b")?),
        description: None,
        secrets: None,
    };
    rename_project_roles(conn, &ctx, &current.project_id, &rename, &current).await?;
    conn.scd2()
        .open(&current.updated(&rename, &ctx), seed_instant())
        .await?;

    gate.commit().await?;
    let other_create = create("a")?;
    let other = other_create.to_dao(&ctx);
    let (mut creating, at) = project_gate(&db, other.project_id).await?;
    let conn = creating.get(Grant::asserted("create held open"));
    conn.topology().bump(&other.project_id, at).await?;
    conn.scd2().open(&other, at).await?;
    seed_default_groups(conn, &ctx, at).await?;
    seed_project_roles(conn, &ctx, &other.project_id, &other_create.name).await?;
    creating.commit().await?;
    let _ = granting.await.expect("grant task");

    for membership in memberships_of(&db, &user.id).await? {
        let role: RoleDB = db.fetch_one(&membership.role_id).await?;
        assert_eq!(
            role.project_id,
            Some(granted_on.project_id),
            "the grant on `a` put the user in {}",
            role.name
        );
    }
    Ok(())
}
