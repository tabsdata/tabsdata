//
// Copyright 2026 Tabsdata Inc.
//

use crate::group::assert_group_rename_available;
use ta_services::factory::service_factory;
use ta_services::service::Ctx;
use td_authz::AuthzContext;
use td_authz::rbac::{ManageProject, Project};
use td_database::access::{DbPool, InProject};
use td_error::TdError;
use td_objects::FromDao;
use td_objects::dxo::crudl::{UpdateRequest, WithinProject};
use td_objects::dxo::group::{Group, GroupDB, GroupDBWithNames, GroupParam, GroupUpdate};
use td_objects::errors::SqlError;
use td_queries::Queries;

#[service_factory]
async fn update_group(
    authz: Ctx<AuthzContext>,
    db: DbPool<InProject>,
    request: WithinProject<UpdateRequest<GroupUpdate, GroupParam>>,
) -> Result<Group, TdError> {
    let (project, request) = request.into_parts();
    let (ctx, param, update) = request.into_parts();
    let mut gated_trx = db.lock_project().begin().await?;
    let grant = authz
        .require::<Project, ManageProject>(&mut gated_trx, &ctx, &project)
        .await?;
    let at = gated_trx.locked_at();
    let conn = gated_trx.get(grant);

    // A group deleted meanwhile has no open version: not found, never
    // reopened.
    let current: GroupDB = conn.scd2().fetch_one(&param.group).await?;
    // A rename to a name already taken by another group in the project
    // reports a clean "already exists" error instead of the raw
    // unique-constraint violation from the write.
    assert_group_rename_available(conn, &update, &current).await?;

    conn.scd2()
        .open(&current.updated(&update, &ctx), at)
        .await
        .map_err(SqlError::already_exists)?;
    let with_names: GroupDBWithNames = conn.scd2().fetch_one(&current.group_id).await?;
    let read = Group::from_dao(with_names)?;
    gated_trx.commit().await?;
    Ok(read)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Services;
    use std::str::FromStr;
    use td_database::pool::TdPool;
    use td_database::pool::scoped::ScopedExt as _;
    use td_error::{TdError, assert_service_error};
    use td_objects::dxo::crudl::RequestContext;
    use td_objects::dxo::group::GroupDB;
    use td_objects::types::basic::{AccessTokenId, Description, GroupIdName, GroupName, UserId};
    use td_queries::Queries;
    use td_queries::test_utils::SeedEntry;

    #[td_test::test(db)]
    async fn test_update_group(db: TdPool) -> Result<(), TdError> {
        let p = db.seed().test_project().await?;
        let _ = db
            .scoped(p.project_id)
            .seed()
            .group(
                GroupName::try_from("analytics")?,
                Description::try_from("Analytics tier group")?,
            )
            .await?;

        let update = GroupUpdate {
            name: Some(GroupName::try_from("ml")?),
            description: Some(Description::try_from("ML platform group")?),
        };

        let request = RequestContext::with(AccessTokenId::default(), UserId::admin())
            .update(
                GroupParam {
                    group: GroupIdName::from_str("analytics")?,
                },
                update,
            )
            .in_project(p.project_id);

        let service = Services::with_defaults(db.clone());
        let response = service.update_group(request).await?.data;

        let found = db
            .scd2()
            .fetch_one::<GroupDB>(&GroupName::try_from("ml")?)
            .await?;
        assert_eq!(response.group_id, found.group_id);
        assert_eq!(response.name, found.name);
        assert_eq!(response.description, found.description);
        assert!(!*found.system);
        Ok(())
    }

    /// Renaming a group to a name already taken by another group in the project
    /// is rejected up front with a clean `SqlError::EntityAlreadyExists` (via
    /// the `assert_group_rename_available` pre-check) rather than the raw
    /// `UniqueViolation` from the unique index.
    #[td_test::test(db)]
    async fn test_update_rename_to_existing_name_rejected(db: TdPool) {
        let p = db.seed().test_project().await.unwrap();
        let _ = db
            .scoped(p.project_id)
            .seed()
            .group(
                GroupName::try_from("analytics").unwrap(),
                Description::try_from("Analytics tier group").unwrap(),
            )
            .await;
        let _ = db
            .scoped(p.project_id)
            .seed()
            .group(
                GroupName::try_from("ml").unwrap(),
                Description::try_from("ML platform group").unwrap(),
            )
            .await;

        let update = GroupUpdate {
            name: Some(GroupName::try_from("ml").unwrap()),
            description: None,
        };

        let request = RequestContext::with(AccessTokenId::default(), UserId::admin())
            .update(
                GroupParam {
                    group: GroupIdName::from_str("analytics").unwrap(),
                },
                update,
            )
            .in_project(p.project_id);

        let service = Services::with_defaults(db.clone());
        assert_service_error(service.update_group(request).await, |err| match err {
            td_objects::errors::SqlError::EntityAlreadyExists(_, _) => {}
            other => panic!("Expected 'EntityAlreadyExists', got {other:?}"),
        });
    }

    async fn rename(
        db: &TdPool,
        project: td_objects::types::basic::ProjectId,
        group: &str,
        name: &str,
    ) -> Result<Group, TdError> {
        let request = RequestContext::with(AccessTokenId::default(), UserId::admin())
            .update(
                GroupParam {
                    group: GroupIdName::from_str(group)?,
                },
                GroupUpdate {
                    name: Some(GroupName::try_from(name)?),
                    description: None,
                },
            )
            .in_project(project);
        Ok(Services::with_defaults(db.clone())
            .update_group(request)
            .await?
            .data)
    }

    #[td_test::test(db)]
    async fn test_rename_system_groups(db: TdPool) -> Result<(), TdError> {
        use td_objects::types::basic::{GroupKind, SystemGroupKind};

        let p = db.seed().test_project().await?;
        for (by, name, kind) in [
            ("sources", "ingest", SystemGroupKind::Sources),
            ("@destinations", "egest", SystemGroupKind::Destinations),
            ("@default", "staging", SystemGroupKind::Default),
        ] {
            let renamed = rename(&db, p.project_id, by, name).await?;
            assert_eq!(renamed.name, GroupName::try_from(name)?);
            assert!(*renamed.system);
            assert_eq!(renamed.kind, GroupKind::from(kind.clone()));

            let scoped = db.scoped(p.project_id);
            let by_kind = scoped
                .scd2()
                .fetch_one::<GroupDB>(&GroupIdName::Kind(kind))
                .await?;
            assert_eq!(by_kind.group_id, renamed.group_id);
            assert_eq!(by_kind.name, renamed.name);
            assert!(
                scoped
                    .scd2()
                    .fetch_optional::<GroupDB>(&GroupIdName::from_str(by.trim_start_matches('@'))?)
                    .await?
                    .is_none(),
                "the old name is free after the rename"
            );
        }

        let back = rename(&db, p.project_id, "@sources", "sources").await?;
        assert_eq!(back.name, GroupName::source());
        Ok(())
    }

    #[td_test::test(db)]
    async fn test_rename_sources_to_taken_name_rejected(db: TdPool) {
        let p = db.seed().test_project().await.unwrap();
        assert_service_error(
            rename(&db, p.project_id, "@sources", "destinations").await,
            |err| match err {
                td_objects::errors::SqlError::EntityAlreadyExists(_, _) => {}
                other => panic!("Expected 'EntityAlreadyExists', got {other:?}"),
            },
        );
    }
}
