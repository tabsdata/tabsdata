//
// Copyright 2026 Tabsdata Inc.
//

//! Makes `DbPool<..>` and `GatedConnection<M, S, D>` declarable as
//! `#[service_factory]` fn parameters. `InProject` is settled only from a
//! project-scoped request ([`ScopeOf`]), so a project-bound parameter on an
//! unscoped request does not compile.

use super::ProjectKey;
use super::{AcrossProjects, DbPool, DbScope, GatedConnection, Global, InProject, OpensIn};
use crate::domain::{DomainPools, ScopedBy};
use crate::pool::scoped::Scoped;
use crate::pool::{RegularPool, ServingPool};
use ta_services::factory::{Extract, ExtractMut, FieldAccessor, Finished, Pass};
use td_error::TdError;

#[diagnostic::on_unimplemented(
    message = "a `{Self}` parameter cannot be scoped from this request",
    note = "an `InProject` parameter needs a project-scoped request: the service fn's last \
            parameter must be `WithinProject<Request>`"
)]
pub(crate) trait ScopeOf<Req>: DbScope {
    fn of(request: &Req) -> Self;
}

impl<Req> ScopeOf<Req> for Global {
    fn of(_request: &Req) -> Self {
        Global
    }
}

impl<Req> ScopeOf<Req> for AcrossProjects {
    fn of(_request: &Req) -> Self {
        AcrossProjects
    }
}

impl<R, P: ProjectKey> ScopeOf<Scoped<R, P>> for InProject {
    fn of(request: &Scoped<R, P>) -> Self {
        InProject::new(&request.project)
    }
}

impl<Srv, Req, S: ScopeOf<Req>, D: ScopedBy<S>, P: ServingPool> Extract<Srv, Req>
    for DbPool<S, P, D>
where
    Srv: Sync,
    Req: Sync,
    DomainPools: FieldAccessor<Srv>,
{
    async fn extract(srv: &Srv, req: &Req) -> Result<Self, TdError> {
        Ok(DbPool::with(DomainPools::get_field(srv), S::of(req)))
    }
}

impl<Srv, Req, M: OpensIn<S>, S: ScopeOf<Req>, D: ScopedBy<S>> ExtractMut<Srv, Req>
    for &mut GatedConnection<M, S, D>
where
    Srv: Sync,
    Req: Sync,
    DomainPools: FieldAccessor<Srv>,
{
    type Kept = GatedConnection<M, S, D>;

    async fn extract(srv: &Srv, req: &Req) -> Result<Self::Kept, TdError> {
        DbPool::<S, RegularPool, D>::extract(srv, req)
            .await?
            .open_extracted::<M>()
            .await
    }

    async fn finish(
        kept: Self::Kept,
        outcome: Result<(), &TdError>,
        pass: Pass,
    ) -> Result<Finished, TdError> {
        kept.finish(outcome, pass).await
    }
}
