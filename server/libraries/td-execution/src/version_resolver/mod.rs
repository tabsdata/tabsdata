//
// Copyright 2026 Tabsdata Inc.
//

//! Logical-version resolver over the LTDV timeline
//! (`logical_table_data_versions`). Plan-build pins logical ids on the
//! dependency-binding rows, so the resolver hands out LTDVs directly.
//!
//! ### Versions semantics
//!
//! | Version op            | resolution                                                                  |
//! |-----------------------|-----------------------------------------------------------------------------|
//! | `None`                | latest LTDV at `triggered_on` in the timeline                               |
//! | `Single(Head(0))`     | identical to `None`                                                         |
//! | `Single(Head(-k))`    | (k+1)-th most recent LTDV in the committed timeline                         |
//! | `Single(Initial(k))`  | (k+1)-th oldest LTDV                                                        |
//! | `Single(Fixed(id))`   | the LTDV identity row for `id` (active view)                                |
//! | `Range` / `List`      | composed from the single-version cases                                      |
//! | `New`                 | LTDVs after the last not-Canceled/Yanked run and its unpinned plan write    |
//! | `New` from `id`       | `New`, minus the LTDVs older than `id`                                      |
//!
//! ### Canceled/Yanked-produced LTDVs disappear
//!
//! The planner pins the latest LTDV whatever its producer's status; the
//! dispatcher's readiness and initial-status queries judge what that status
//! means. A Canceled/Yanked *producer* produced no data, so its LTDV
//! disappears: all reads go through `logical_table_data_versions__active`, so
//! `Head(0)` falls back to the previous live version and a `Fixed` pin to
//! such an LTDV resolves to `FixedTableDataVersionsNotFound`. The `from` of
//! a `New` is only a position in the timeline, so it is looked up whatever its
//! producer's status: a Canceled/Yanked one bounds the range all the same.

use td_database::access::{AccessMode, SeesProjectRows};

use derive_builder::Builder;
use itertools::Itertools;
use std::collections::HashMap;
use td_database::domain::{Apiserver, DomainConnection};
use td_error::DisplayVec;
use td_error::{TdError, td_error};
use td_objects::and;
use td_objects::dxo::logical::{
    ActiveLogicalTableDataVersionDB, LogicalFunctionRunDB, LogicalFunctionRunInputDB,
    LogicalTableDataVersionDB,
};
use td_objects::types::basic::{
    AtTime, ExecutionId, FunctionId, LogicalTableDataVersionId, TableId,
};
use td_objects::types::table_ref::{Version, Versions};
use td_queries::{DataVersion, Queries, Since, Without};

#[td_error]
pub enum VersionResolverError {
    #[error("Could not find the following logical table data versions: [{0}]")]
    FixedTableDataVersionsNotFound(DisplayVec<LogicalTableDataVersionId>) = 0,
    #[error("In a range, the left version must be older than the right version.")]
    InvalidRange(Versions),
}

#[derive(Clone, Copy, Default)]
pub enum PreviousRun<'a> {
    #[default]
    Lookup,
    Known(Option<&'a LogicalFunctionRunDB>),
}

#[derive(Builder)]
#[builder(build_fn(error = "TdError"))]
pub struct VersionResolver<'a> {
    function_id: &'a FunctionId,
    table_id: &'a TableId,
    versions: &'a Versions,
    triggered_on: &'a AtTime,
    #[builder(default)]
    before_execution: Option<&'a ExecutionId>,
    #[builder(default)]
    previous_run: PreviousRun<'a>,
    #[builder(default = "false")]
    error_on_desc_range: bool,
}

impl<'a> VersionResolver<'a> {
    pub fn builder() -> VersionResolverBuilder<'a> {
        VersionResolverBuilder::default()
    }

    /// What `Versions::None` resolves to, for each of `tables` at once: its
    /// newest active version at `triggered_on` (excluding `before_execution`
    /// when given), when it has one.
    pub async fn resolve_heads<S: SeesProjectRows, M: AccessMode>(
        conn: &mut DomainConnection<Apiserver, S, M>,
        tables: &[TableId],
        triggered_on: &AtTime,
        before_execution: Option<&ExecutionId>,
    ) -> Result<HashMap<TableId, ActiveLogicalTableDataVersionDB>, TdError> {
        let heads: Vec<ActiveLogicalTableDataVersionDB> = conn
            .timeline()
            .heads_at(triggered_on, tables)
            .without(before_execution)
            .fetch_all()
            .await?;
        Ok(heads
            .into_iter()
            .map(|ltdv| (ltdv.table_id, ltdv))
            .collect())
    }

    /// Resolves the requested versions to LTDV rows.
    ///
    /// Returns one entry per requested version; the entry is `None` when
    /// the requested coordinate doesn't exist (e.g. an `Initial(0)` on an
    /// empty timeline).
    pub async fn resolve<S: SeesProjectRows, M: AccessMode>(
        &self,
        conn: &mut DomainConnection<Apiserver, S, M>,
    ) -> Result<Vec<Option<ActiveLogicalTableDataVersionDB>>, TdError> {
        let resolved = match self.versions {
            Versions::None | Versions::Single(Version::Head(_) | Version::Initial(_)) => {
                vec![
                    self.timeline(conn)
                        .fetch_optional::<ActiveLogicalTableDataVersionDB>(self.versions)
                        .await?,
                ]
            }
            Versions::Single(Version::Fixed(ltdv_id)) => {
                let ltdv = self.fetch_ftdv_for_fixed(conn, ltdv_id).await?;
                vec![Some(ltdv)]
            }
            Versions::List(versions) => self.resolve_list(conn, versions).await?,
            Versions::Range(_, _) => self.resolve_range(conn).await?,
            Versions::New { from } => self.resolve_new(conn, from.as_ref()).await?,
        };

        Ok(resolved)
    }

    /// Reads the active view, so a pin to a Canceled/Yanked-produced LTDV
    /// (or a missing id) yields the not-found domain error — callers like
    /// register-time validation match on it.
    async fn fetch_ftdv_for_fixed<S: SeesProjectRows, M: AccessMode>(
        &self,
        conn: &mut DomainConnection<Apiserver, S, M>,
        ltdv_id: &LogicalTableDataVersionId,
    ) -> Result<ActiveLogicalTableDataVersionDB, TdError> {
        let ltdv = conn
            .timeline()
            .fetch_optional::<ActiveLogicalTableDataVersionDB>(ltdv_id)
            .await?
            .filter(|ltdv| ltdv.table_id == *self.table_id)
            .ok_or_else(|| {
                VersionResolverError::FixedTableDataVersionsNotFound(vec![ltdv_id.clone()].into())
            })?;
        Ok(ltdv)
    }

    async fn fetch_new_from<S: SeesProjectRows, M: AccessMode>(
        &self,
        conn: &mut DomainConnection<Apiserver, S, M>,
        ltdv_id: &LogicalTableDataVersionId,
    ) -> Result<LogicalTableDataVersionDB, TdError> {
        let ltdv = conn
            .timeline()
            .fetch_optional::<LogicalTableDataVersionDB>(ltdv_id)
            .await?
            .filter(|ltdv| ltdv.table_id == *self.table_id)
            .ok_or_else(|| {
                VersionResolverError::FixedTableDataVersionsNotFound(vec![ltdv_id.clone()].into())
            })?;
        Ok(ltdv)
    }

    /// Resolve a Fixed LTDV id to its `Head(-offset)` position in the
    /// partition's timeline at `self.triggered_on`.
    async fn fixed_to_head_offset<S: SeesProjectRows, M: AccessMode>(
        &self,
        conn: &mut DomainConnection<Apiserver, S, M>,
        ltdv_id: &LogicalTableDataVersionId,
    ) -> Result<Version, TdError> {
        let rn = self
            .timeline(conn)
            .fetch_relative_offset::<ActiveLogicalTableDataVersionDB>(&Version::Fixed(
                ltdv_id.clone(),
            ))
            .await?
            .ok_or_else(|| {
                VersionResolverError::FixedTableDataVersionsNotFound(vec![ltdv_id.clone()].into())
            })?;
        Ok(Version::Head(-((rn - 1) as isize)))
    }

    async fn resolve_list<S: SeesProjectRows, M: AccessMode>(
        &self,
        conn: &mut DomainConnection<Apiserver, S, M>,
        versions: &[Version],
    ) -> Result<Vec<Option<ActiveLogicalTableDataVersionDB>>, TdError> {
        let mut resolved = vec![None; versions.len()];
        let mut fixed = Vec::new();
        let mut head = Vec::new();
        let mut initial = Vec::new();
        for (index, version) in versions.iter().enumerate() {
            match version {
                Version::Fixed(id) => fixed.push((index, id)),
                Version::Head(back) if *back <= 0 => head.push((index, *back)),
                Version::Initial(forward) if *forward >= 0 => initial.push((index, *forward)),
                Version::Head(_) | Version::Initial(_) => {}
            }
        }

        if !fixed.is_empty() {
            let ids: Vec<LogicalTableDataVersionId> =
                fixed.iter().map(|(_, id)| (*id).clone()).collect();
            let by_id: HashMap<_, _> = conn
                .timeline()
                .chunked()
                .fetch_all::<ActiveLogicalTableDataVersionDB>(&ids, ())
                .await?
                .into_iter()
                .filter(|f| f.table_id == *self.table_id)
                .map(|f| (f.id.clone(), f))
                .collect();
            let mut not_found = Vec::new();
            for (index, id) in fixed {
                match by_id.get(id) {
                    Some(ltdv) => resolved[index] = Some(ltdv.clone()),
                    None => not_found.push(id.clone()),
                }
            }
            if !not_found.is_empty() {
                Err(VersionResolverError::FixedTableDataVersionsNotFound(
                    not_found.into(),
                ))?
            }
        }

        if let Some((&(_, oldest), &(_, newest))) =
            head.iter().minmax_by_key(|(_, b)| *b).into_option()
        {
            let mut found: Vec<ActiveLogicalTableDataVersionDB> = self
                .timeline(conn)
                .fetch_all(&Versions::Range(
                    Version::Head(oldest),
                    Version::Head(newest),
                ))
                .await?;
            found.reverse();
            for (index, back) in head {
                resolved[index] = found.get((newest - back) as usize).cloned();
            }
        }

        if let Some((&(_, oldest), &(_, newest))) =
            initial.iter().minmax_by_key(|(_, f)| *f).into_option()
        {
            let found: Vec<ActiveLogicalTableDataVersionDB> = self
                .timeline(conn)
                .fetch_all(&Versions::Range(
                    Version::Initial(oldest),
                    Version::Initial(newest),
                ))
                .await?;
            for (index, forward) in initial {
                resolved[index] = found.get((forward - oldest) as usize).cloned();
            }
        }

        Ok(resolved)
    }

    /// Fixed boundaries convert to Head offsets first; the result is padded
    /// with `None` when the timeline is shorter than the requested range.
    async fn resolve_range<S: SeesProjectRows, M: AccessMode>(
        &self,
        conn: &mut DomainConnection<Apiserver, S, M>,
    ) -> Result<Vec<Option<ActiveLogicalTableDataVersionDB>>, TdError> {
        let (from, to) = match self.versions {
            Versions::Range(f, t) => (f, t),
            _ => unreachable!(),
        };

        let relative_from = match from {
            Version::Fixed(id) => self.fixed_to_head_offset(conn, id).await?,
            _ => from.clone(),
        };
        let relative_to = match to {
            Version::Fixed(id) => self.fixed_to_head_offset(conn, id).await?,
            _ => to.clone(),
        };

        // Descending ranges are best-effort (empty list) unless the caller
        // opted into `error_on_desc_range` (register-time validation).
        let is_desc_range = match (&relative_from, &relative_to) {
            (Version::Head(f), Version::Head(t)) => f > t,
            (Version::Initial(f), Version::Initial(t)) => f > t,
            _ => false,
        };
        if is_desc_range {
            if self.error_on_desc_range {
                Err(VersionResolverError::InvalidRange(self.versions.clone()))?
            }
            return Ok(vec![]);
        }

        let substituted = Versions::Range(relative_from.clone(), relative_to.clone());
        let mut found = self
            .timeline(conn)
            .fetch_all::<ActiveLogicalTableDataVersionDB>(&substituted)
            .await?
            .into_iter()
            .map(Some)
            .collect::<Vec<_>>();

        let found_size = found.len();
        match (&relative_from, &relative_to) {
            (Version::Head(f), Version::Head(t)) => {
                let range_size = (t - f).unsigned_abs() + 1;
                if range_size > found_size {
                    found.resize(range_size, None);
                    found.rotate_right(range_size - found_size);
                }
            }
            (Version::Initial(f), Version::Initial(t)) => {
                let range_size = (t - f).unsigned_abs() + 1;
                if range_size > found_size {
                    found.resize(range_size, None);
                }
            }
            _ => {
                // Mixed Head/Initial bounds don't define a deterministic
                // range size; leave the result as-is.
            }
        }
        Ok(found)
    }

    /// `Versions::New`: all LTDVs after the newest active version at the
    /// requesting function's previous not-Canceled/Yanked run, excluding that
    /// run's own plan's write when it was not pinned as a dependency (so
    /// versions read before-written go to the next run). Cutoff is the prior
    /// LFR for `self.function_id` — LFRs partition on the function actually
    /// running, while `executions` partitions on the plan's trigger function,
    /// so only the LFR source surfaces a downstream consumer's prior runs.
    /// With `from`, the LTDVs older than `from` are left out.
    async fn resolve_new<S: SeesProjectRows, M: AccessMode>(
        &self,
        conn: &mut DomainConnection<Apiserver, S, M>,
        from: Option<&LogicalTableDataVersionId>,
    ) -> Result<Vec<Option<ActiveLogicalTableDataVersionDB>>, TdError> {
        let from = match from {
            Some(id) => Some(self.fetch_new_from(conn, id).await?),
            None => None,
        };

        let looked_up;
        let last_lfr = match self.previous_run {
            PreviousRun::Lookup => {
                looked_up = conn
                    .logical_runs()
                    .previous_for_function_at(self.function_id, self.triggered_on)
                    .await?;
                looked_up.as_ref()
            }
            PreviousRun::Known(last) => last,
        };

        let last_logical = match last_lfr {
            Some(last) => self.newest_given(conn, last).await?,
            None => None,
        };

        let since = Since {
            after: last_logical
                .as_ref()
                .map(|boundary| (&boundary.triggered_on, &boundary.id)),
            from: from.as_ref().map(|from| (&from.triggered_on, &from.id)),
        };
        Ok(self
            .timeline(conn)
            .fetch_since::<ActiveLogicalTableDataVersionDB>(since)
            .await?
            .into_iter()
            .map(Some)
            .collect())
    }

    fn timeline<'c, S: SeesProjectRows, M: AccessMode>(
        &self,
        conn: &'c mut DomainConnection<Apiserver, S, M>,
    ) -> DataVersion<
        'a,
        &'c mut DomainConnection<Apiserver, S, M>,
        AtTime,
        TableId,
        Without<'a, ExecutionId>,
    > {
        conn.timeline()
            .at(self.triggered_on, self.table_id)
            .without(self.before_execution)
    }

    async fn newest_given<S: SeesProjectRows, M: AccessMode>(
        &self,
        conn: &mut DomainConnection<Apiserver, S, M>,
        last: &LogicalFunctionRunDB,
    ) -> Result<Option<ActiveLogicalTableDataVersionDB>, TdError> {
        let mut recent: Vec<ActiveLogicalTableDataVersionDB> = conn
            .timeline()
            .at(&last.triggered_on, self.table_id)
            .fetch_all(&Versions::Range(Version::Head(-1), Version::Head(0)))
            .await?;
        let Some(newest) = recent.pop() else {
            return Ok(None);
        };
        if newest.execution_id != last.execution_id {
            return Ok(Some(newest));
        }
        let pinned = conn
            .fetch_all::<LogicalFunctionRunInputDB>(and!(&last.id, &newest.id))
            .await?;
        if pinned
            .iter()
            .any(|input| input.requirement_dependency_pos.is_some())
        {
            return Ok(Some(newest));
        }
        Ok(recent.pop())
    }
}

#[cfg(test)]
mod tests;
