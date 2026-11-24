//
// Copyright 2026 Tabsdata Inc.
//

//! Which catalogs are due a schema re-read. A request is pending until a
//! read claimed after it is stored. A claim counts a failure and marks its
//! read in flight until its outcome is stored. A catalog with a pending
//! request is due at it, past any failure backoff, unless its read is in
//! flight: then once that read can no longer be, so a claimed read that never
//! reports is handed out again. Otherwise a catalog with failures is due once
//! past its backoff, and one without when never read or once its last read is
//! older than the refresh interval. An unsupported connection is due only with
//! a pending request, or past the backoff of a read claimed that never
//! reported.

use crate::connection_catalog::{MAX_BACKOFF, MAX_READ_IN_FLIGHT};
use chrono::DateTime;
use std::time::Duration;
use td_objects::dxo::connection_catalog::{CatalogDueRow, ConnectionCatalogDBWithNames};
use td_objects::types::basic::{
    AtTime, MetadataAttemptedOn, MetadataFailures, MetadataInFlight, MetadataOn, MetadataStatus,
    RefreshRequestedOn,
};
use td_objects::types::catalog::CatalogConfig;

/// What the due rule reads of a catalog, in epoch milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DueState {
    pub explored: Option<i64>,
    pub attempted: Option<i64>,
    pub failures: u32,
    pub in_flight: bool,
    pub requested: Option<i64>,
    pub unsupported: bool,
}

impl DueState {
    fn of(
        explored: Option<&MetadataOn>,
        attempted: Option<&MetadataAttemptedOn>,
        failures: &MetadataFailures,
        in_flight: &MetadataInFlight,
        requested: Option<&RefreshRequestedOn>,
        status: &MetadataStatus,
    ) -> Self {
        Self {
            explored: explored.map(|on| on.timestamp_millis()),
            attempted: attempted.map(|on| on.timestamp_millis()),
            failures: (**failures).max(0) as u32,
            in_flight: **in_flight,
            requested: requested.map(|on| on.timestamp_millis()),
            unsupported: *status == MetadataStatus::Unsupported,
        }
    }
}

impl From<&CatalogDueRow> for DueState {
    fn from(row: &CatalogDueRow) -> Self {
        Self::of(
            row.metadata_on.as_ref(),
            row.metadata_attempted_on.as_ref(),
            &row.metadata_failures,
            &row.metadata_in_flight,
            row.refresh_requested_on.as_ref(),
            &row.metadata_status,
        )
    }
}

impl From<&ConnectionCatalogDBWithNames> for DueState {
    fn from(names: &ConnectionCatalogDBWithNames) -> Self {
        Self::of(
            names.metadata_on.as_ref(),
            names.metadata_attempted_on.as_ref(),
            &names.metadata_failures,
            &names.metadata_in_flight,
            names.refresh_requested_on.as_ref(),
            &names.metadata_status,
        )
    }
}

/// A catalog with `n` failures in a row last attempted at or before
/// `retried_before[n - 1]`, the last bound for every `n` past it, is past its
/// backoff, and one attempted at or before `landed_before` is no longer in
/// flight; with an interval, one last read at or before `read_before` is due.
pub(crate) struct DueBounds {
    pub retried_before: Vec<AtTime>,
    pub landed_before: AtTime,
    pub read_before: Option<AtTime>,
}

/// The due rule for one refresh interval (`None`: periodic re-reads off).
#[derive(Debug, Clone, Copy)]
pub(crate) struct DueRule {
    interval: Option<Duration>,
    cap: Duration,
}

impl DueRule {
    pub(crate) fn new(interval: Option<Duration>) -> Self {
        Self {
            interval,
            cap: MAX_BACKOFF,
        }
    }

    /// The failure backoff doubles from the interval, or from the default one
    /// with periodic re-reads off.
    fn base(&self) -> Duration {
        self.interval
            .unwrap_or(CatalogConfig::DEFAULT_REFRESH_INTERVAL)
    }

    /// When the explorer may be handed `state`'s catalog: `None` when never
    /// under this rule. Without failures, the earlier of a pending request's
    /// instant and the periodic re-read; a catalog never read is due from
    /// the start of time.
    fn due_from(&self, state: &DueState) -> Option<i64> {
        if let (true, Some(attempted)) = (state.failures > 0, state.attempted) {
            let backed_off = attempted.saturating_add(millis(self.backoff(state.failures)));
            let asked = state.requested.map(|requested| {
                if state.in_flight {
                    requested.max(attempted.saturating_add(millis(MAX_READ_IN_FLIGHT)))
                } else {
                    requested
                }
            });
            return Some(asked.map_or(backed_off, |asked| asked.min(backed_off)));
        }
        let periodic = match (state.unsupported, state.explored, self.interval) {
            (true, _, _) | (false, Some(_), None) => None,
            (false, None, _) => Some(i64::MIN),
            (false, Some(explored), Some(interval)) => {
                Some(explored.saturating_add(millis(interval)))
            }
        };
        state.requested.into_iter().chain(periodic).min()
    }

    pub(crate) fn is_due(&self, state: &DueState, now: i64) -> bool {
        self.due_from(state).is_some_and(|from| from <= now)
    }

    /// The bounds the due query selects by at `now`.
    pub(crate) fn query_bounds(&self, now: &AtTime) -> DueBounds {
        let now = now.timestamp_millis();
        let longest = self.backoff(u32::MAX);
        let mut retried_before = vec![];
        for failures in 1.. {
            let backoff = self.backoff(failures);
            retried_before.push(at_millis(now.saturating_sub(millis(backoff))));
            if backoff == longest {
                break;
            }
        }
        DueBounds {
            retried_before,
            landed_before: at_millis(now.saturating_sub(millis(MAX_READ_IN_FLIGHT))),
            read_before: self
                .interval
                .map(|interval| at_millis(now.saturating_sub(millis(interval)))),
        }
    }

    fn backoff(&self, failures: u32) -> Duration {
        let base = millis(self.base());
        let cap = millis(self.cap).max(base);
        Duration::from_millis(
            base.saturating_mul(1_i64 << failures.min(32))
                .min(cap)
                .max(0) as u64,
        )
    }
}

fn millis(duration: Duration) -> i64 {
    duration.as_millis().min(i64::MAX as u128) as i64
}

fn at_millis(millis: i64) -> AtTime {
    AtTime::from(DateTime::from_timestamp_millis(millis).unwrap_or(DateTime::UNIX_EPOCH))
}

#[cfg(test)]
mod tests {
    use super::*;

    const H: i64 = 3_600_000;

    fn hourly() -> DueRule {
        DueRule::new(Some(Duration::from_secs(3600)))
    }

    fn state() -> DueState {
        DueState {
            explored: None,
            attempted: None,
            failures: 0,
            in_flight: false,
            requested: None,
            unsupported: false,
        }
    }

    fn read_at(at: i64) -> DueState {
        DueState {
            explored: Some(at),
            attempted: Some(at),
            ..state()
        }
    }

    #[test]
    fn a_catalog_never_read_is_due_at_once_unless_unsupported() {
        assert!(hourly().is_due(&state(), 0));
        assert!(DueRule::new(None).is_due(&state(), 0));
        let unsupported = DueState {
            unsupported: true,
            ..read_at(1)
        };
        assert!(!hourly().is_due(&unsupported, 100 * H));
        let never_read = DueState {
            unsupported: true,
            attempted: Some(0),
            ..state()
        };
        assert!(!hourly().is_due(&never_read, 100 * H));
    }

    #[test]
    fn an_unsupported_catalog_is_due_only_when_asked_for() {
        let window = millis(MAX_READ_IN_FLIGHT);
        let unsupported = |requested| DueState {
            unsupported: true,
            requested,
            explored: None,
            ..read_at(0)
        };
        assert!(hourly().is_due(&unsupported(Some(10)), 10));
        assert!(DueRule::new(None).is_due(&unsupported(Some(10)), 10));
        assert!(!hourly().is_due(&unsupported(Some(10)), 9));

        let claimed = |requested| DueState {
            failures: 1,
            in_flight: true,
            attempted: Some(H),
            ..unsupported(requested)
        };
        assert!(
            !hourly().is_due(&claimed(Some(H + 1)), H + window - 1),
            "asked for while its read is in flight"
        );
        assert!(hourly().is_due(&claimed(Some(H + 1)), H + window));
        assert!(
            !hourly().is_due(&claimed(Some(0)), H + window - 1),
            "asked for before its read was claimed, and the read is in flight"
        );
        assert!(
            hourly().is_due(&claimed(Some(0)), H + window),
            "a claimed read that never reported leaves its request pending"
        );
        assert!(
            !hourly().is_due(&claimed(None), 3 * H - 1),
            "unasked, a claimed read that never reported backs off"
        );
        assert!(hourly().is_due(&claimed(None), 3 * H));
    }

    #[test]
    fn a_read_catalog_is_due_past_the_interval_and_never_with_it_off() {
        assert!(!hourly().is_due(&read_at(0), H - 1));
        assert!(hourly().is_due(&read_at(0), H));
        assert!(!DueRule::new(None).is_due(&read_at(0), 1000 * H));
    }

    #[test]
    fn a_pending_request_is_due_at_once() {
        let asked = DueState {
            requested: Some(10),
            ..read_at(0)
        };
        assert!(!hourly().is_due(&asked, 9), "not before it was asked");
        assert!(hourly().is_due(&asked, 10));
        assert!(DueRule::new(None).is_due(&asked, 10));
        assert!(
            !DueRule::new(None).is_due(&read_at(10), H),
            "a stored read clears the request it served"
        );
        let before_the_read = DueState {
            requested: Some(0),
            ..read_at(10)
        };
        assert!(
            DueRule::new(None).is_due(&before_the_read, 10),
            "a request is pending until a read claimed after it is stored"
        );
    }

    #[test]
    fn failures_back_off_twice_as_long_each_time_up_to_the_cap() {
        let failed = |failures, attempted| DueState {
            failures,
            attempted: Some(attempted),
            ..read_at(0)
        };
        assert!(!hourly().is_due(&failed(1, H), 3 * H - 1), "one: 2h");
        assert!(hourly().is_due(&failed(1, H), 3 * H));
        assert!(!hourly().is_due(&failed(2, H), 5 * H - 1), "two: 4h");
        assert!(hourly().is_due(&failed(2, H), 5 * H));
        assert!(!hourly().is_due(&failed(40, 0), 168 * H - 1));
        assert!(hourly().is_due(&failed(40, 0), 168 * H), "at most a week");
        assert!(
            !DueRule::new(None).is_due(&failed(1, 0), 2 * H - 1),
            "off, the backoff doubles from an hour"
        );
        assert!(DueRule::new(None).is_due(&failed(1, 0), 2 * H));
        let never_read = DueState {
            failures: 1,
            attempted: Some(0),
            ..state()
        };
        assert!(!hourly().is_due(&never_read, 2 * H - 1));
    }

    #[test]
    fn the_bounds_admit_every_due_catalog() {
        let rule = hourly();
        let now = 10 * H;
        let bounds = rule.query_bounds(&at_millis(now));
        let retried: Vec<_> = bounds
            .retried_before
            .iter()
            .map(|at| now - at.timestamp_millis())
            .collect();
        assert_eq!(
            retried,
            [
                2 * H,
                4 * H,
                8 * H,
                16 * H,
                32 * H,
                64 * H,
                128 * H,
                168 * H
            ]
        );
        assert_eq!(
            bounds.landed_before.timestamp_millis(),
            now - millis(MAX_READ_IN_FLIGHT)
        );
        assert_eq!(bounds.read_before.unwrap().timestamp_millis(), now - H);
        assert!(
            DueRule::new(None)
                .query_bounds(&at_millis(now))
                .read_before
                .is_none()
        );
    }

    #[test]
    fn a_request_after_a_stored_failure_is_due_at_once_and_in_flight_waits() {
        let window = millis(MAX_READ_IN_FLIGHT);
        let settled = |requested| DueState {
            failures: 3,
            in_flight: false,
            attempted: Some(H),
            requested: Some(requested),
            ..read_at(0)
        };
        assert!(!hourly().is_due(&settled(H + 1), H));
        assert!(hourly().is_due(&settled(H + 1), H + 1));

        let asked = |requested| DueState {
            in_flight: true,
            ..settled(requested)
        };
        assert!(!hourly().is_due(&asked(H + 1), H + window - 1));
        assert!(hourly().is_due(&asked(H + 1), H + window));
        assert!(
            !hourly().is_due(&asked(H + window + 10), H + window + 9),
            "not before it was asked"
        );
        assert!(
            !hourly().is_due(&asked(H - 1), H + window - 1),
            "a request older than the claim waits for its read in flight"
        );
        assert!(
            hourly().is_due(&asked(H - 1), H + window),
            "but not for the backoff: the read never stored its outcome"
        );
        let unasked = DueState {
            requested: None,
            ..settled(0)
        };
        assert!(!hourly().is_due(&unasked, H + window));
        assert!(!hourly().is_due(&unasked, 9 * H - 1));
        assert!(hourly().is_due(&unasked, 9 * H), "three failures: 8h");
    }

    #[test]
    fn a_lost_claim_of_a_pending_request_is_retried_past_any_backoff() {
        let window = millis(MAX_READ_IN_FLIGHT);
        for failures in [1, 2, 40] {
            let lost = DueState {
                failures,
                in_flight: true,
                attempted: Some(H),
                requested: Some(0),
                ..read_at(0)
            };
            assert!(!hourly().is_due(&lost, H + window - 1), "{failures}");
            assert!(hourly().is_due(&lost, H + window), "{failures}");
        }
    }
}
