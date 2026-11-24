//
// Copyright 2026 Tabsdata Inc.
//

use crate::machine::Event;
#[cfg(feature = "test-utils")]
use crate::machine::pairs_of;
use crate::types::basic::PhysicalFunctionRunStatus;

impl PhysicalFunctionRunStatus {
    /// The dispatcher created the attempt's worker.
    pub const DISPATCH: Event<Self> = Event {
        name: "dispatch",
        from: &[Self::Requested],
        to: Self::Dispatched,
    };
    /// Its worker reported it runs.
    pub const START: Event<Self> = Event {
        name: "start",
        from: &[Self::Dispatched],
        to: Self::Running,
    };
    /// Its worker reported Done.
    pub const FINISH: Event<Self> = Event {
        name: "finish",
        from: &[Self::Running],
        to: Self::Done,
    };
    /// Its worker reported Failed.
    pub const FAIL: Event<Self> = Event {
        name: "fail",
        from: &[Self::Dispatched, Self::Running],
        to: Self::Failed,
    };
    /// Ended without its worker: a cancel, an abandon, recovery.
    pub const END: Event<Self> = Event {
        name: "end",
        from: &[Self::Requested, Self::Dispatched, Self::Running],
        to: Self::Failed,
    };

    /// Every cause of an attempt's status change. Done, Error and Failed have
    /// no way out. An attempt is the arbiter of its run's progress: a report
    /// moves the run only once it moved the attempt.
    pub const EVENTS: &'static [&'static Event<Self>] = &[
        &Self::DISPATCH,
        &Self::START,
        &Self::FINISH,
        &Self::FAIL,
        &Self::END,
    ];

    /// The status changes [`Self::EVENTS`] admit.
    #[cfg(feature = "test-utils")]
    pub fn transitions() -> Vec<(Self, Self)> {
        pairs_of(Self::EVENTS)
    }

    /// The event a worker's report of `to` is.
    pub fn reported(to: &Self) -> Option<&'static Event<Self>> {
        match to {
            Self::Running => Some(&Self::START),
            Self::Done => Some(&Self::FINISH),
            Self::Failed => Some(&Self::FAIL),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn in_flight_matches_end_event_and_complements_ended() {
        assert_eq!(
            PhysicalFunctionRunStatus::IN_FLIGHT,
            PhysicalFunctionRunStatus::END.from
        );
        for status in PhysicalFunctionRunStatus::iter() {
            assert_ne!(
                PhysicalFunctionRunStatus::IN_FLIGHT.contains(&status),
                status.is_ended(),
                "{status:?}"
            );
        }
    }
}
