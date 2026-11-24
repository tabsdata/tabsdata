//
// Copyright 2026 Tabsdata Inc.
//

use crate::machine::Event;
#[cfg(feature = "test-utils")]
use crate::machine::pairs_of;
use crate::types::basic::LogicalFunctionRunStatus;

impl LogicalFunctionRunStatus {
    /// The dispatcher sends the run's attempt.
    pub const REQUEST: Event<Self> = Event {
        name: "request",
        from: &[Self::Scheduled, Self::ReScheduled],
        to: Self::Requested,
    };
    /// The current attempt reported it runs.
    pub const START: Event<Self> = Event {
        name: "start",
        from: &[Self::Requested],
        to: Self::Running,
    };
    /// The current attempt reported Done: from Running, or from Failed when
    /// the attempt is a replay healing the run. That the attempt is current
    /// is decided on the attempt's row, before this event.
    pub const FINISH: Event<Self> = Event {
        name: "finish",
        from: &[Self::Running, Self::Failed],
        to: Self::Done,
    };
    /// The current attempt failed: reported, or ended by recovery.
    pub const FAIL: Event<Self> = Event {
        name: "fail",
        from: &[Self::Requested, Self::Running],
        to: Self::Failed,
    };
    /// A run reads the output of a failed or held run.
    pub const HOLD: Event<Self> = Event {
        name: "hold",
        from: &[
            Self::Scheduled,
            Self::Requested,
            Self::ReScheduled,
            Self::Running,
            Self::Done,
            Self::Error,
            Self::Failed,
        ],
        to: Self::OnHold,
    };
    /// A user's recover: failed and held runs, and runs whose attempt never
    /// started.
    pub const RECOVER: Event<Self> = Event {
        name: "recover",
        from: &[Self::Failed, Self::OnHold, Self::Requested],
        to: Self::ReScheduled,
    };
    /// Automatic recovery re-dispatches an in-flight run whose workload
    /// vanished or never provisioned.
    pub const AUTO_RECOVER: Event<Self> = Event {
        name: "auto recover",
        from: &[Self::Requested, Self::Running],
        to: Self::ReScheduled,
    };
    /// A held run whose blockers are gone.
    pub const RELEASE: Event<Self> = Event {
        name: "release",
        from: &[Self::OnHold],
        to: Self::ReScheduled,
    };
    /// A recover reaching a run downstream of the ones it names.
    pub const RESCHEDULE: Event<Self> = Event {
        name: "reschedule",
        from: &[
            Self::Scheduled,
            Self::Requested,
            Self::Running,
            Self::Done,
            Self::Error,
            Self::Failed,
            Self::OnHold,
        ],
        to: Self::ReScheduled,
    };
    /// The run's transaction commits.
    pub const COMMIT: Event<Self> = Event {
        name: "commit",
        from: &[Self::Done],
        to: Self::Committed,
    };
    /// A cancel reaching the run.
    pub const CANCEL: Event<Self> = Event {
        name: "cancel",
        from: &[
            Self::Scheduled,
            Self::Requested,
            Self::ReScheduled,
            Self::Running,
            Self::Done,
            Self::Error,
            Self::Failed,
            Self::OnHold,
        ],
        to: Self::Canceled,
    };
    /// Reserved for unpublishing a committed run; nothing writes it yet.
    pub const YANK: Event<Self> = Event {
        name: "yank",
        from: &[Self::Committed],
        to: Self::Yanked,
    };

    /// Every cause of a run's status change. Canceled and Yanked have no way
    /// out, and Committed only to Yanked.
    pub const EVENTS: &'static [&'static Event<Self>] = &[
        &Self::REQUEST,
        &Self::START,
        &Self::FINISH,
        &Self::FAIL,
        &Self::HOLD,
        &Self::RECOVER,
        &Self::AUTO_RECOVER,
        &Self::RELEASE,
        &Self::RESCHEDULE,
        &Self::COMMIT,
        &Self::CANCEL,
        &Self::YANK,
    ];

    /// The status changes [`Self::EVENTS`] admit.
    #[cfg(feature = "test-utils")]
    pub fn transitions() -> Vec<(Self, Self)> {
        pairs_of(Self::EVENTS)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminal_statuses_match_cancel_exclusion_and_leave_no_active_event() {
        for status in LogicalFunctionRunStatus::iter() {
            assert_eq!(
                status.is_terminal(),
                !LogicalFunctionRunStatus::CANCEL.admits(&status),
                "{status:?}"
            );
            if status.is_terminal() {
                for event in LogicalFunctionRunStatus::EVENTS {
                    if **event != LogicalFunctionRunStatus::YANK {
                        assert!(
                            !event.admits(&status),
                            "event {} admits terminal status {status:?}",
                            event.name
                        );
                    }
                }
            }
        }
    }
}
