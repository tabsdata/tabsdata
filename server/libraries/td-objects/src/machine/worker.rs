//
// Copyright 2026 Tabsdata Inc.
//

use crate::machine::Event;
use crate::types::basic::{WorkerStatus, WorkerType};

impl WorkerStatus {
    /// A function runner's workload reported it runs.
    pub const RUNNER_START: Event<Self> = Event {
        name: "runner start",
        from: &[Self::Requested],
        to: Self::Running,
    };
    /// A function runner's workload reported Done.
    pub const RUNNER_FINISH: Event<Self> = Event {
        name: "runner finish",
        from: &[Self::Running],
        to: Self::Done,
    };
    /// A function runner's workload failed: reported, or its attempt ended.
    pub const RUNNER_FAIL: Event<Self> = Event {
        name: "runner fail",
        from: &[Self::Requested, Self::Running],
        to: Self::Failed,
    };

    /// The dispatcher sent a trigger's workload.
    pub const REQUEST: Event<Self> = Event {
        name: "request",
        from: &[Self::Scheduled],
        to: Self::Requested,
    };
    /// A cron trigger's workload reported a fire running; it parks at Done or
    /// Failed between fires.
    pub const CRON_START: Event<Self> = Event {
        name: "cron start",
        from: &[Self::Requested, Self::Done, Self::Failed],
        to: Self::Running,
    };
    /// A cron trigger's workload reported a fire Done.
    pub const CRON_FINISH: Event<Self> = Event {
        name: "cron finish",
        from: &[Self::Running, Self::Failed],
        to: Self::Done,
    };
    /// A stage trigger's workload reported it runs: first, or restarted from
    /// Failed once its retry was due.
    pub const STAGE_START: Event<Self> = Event {
        name: "stage start",
        from: &[Self::Requested, Self::Failed],
        to: Self::Running,
    };
    /// A stage trigger's workload exited Done; while it should run, that is a
    /// failure, reported next.
    pub const STAGE_FINISH: Event<Self> = Event {
        name: "stage finish",
        from: &[Self::Running],
        to: Self::Done,
    };
    /// A trigger's workload failed: reported, or found exited by recovery.
    pub const TRIGGER_FAIL: Event<Self> = Event {
        name: "trigger fail",
        from: &[Self::Requested, Self::Running, Self::Done],
        to: Self::Failed,
    };
    /// A trigger never started has no workload, so it stops at once.
    pub const HALT: Event<Self> = Event {
        name: "halt",
        from: &[Self::Scheduled],
        to: Self::Stopped,
    };
    /// A trigger stops from any state its workload may still exist in; the
    /// tick sends the stop.
    pub const STOP: Event<Self> = Event {
        name: "stop",
        from: &[
            Self::Scheduled,
            Self::Requested,
            Self::Running,
            Self::Done,
            Self::Failed,
        ],
        to: Self::StopScheduled,
    };
    /// The tick sent the stop to a supervisor, which reports when it lands.
    pub const STOP_SENT: Event<Self> = Event {
        name: "stop sent",
        from: &[Self::StopScheduled],
        to: Self::StopRequested,
    };
    /// The stop landed: a kubernetes stop is put-and-forget, so once sent; a
    /// supervisor's once reported.
    pub const STOPPED: Event<Self> = Event {
        name: "stopped",
        from: &[Self::StopScheduled, Self::StopRequested],
        to: Self::Stopped,
    };

    /// The event failing a worker of `worker_type`.
    fn fail(worker_type: &WorkerType) -> &'static Event<Self> {
        match worker_type {
            WorkerType::FunctionRunner => &Self::RUNNER_FAIL,
            WorkerType::CronTrigger | WorkerType::StageTrigger => &Self::TRIGGER_FAIL,
        }
    }

    /// The event a report of `to` by a worker of `worker_type` is.
    pub fn reported(worker_type: &WorkerType, to: &Self) -> Option<&'static Event<Self>> {
        match (worker_type, to) {
            (_, Self::Failed) => Some(Self::fail(worker_type)),
            (WorkerType::FunctionRunner, Self::Running) => Some(&Self::RUNNER_START),
            (WorkerType::FunctionRunner, Self::Done) => Some(&Self::RUNNER_FINISH),
            (WorkerType::CronTrigger, Self::Running) => Some(&Self::CRON_START),
            (WorkerType::CronTrigger, Self::Done) => Some(&Self::CRON_FINISH),
            (WorkerType::StageTrigger, Self::Running) => Some(&Self::STAGE_START),
            (WorkerType::StageTrigger, Self::Done) => Some(&Self::STAGE_FINISH),
            (WorkerType::CronTrigger | WorkerType::StageTrigger, Self::Stopped) => {
                Some(&Self::STOPPED)
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn events(worker_type: &WorkerType) -> &'static [&'static Event<WorkerStatus>] {
        match worker_type {
            WorkerType::FunctionRunner => &[
                &WorkerStatus::RUNNER_START,
                &WorkerStatus::RUNNER_FINISH,
                &WorkerStatus::RUNNER_FAIL,
            ],
            WorkerType::CronTrigger => &[
                &WorkerStatus::REQUEST,
                &WorkerStatus::CRON_START,
                &WorkerStatus::CRON_FINISH,
                &WorkerStatus::TRIGGER_FAIL,
                &WorkerStatus::HALT,
                &WorkerStatus::STOP,
                &WorkerStatus::STOP_SENT,
                &WorkerStatus::STOPPED,
            ],
            WorkerType::StageTrigger => &[
                &WorkerStatus::REQUEST,
                &WorkerStatus::STAGE_START,
                &WorkerStatus::STAGE_FINISH,
                &WorkerStatus::TRIGGER_FAIL,
                &WorkerStatus::HALT,
                &WorkerStatus::STOP,
                &WorkerStatus::STOP_SENT,
                &WorkerStatus::STOPPED,
            ],
        }
    }

    #[test]
    fn stopped_is_terminal_for_every_worker_type() {
        for worker_type in WorkerType::iter() {
            let events = events(&worker_type);
            for event in events {
                assert!(
                    !event.admits(&WorkerStatus::Stopped),
                    "{worker_type:?} event '{}' must not leave Stopped",
                    event.name
                );
                assert!(
                    !event.admits(&event.to),
                    "{worker_type:?} event '{}' must not list its own target in `from`",
                    event.name
                );
            }
        }
    }

    #[test]
    fn reported_events_belong_to_their_worker_type() {
        for worker_type in WorkerType::iter() {
            let events = events(&worker_type);
            for status in WorkerStatus::iter() {
                if let Some(event) = WorkerStatus::reported(&worker_type, &status) {
                    assert_eq!(event.to, status);
                    assert!(
                        events.iter().any(|candidate| {
                            candidate.name == event.name
                                && candidate.from == event.from
                                && candidate.to == event.to
                        }),
                        "{worker_type:?} reported({status:?}) returned unknown event '{}'",
                        event.name
                    );
                }
            }
        }
    }
}
