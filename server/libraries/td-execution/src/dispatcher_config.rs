//
// Copyright 2026 Tabsdata Inc.
//

use crate::knob::{count_knob, seconds_knob};

#[derive(Debug, Clone, Copy, Default)]
pub struct DispatcherConfig {
    pub check_frequency: CheckFrequency,
    pub max_functions_per_tick: MaxFunctionsPerTick,
    pub tick_timeout: DispatcherTickTimeout,
}

seconds_knob!(
    /// Failover polling interval of the background loops (the timer cannot be
    /// disabled).
    CheckFrequency,
    60
);

seconds_knob!(
    /// Budget for one project's pass (and one connection-probe
    /// dispatch): a timeout cancels the pass, rolls it back and raises the
    /// project's budget by this much, up to ten times this.
    DispatcherTickTimeout,
    10
);

count_knob!(
    /// Function runs dispatched per project pass, oldest first. A pass that
    /// hits the cap runs again.
    MaxFunctionsPerTick,
    50
);

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn test_check_frequency_from_secs() {
        assert_eq!(CheckFrequency::from_secs(30).0, Duration::from_secs(30));
        assert_eq!(CheckFrequency::from_secs(0).0, CheckFrequency::DEFAULT);
        assert_eq!(CheckFrequency::from_secs(-1).0, CheckFrequency::DEFAULT);
    }

    #[test]
    fn test_dispatcher_tick_timeout_from_secs() {
        assert_eq!(
            DispatcherTickTimeout::from_secs(30).0,
            Duration::from_secs(30)
        );
        assert_eq!(
            DispatcherTickTimeout::from_secs(0).0,
            DispatcherTickTimeout::DEFAULT
        );
        assert_eq!(
            DispatcherTickTimeout::from_secs(-1).0,
            DispatcherTickTimeout::DEFAULT
        );
    }

    #[test]
    fn test_max_functions_per_tick_from_count() {
        assert_eq!(MaxFunctionsPerTick::from_count(10).0, 10);
        assert_eq!(
            MaxFunctionsPerTick::from_count(0).0,
            MaxFunctionsPerTick::DEFAULT
        );
        assert_eq!(
            MaxFunctionsPerTick::from_count(-1).0,
            MaxFunctionsPerTick::DEFAULT
        );
    }
}
