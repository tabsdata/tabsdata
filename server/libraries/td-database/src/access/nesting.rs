//
// Copyright 2026 Tabsdata Inc.
//

//! A unit opened by a task that already holds one in the same component
//! waits for that component's pool, or for its project's lock, while
//! holding the first. Under load the pool or the lock then waits on itself,
//! and Postgres's deadlock detector sees none of it: the units stall until
//! they time out. A unit in another component draws from another pool. A
//! build with the `debug-lock` feature, which every test build has, refuses
//! such a unit; without it nothing is kept or checked.

#[cfg(any(test, feature = "debug-lock"))]
mod checked {
    use std::collections::HashSet;
    use std::sync::{LazyLock, Mutex};
    use tokio::task::Id;

    type Holder = (Id, &'static str);

    static OPEN: LazyLock<Mutex<HashSet<Holder>>> = LazyLock::new(Default::default);

    /// Marks its task as holding a unit of `component` while it lives.
    #[derive(Debug)]
    pub(crate) struct UnitMark(Option<Holder>);

    impl UnitMark {
        /// `None` when the current task already holds a unit of `component`.
        pub(crate) fn take(component: &'static str) -> Option<Self> {
            let Some(task) = tokio::task::try_id() else {
                return Some(Self(None));
            };
            let holder = (task, component);
            let taken = OPEN.lock().expect("unit marks").insert(holder);
            taken.then(|| Self(Some(holder)))
        }
    }

    impl Drop for UnitMark {
        fn drop(&mut self) {
            if let Some(holder) = self.0 {
                OPEN.lock().expect("unit marks").remove(&holder);
            }
        }
    }
}

#[cfg(not(any(test, feature = "debug-lock")))]
mod checked {
    #[derive(Debug)]
    pub(crate) struct UnitMark;

    impl UnitMark {
        pub(crate) fn take(_component: &'static str) -> Option<Self> {
            Some(Self)
        }
    }
}

pub(crate) use checked::UnitMark;
