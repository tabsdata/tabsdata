//
// Copyright 2026 Tabsdata Inc.
//

use crate::machine::Event;
use std::collections::VecDeque;

/// The shortest chain of declared transitions from `from` to `to`, `from`
/// excluded: the statuses a test walks a row through to reach `to` past the
/// database's transition guards.
pub fn path<T: Copy + Eq + std::fmt::Debug>(transitions: &[(T, T)], from: T, to: T) -> Vec<T> {
    let mut queue = VecDeque::from([vec![from]]);
    let mut seen = vec![from];
    while let Some(chain) = queue.pop_front() {
        let last = *chain.last().unwrap();
        if last == to {
            return chain.into_iter().skip(1).collect();
        }
        for (_, next) in transitions.iter().filter(|(f, _)| *f == last) {
            if !seen.contains(next) {
                seen.push(*next);
                let mut longer = chain.clone();
                longer.push(*next);
                queue.push_back(longer);
            }
        }
    }
    panic!("no declared transitions lead from {from:?} to {to:?}")
}

/// An event with the status it moves a row from.
pub type Step<S> = (&'static Event<S>, S);

/// The shortest chain of events from `from` to `to`, each with the status it
/// moves the row from: what a test applies to walk a row to `to` through its
/// machine's doors.
pub fn walk<S: Copy + Eq + std::fmt::Debug>(
    events: &[&'static Event<S>],
    from: S,
    to: S,
) -> Vec<Step<S>> {
    let mut queue: VecDeque<(S, Vec<Step<S>>)> = VecDeque::from([(from, vec![])]);
    let mut seen = vec![from];
    while let Some((at, chain)) = queue.pop_front() {
        if at == to {
            return chain;
        }
        for event in events.iter().filter(|e| e.admits(&at)) {
            if !seen.contains(&event.to) {
                seen.push(event.to);
                let mut longer = chain.clone();
                longer.push((event, at));
                queue.push_back((event.to, longer));
            }
        }
    }
    panic!("no events lead from {from:?} to {to:?}")
}
