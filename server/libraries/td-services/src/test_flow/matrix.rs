//
// Copyright 2026 Tabsdata Inc.
//

use crate::Services;
use crate::test_flow::{Flow, Outcome, committed};
use std::collections::{BTreeMap, BTreeSet};
use td_database::pool::TdPool;
use td_error::TdError;
use td_objects::parse::parse_versions;
use td_objects::types::table_ref::{Version, Versions};

const SPECS: &[&str] = &[
    "HEAD",
    "HEAD^",
    "INITIAL..HEAD",
    "HEAD^,INITIAL",
    "NEW",
    "NEW+INITIAL",
    "NEW:1",
    "NEW:1+INITIAL",
];

#[derive(Debug, Clone, Copy)]
pub enum Placement {
    Outside,
    AfterRoot,
    Beside,
    Own,
    OwnRoot,
    AfterWriter,
    BeforeWriter,
    BeforeAndAfter,
    EachOtherFirst,
    EachOtherSecond,
}

struct Reader {
    name: &'static str,
    started: usize,
    after_write: bool,
}

struct Shape {
    watched: &'static str,
    writer: Option<(&'static str, usize)>,
    readers: Vec<Reader>,
}

async fn build(
    flow: &mut Flow,
    db: &TdPool,
    placement: Placement,
    spec: &str,
) -> Result<Shape, TdError> {
    let reader = |name, started, after_write| Reader {
        name,
        started,
        after_write,
    };
    Ok(match placement {
        Placement::Outside => {
            flow.source(db, "writer").await?;
            flow.child(db, "reader", &["parent_t0"], &reads("writer_t0", spec))
                .await?;
            Shape {
                watched: "writer_t0",
                writer: None,
                readers: vec![reader("reader", 2, true)],
            }
        }
        Placement::AfterRoot => {
            flow.child(db, "reader", &["parent_t0"], &reads("parent_t0", spec))
                .await?;
            Shape {
                watched: "parent_t0",
                writer: None,
                readers: vec![reader("reader", 2, true)],
            }
        }
        Placement::Beside => {
            flow.child(db, "writer", &["parent_t0"], &[]).await?;
            flow.child(db, "reader", &["parent_t0"], &reads("writer_t0", spec))
                .await?;
            Shape {
                watched: "writer_t0",
                writer: Some(("writer", 2)),
                readers: vec![reader("reader", 2, false)],
            }
        }
        Placement::Own => {
            flow.child(db, "reader", &["parent_t0"], &reads("reader_t0", spec))
                .await?;
            Shape {
                watched: "reader_t0",
                writer: None,
                readers: vec![reader("reader", 2, false)],
            }
        }
        Placement::OwnRoot => {
            flow.reads("parent", &reads("parent_t0", spec)).await?;
            Shape {
                watched: "parent_t0",
                writer: None,
                readers: vec![reader("parent", 1, false)],
            }
        }
        Placement::AfterWriter => {
            flow.child(db, "writer", &["parent_t0"], &[]).await?;
            flow.child(db, "reader", &["writer_t0"], &reads("writer_t0", spec))
                .await?;
            Shape {
                watched: "writer_t0",
                writer: Some(("writer", 2)),
                readers: vec![reader("reader", 3, true)],
            }
        }
        Placement::BeforeWriter => {
            flow.function(db, "reader", &["parent_t0"]).await?;
            flow.function(db, "writer", &["reader_t0"]).await?;
            flow.reads("reader", &reads("writer_t0", spec)).await?;
            Shape {
                watched: "writer_t0",
                writer: Some(("writer", 3)),
                readers: vec![reader("reader", 2, false)],
            }
        }
        Placement::BeforeAndAfter => {
            flow.function(db, "early", &["parent_t0"]).await?;
            flow.function(db, "writer", &["early_t0"]).await?;
            flow.function(db, "late", &["writer_t0"]).await?;
            flow.reads("early", &reads("writer_t0", spec)).await?;
            flow.reads("late", &reads("writer_t0", spec)).await?;
            Shape {
                watched: "writer_t0",
                writer: Some(("writer", 3)),
                readers: vec![reader("early", 2, false), reader("late", 4, true)],
            }
        }
        Placement::EachOtherFirst | Placement::EachOtherSecond => {
            flow.function(db, "first", &["parent_t0"]).await?;
            flow.function(db, "second", &["first_t0"]).await?;
            flow.reads("first", &reads("second_t0", spec)).await?;
            flow.reads("second", &reads("first_t0", spec)).await?;
            match placement {
                Placement::EachOtherFirst => Shape {
                    watched: "second_t0",
                    writer: Some(("second", 3)),
                    readers: vec![reader("first", 2, false)],
                },
                _ => Shape {
                    watched: "first_t0",
                    writer: Some(("first", 2)),
                    readers: vec![reader("second", 3, true)],
                },
            }
        }
    })
}

fn reads(table: &str, spec: &str) -> Vec<String> {
    spec.split('+').map(|s| format!("{table}@{s}")).collect()
}

fn position(version: &Version, len: usize) -> isize {
    match version {
        Version::Head(back) => len as isize - 1 + back,
        Version::Initial(forward) => *forward,
        Version::Fixed(_) => unreachable!("no fixed selector in the matrix"),
    }
}

fn picked(versions: &Versions, visible: &[usize], delivered: &mut BTreeSet<usize>) -> Vec<usize> {
    let len = visible.len();
    let at = |version: &Version| {
        usize::try_from(position(version, len))
            .ok()
            .and_then(|pos| visible.get(pos).copied())
    };
    let mut picked: Vec<usize> = match versions {
        Versions::None => at(&Version::Head(0)).into_iter().collect(),
        Versions::Single(version) => at(version).into_iter().collect(),
        Versions::List(list) => list.iter().filter_map(at).collect(),
        Versions::Range(from, to) => {
            let from = position(from, len).max(0);
            let to = position(to, len).min(len as isize - 1);
            (from..=to).map(|pos| visible[pos as usize]).collect()
        }
        Versions::New { from: Some(_), .. } => unreachable!("no fixed selector in the matrix"),
        Versions::New { from: None, batch } => {
            let unread = visible.iter().copied().filter(|v| !delivered.contains(v));
            let read: Vec<usize> = match batch {
                Some(batch) => unread.take(batch.get() as usize).collect(),
                None => unread.collect(),
            };
            delivered.extend(read.iter().copied());
            read
        }
    };
    picked.sort();
    picked
}

fn expected(
    shape: &Shape,
    reads: &[Versions],
    delivered: &mut BTreeMap<&'static str, BTreeSet<usize>>,
    round: usize,
) -> BTreeMap<String, Outcome> {
    let mut outcomes = BTreeMap::from([("parent".to_string(), committed(1, &[]))]);
    if let Some((writer, started)) = shape.writer {
        outcomes.insert(writer.to_string(), committed(started, &[]));
    }
    for reader in &shape.readers {
        let last = if reader.after_write { round } else { round - 1 };
        let visible: Vec<usize> = (1..=last).collect();
        let delivered = delivered.entry(reader.name).or_default();
        let mut given: Vec<usize> = reads
            .iter()
            .flat_map(|versions| picked(versions, &visible, delivered))
            .collect();
        given.sort();
        outcomes.insert(reader.name.to_string(), committed(reader.started, &given));
    }
    outcomes
}

fn without_start(rounds: &mut [BTreeMap<String, Outcome>]) {
    rounds
        .iter_mut()
        .flat_map(|round| round.values_mut())
        .for_each(|outcome| outcome.started = None);
}

async fn mismatches(
    db: &TdPool,
    services: impl Fn(&TdPool) -> Services,
    placement: Placement,
    overlapping: bool,
) -> Result<Vec<String>, TdError> {
    let mut mismatches = Vec::new();
    for (i, spec) in SPECS.iter().enumerate() {
        let project = format!("m{}{i}", if overlapping { "o" } else { "s" });
        let mut flow = Flow::new(db, services(db), &project).await?;
        let shape = match build(&mut flow, db, placement, spec).await {
            Ok(shape) => shape,
            Err(e) => {
                mismatches.push(format!("{placement:?} {spec}: not registered: {e}"));
                continue;
            }
        };
        let mut got = flow.run(db, shape.watched, 1..=3, overlapping).await?;
        let reads: Vec<Versions> = spec
            .split('+')
            .map(parse_versions)
            .collect::<Result<_, _>>()?;
        let mut delivered = BTreeMap::new();
        let mut want: Vec<_> = (1..=3)
            .map(|round| expected(&shape, &reads, &mut delivered, round))
            .collect();
        if overlapping {
            without_start(&mut got);
            without_start(&mut want);
        }
        if got != want {
            mismatches.push(format!(
                "{placement:?} {spec} (overlapping: {overlapping}):\n  want {want:?}\n  got  {got:?}"
            ));
        }
    }
    Ok(mismatches)
}

pub async fn assert_matrix(
    db: &TdPool,
    services: impl Fn(&TdPool) -> Services,
    placement: Placement,
) -> Result<(), TdError> {
    let mut found = mismatches(db, &services, placement, false).await?;
    found.extend(mismatches(db, &services, placement, true).await?);
    assert!(found.is_empty(), "{}", found.join("\n"));
    Ok(())
}
