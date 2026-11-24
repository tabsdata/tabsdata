//
// Copyright 2026 Tabsdata Inc.
//

use crate::Services;
use crate::test_flow::{Flow, Outcome};
use std::collections::BTreeMap;
use td_database::pool::TdPool;
use td_error::TdError;

fn given(rounds: &[BTreeMap<String, Outcome>], function: &str) -> Vec<Vec<usize>> {
    rounds
        .iter()
        .map(|round| {
            round
                .get(function)
                .unwrap_or_else(|| panic!("{function} did not run: {round:?}"))
                .given
                .clone()
        })
        .collect()
}

/// A reader registered after three rounds with `<round 2>..NEW` first gets
/// the versions from round 2 on, then only the new ones.
pub async fn assert_first_run_from(
    db: &TdPool,
    services: impl Fn(&TdPool) -> Services,
) -> Result<(), TdError> {
    for overlapping in [false, true] {
        let project = format!("nf{}", if overlapping { "o" } else { "s" });
        let mut flow = Flow::new(db, services(db), &project).await?;
        flow.source(db, "writer").await?;
        flow.run(db, "writer_t0", 1..=3, false).await?;
        let from = flow.version(db, "writer_t0", 2).await?;
        flow.child(
            db,
            "reader",
            &["parent_t0"],
            &[format!("writer_t0@{from}..NEW")],
        )
        .await?;
        let got = flow.run(db, "writer_t0", 4..=5, overlapping).await?;
        assert_eq!(
            given(&got, "reader"),
            vec![vec![2, 3, 4], vec![5]],
            "overlapping: {overlapping}"
        );
    }
    Ok(())
}

/// A `NEW` reader switched to `<round 4>..NEW` after missing rounds 3 and 4
/// skips round 3.
pub async fn assert_switch_to_from(
    db: &TdPool,
    services: impl Fn(&TdPool) -> Services,
) -> Result<(), TdError> {
    let mut flow = Flow::new(db, services(db), "nfu").await?;
    flow.source(db, "writer").await?;
    flow.function(db, "reader", &[]).await?;
    flow.reads("reader", &["writer_t0@NEW".to_string()]).await?;
    let mut got = Vec::new();
    for round in 1..=2 {
        flow.alone(db, "writer", "writer_t0", round).await?;
        got.push(flow.alone(db, "reader", "writer_t0", round).await?);
    }
    assert_eq!(given(&got, "reader"), vec![vec![1], vec![2]]);

    for round in 3..=4 {
        flow.alone(db, "writer", "writer_t0", round).await?;
    }
    let from = flow.version(db, "writer_t0", 4).await?;
    flow.reads("reader", &[format!("writer_t0@{from}..NEW")])
        .await?;
    let mut got = vec![flow.alone(db, "reader", "writer_t0", 4).await?];
    flow.alone(db, "writer", "writer_t0", 5).await?;
    got.push(flow.alone(db, "reader", "writer_t0", 5).await?);
    assert_eq!(given(&got, "reader"), vec![vec![4], vec![5]]);
    Ok(())
}
