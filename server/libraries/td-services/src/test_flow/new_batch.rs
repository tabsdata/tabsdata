//
// Copyright 2026 Tabsdata Inc.
//

use crate::Services;
use crate::test_flow::Flow;
use td_database::pool::TdPool;
use td_error::TdError;

async fn read_in_turn(
    db: &TdPool,
    services: impl Fn(&TdPool) -> Services,
    project: &str,
    reads: &[&str],
    runs: usize,
) -> Result<Vec<Vec<usize>>, TdError> {
    let mut flow = Flow::new(db, services(db), project).await?;
    flow.source(db, "writer").await?;
    flow.function(db, "reader", &[]).await?;
    let reads: Vec<String> = reads.iter().map(|r| format!("writer_t0@{r}")).collect();
    flow.reads("reader", &reads).await?;
    for round in 1..=5 {
        flow.alone(db, "writer", "writer_t0", round).await?;
    }
    let mut given = Vec::new();
    for run in 0..runs {
        let got = flow.alone(db, "reader", "writer_t0", 6 + run).await?;
        given.push(got["reader"].given.clone());
    }
    Ok(given)
}

pub async fn assert_batches_drain_backlog(
    db: &TdPool,
    services: impl Fn(&TdPool) -> Services,
) -> Result<(), TdError> {
    assert_eq!(
        read_in_turn(db, services, "nbd", &["NEW:2"], 4).await?,
        vec![vec![1, 2], vec![3, 4], vec![5], vec![]]
    );
    Ok(())
}

pub async fn assert_batches_from_initial(
    db: &TdPool,
    services: impl Fn(&TdPool) -> Services,
) -> Result<(), TdError> {
    assert_eq!(
        read_in_turn(db, services, "nbi", &["INITIAL~2..NEW:2"], 3).await?,
        vec![vec![3, 4], vec![5], vec![]]
    );
    Ok(())
}

pub async fn assert_head_read_does_not_consume(
    db: &TdPool,
    services: impl Fn(&TdPool) -> Services,
) -> Result<(), TdError> {
    assert_eq!(
        read_in_turn(db, services, "nbh", &["HEAD", "NEW:2"], 3).await?,
        vec![vec![1, 2, 5], vec![3, 4, 5], vec![5, 5]]
    );
    Ok(())
}

pub async fn assert_switch_from_batch(
    db: &TdPool,
    services: impl Fn(&TdPool) -> Services,
) -> Result<(), TdError> {
    let mut flow = Flow::new(db, services(db), "nbs").await?;
    flow.source(db, "writer").await?;
    flow.function(db, "reader", &[]).await?;
    flow.reads("reader", &["writer_t0@NEW:2".to_string()])
        .await?;
    for round in 1..=5 {
        flow.alone(db, "writer", "writer_t0", round).await?;
    }
    let first = flow.alone(db, "reader", "writer_t0", 6).await?;
    assert_eq!(first["reader"].given, vec![1, 2]);
    flow.reads("reader", &["writer_t0@NEW".to_string()]).await?;
    let second = flow.alone(db, "reader", "writer_t0", 7).await?;
    assert_eq!(second["reader"].given, vec![3, 4, 5]);
    Ok(())
}
