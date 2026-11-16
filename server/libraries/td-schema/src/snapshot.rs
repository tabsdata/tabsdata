//
// Copyright 2026 Tabsdata Inc.
//

use std::path::Path;

const HEADER: &str = "-- AUTO-GENERATED schema DDL snapshot. Do not edit by hand.\n\
                      -- Refresh by rerunning the snapshot test with TD_SNAPSHOT_UPDATE=1.\n\n";

const REFRESH: &str = "If intentional, rerun this test with TD_SNAPSHOT_UPDATE=1 to refresh the snapshots.";

const SHIPPED: &str = "This delta has shipped, so TD_SNAPSHOT_UPDATE does not refresh it: databases already ran this SQL. \
                       Revert whatever changed it, usually a shared helper the delta imports.";

/// Assert the built DDL matches the committed `postgres.sql` under `dir`,
/// panicking with a statement-level diff on drift. With the
/// `TD_SNAPSHOT_UPDATE` env var set, rewrites the snapshot instead.
pub fn assert_snapshot(dir: &Path, build: impl Fn() -> Vec<String>) {
    let path = dir.join("postgres.sql");
    let actual = render(&build());
    if std::env::var_os("TD_SNAPSHOT_UPDATE").is_some() {
        std::fs::create_dir_all(dir).expect("create snapshot dir");
        std::fs::write(&path, &actual).expect("write snapshot");
        println!("wrote {}", path.display());
        return;
    }
    compare(&path, &actual, REFRESH);
}

/// [`assert_snapshot`] for a delta that has shipped: `TD_SNAPSHOT_UPDATE`
/// never rewrites it, so a change to SQL databases already ran fails.
pub fn assert_shipped_snapshot(dir: &Path, build: impl Fn() -> Vec<String>) {
    compare(&dir.join("postgres.sql"), &render(&build()), SHIPPED);
}

fn compare(path: &Path, actual: &str, remedy: &str) {
    let expected = std::fs::read_to_string(path)
        .unwrap_or_else(|e| panic!("missing DDL snapshot at {}: {e}\n{remedy}", path.display()))
        .replace("\r\n", "\n");
    if actual != expected {
        panic!(
            "\n\nSchema DDL changed (snapshot out of date).\n\
             --- {path}\n+++ built\n{diff}\n{remedy}\n",
            path = path.display(),
            diff = line_diff(&expected, actual),
        );
    }
}

/// Statements are separated by a blank line, which [`statements`] splits on,
/// so one holding a blank line is refused.
fn render(stmts: &[String]) -> String {
    if let Some(stmt) = stmts.iter().find(|s| s.contains("\n\n") || s.trim_end() != s.as_str()) {
        panic!("a snapshotted statement must hold no blank line and end in no whitespace:\n{stmt}");
    }
    let mut out = String::from(HEADER);
    out.push_str(&stmts.join("\n\n"));
    out.push('\n');
    out
}

/// A schema version's install as it shipped: what a database installed at
/// `version` holds.
pub struct Frozen {
    pub version: usize,
    pub install: Vec<String>,
}

/// The statements of a snapshot, as they were rendered into it.
pub fn statements(snapshot: &str) -> Vec<String> {
    snapshot
        .replace("\r\n", "\n")
        .split("\n\n")
        .map(str::trim_end)
        .filter(|block| !block.is_empty() && !block.lines().all(|line| line.starts_with("--")))
        .map(str::to_string)
        .collect()
}

fn line_diff(expected: &str, actual: &str) -> String {
    let exp: Vec<&str> = expected.lines().collect();
    let act: Vec<&str> = actual.lines().collect();
    let (n, m) = (exp.len(), act.len());
    let mut lcs = vec![vec![0usize; m + 1]; n + 1];
    for i in (0..n).rev() {
        for j in (0..m).rev() {
            lcs[i][j] = if exp[i] == act[j] {
                lcs[i + 1][j + 1] + 1
            } else {
                lcs[i + 1][j].max(lcs[i][j + 1])
            };
        }
    }
    let (mut i, mut j) = (0, 0);
    let mut out = String::new();
    while i < n && j < m {
        if exp[i] == act[j] {
            i += 1;
            j += 1;
        } else if lcs[i + 1][j] >= lcs[i][j + 1] {
            out.push_str(&format!("- {}\n", exp[i]));
            i += 1;
        } else {
            out.push_str(&format!("+ {}\n", act[j]));
            j += 1;
        }
    }
    for e in &exp[i..] {
        out.push_str(&format!("- {e}\n"));
    }
    for a in &act[j..] {
        out.push_str(&format!("+ {a}\n"));
    }
    out
}
