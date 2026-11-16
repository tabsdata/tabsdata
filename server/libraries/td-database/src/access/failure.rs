//
// Copyright 2026 Tabsdata Inc.
//

//! What a failed unit of work ran into, told from the database's SQLSTATE,
//! and counted in the units' summary so a contended row or a lock-order bug
//! shows up in the logs before it hurts. A unit runs once: every one of
//! these is the request's answer, and the clients repeat a 503.

use crate::access::telemetry::{self, Refusal, Unit};
use std::error::Error;
use td_error::TdError;
use tracing::warn;

const DEADLOCK_DETECTED: &str = "40P01";
const SERIALIZATION_FAILURE: &str = "40001";
const LOCK_NOT_AVAILABLE: &str = "55P03";
const QUERY_CANCELED: &str = "57014";
const UNIQUE_VIOLATION: &str = "23505";

/// Logs and counts what ended `unit` with `error`, when it was the database
/// refusing it: a deadlock is a lock-order bug, a serialization failure a
/// unit that writes above `READ COMMITTED`, which none does, and a timeout a
/// row or lock waited on for too long.
pub(crate) fn failed(unit: Unit, error: &TdError) {
    let Some(sql) = database_error(error) else {
        return;
    };
    let code = sql
        .as_database_error()
        .and_then(|db| db.code())
        .map(|code| code.into_owned())
        .unwrap_or_default();
    match code.as_str() {
        DEADLOCK_DETECTED => {
            warn!(
                unit = %unit,
                sqlstate = code,
                detail = postgres_detail(sql).unwrap_or_default(),
                "db.unit: deadlock; units take row locks in one order, so one did not"
            );
            telemetry::refused(unit, Refusal::Deadlock);
        }
        SERIALIZATION_FAILURE => {
            warn!(
                unit = %unit,
                sqlstate = code,
                "db.unit: serialization failure; no unit writes above READ COMMITTED, so one did"
            );
            telemetry::refused(unit, Refusal::Conflict);
        }
        LOCK_NOT_AVAILABLE | QUERY_CANCELED => {
            warn!(unit = %unit, sqlstate = code, error = %error, "db.unit: timed out waiting");
            telemetry::refused(unit, Refusal::Timeout);
        }
        _ => {}
    }
}

/// Whether the database aborted the transaction behind `error` to break a
/// deadlock or a serialization conflict: nothing it held committed.
pub fn conflicted(error: &TdError) -> bool {
    database_error(error).is_some_and(conflicted_sql)
}

/// Whether `error` is a unique violation of the index or constraint named
/// `constraint`.
pub fn unique_violation_on(error: &TdError, constraint: &str) -> bool {
    database_error(error)
        .and_then(|sql| sql.as_database_error())
        .is_some_and(|db| {
            db.code().as_deref() == Some(UNIQUE_VIOLATION) && db.constraint() == Some(constraint)
        })
}

pub(super) fn conflicted_sql(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(|db| db.code())
        .is_some_and(|code| code == DEADLOCK_DETECTED || code == SERIALIZATION_FAILURE)
}

pub(super) fn timed_out_sql(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(|db| db.code())
        .is_some_and(|code| code == LOCK_NOT_AVAILABLE || code == QUERY_CANCELED)
}

fn database_error(error: &TdError) -> Option<&sqlx::Error> {
    let mut cause: Option<&(dyn Error + 'static)> = Some(error);
    while let Some(current) = cause {
        if let Some(sql) = current.downcast_ref::<sqlx::Error>() {
            return sql.as_database_error().map(|_| sql);
        }
        cause = current.source();
    }
    None
}

/// Postgres's own account of a deadlock: which processes waited on which.
fn postgres_detail(error: &sqlx::Error) -> Option<String> {
    error
        .as_database_error()?
        .try_downcast_ref::<sqlx::postgres::PgDatabaseError>()?
        .detail()
        .map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::error::{DatabaseError, ErrorKind};
    use std::borrow::Cow;
    use std::fmt::{Display, Formatter};
    use td_error::td_error;

    #[td_error]
    enum Failure {
        #[error("plain")]
        Plain = 5000,
        #[error("sql: {0}")]
        Sql(#[source] sqlx::Error) = 5001,
    }

    #[derive(Debug)]
    struct Coded(&'static str);

    impl Display for Coded {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            write!(f, "sqlstate {}", self.0)
        }
    }

    impl Error for Coded {}

    impl DatabaseError for Coded {
        fn message(&self) -> &str {
            self.0
        }

        fn code(&self) -> Option<Cow<'_, str>> {
            Some(Cow::Borrowed(self.0))
        }

        fn as_error(&self) -> &(dyn Error + Send + Sync + 'static) {
            self
        }

        fn as_error_mut(&mut self) -> &mut (dyn Error + Send + Sync + 'static) {
            self
        }

        fn into_error(self: Box<Self>) -> Box<dyn Error + Send + Sync + 'static> {
            self
        }

        fn kind(&self) -> ErrorKind {
            ErrorKind::Other
        }

        fn constraint(&self) -> Option<&str> {
            Some("the_uidx")
        }
    }

    fn sql(code: &'static str) -> TdError {
        Failure::Sql(sqlx::Error::Database(Box::new(Coded(code)))).into()
    }

    #[test]
    fn a_unique_violation_is_told_by_its_index() {
        assert!(unique_violation_on(&sql(UNIQUE_VIOLATION), "the_uidx"));
        assert!(!unique_violation_on(&sql(UNIQUE_VIOLATION), "other_uidx"));
        assert!(!unique_violation_on(&sql(DEADLOCK_DETECTED), "the_uidx"));
        assert!(!unique_violation_on(&Failure::Plain.into(), "the_uidx"));
    }

    #[test]
    fn deadlocks_and_serialization_failures_are_conflicts() {
        assert!(conflicted(&sql(DEADLOCK_DETECTED)));
        assert!(conflicted(&sql(SERIALIZATION_FAILURE)));
        assert!(!conflicted(&sql(QUERY_CANCELED)));
        assert!(!conflicted(&Failure::Plain.into()));
    }
}
