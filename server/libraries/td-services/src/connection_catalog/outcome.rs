//
// Copyright 2026 Tabsdata Inc.
//

//! The outcome the explorer answers every call with: `status`, and `result`
//! when it succeeded or `error` when it did not.

use crate::connection_catalog::explorer::ExplorerError;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use td_objects::types::basic::OutcomeError;

#[derive(Debug, Deserialize)]
struct Outcome<T> {
    status: String,
    result: Option<T>,
    #[serde(default)]
    error: Option<OutcomeError>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Unsuccessful {
    Failed,
    TimedOut,
}

/// An outcome's ending: its result read as the call's `T`, or kept as JSON
/// text with `Box<RawValue>`.
#[derive(Debug)]
pub(crate) enum Ending<T> {
    Succeeded(T),
    Ended(Unsuccessful, OutcomeError),
}

/// An outcome's ending, its error bounded. `text` is read once, straight into
/// `T`; a success without a result reads as JSON `null`.
pub(crate) fn outcome_ending<T: DeserializeOwned>(
    text: impl AsRef<str>,
) -> Result<Ending<T>, serde_json::Error> {
    let outcome: Outcome<T> = serde_json::from_str(text.as_ref())?;
    let error = || {
        outcome
            .error
            .clone()
            .unwrap_or_else(|| OutcomeError::new(outcome.status.clone(), ""))
            .bounded()
    };
    Ok(match outcome.status.as_str() {
        "succeeded" => Ending::Succeeded(match outcome.result {
            Some(result) => result,
            None => serde_json::from_str("null")?,
        }),
        "timeout" => Ending::Ended(Unsuccessful::TimedOut, error()),
        _ => Ending::Ended(Unsuccessful::Failed, error()),
    })
}

/// Whether a failed outcome of a `kind` call is the external system's failure,
/// coded `<kind>_failed`, rather than the explorer's own fault (`worker_died`,
/// `invalid_call`, ...). Must match `outcome` in tabsdata-server's
/// `tabsdatak/server/_tdrunner/explorer/_handlers/connection/explorer.py`.
pub(crate) fn external_failure(kind: &str, error: &OutcomeError) -> bool {
    error.code.strip_suffix("_failed") == Some(kind)
}

/// A failed outcome that is the explorer's own fault: the explorer, not the
/// connection, could not answer.
pub(crate) fn explorer_fault(error: OutcomeError) -> ExplorerError {
    ExplorerError::Unreachable(format!("{}: {}", error.code, error.message))
}

pub(crate) fn unsupported(result: &serde_json::Value) -> bool {
    result.get("supported") == Some(&serde_json::Value::Bool(false))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::value::RawValue;

    #[test]
    fn error_texts_are_bounded_whatever_the_explorer_sends() {
        let long = "x".repeat(10 * 1024);
        let text = serde_json::json!({
            "status": "failed", "error": {"code": long, "message": long}
        })
        .to_string();
        let Ending::Ended(Unsuccessful::Failed, error) =
            outcome_ending::<Box<RawValue>>(&text).unwrap()
        else {
            panic!("a failed outcome ends unsuccessfully");
        };
        assert_eq!(error.code.len(), OutcomeError::MAX_BYTES);
        assert_eq!(error.message.len(), OutcomeError::MAX_BYTES);
    }

    #[test]
    fn an_outcome_succeeds_fails_or_times_out() {
        let timeout = r#"{"status": "timeout", "error": {"code": "timeout", "message": "90s"}}"#;
        assert!(matches!(
            outcome_ending::<Box<RawValue>>(timeout).unwrap(),
            Ending::Ended(Unsuccessful::TimedOut, _)
        ));
        let bare = outcome_ending::<Box<RawValue>>(r#"{"status": "failed"}"#).unwrap();
        assert!(matches!(
            bare,
            Ending::Ended(Unsuccessful::Failed, OutcomeError { code, .. }) if code == "failed"
        ));
        assert!(matches!(
            outcome_ending::<Box<RawValue>>(r#"{"status": "succeeded", "result": {"ok": true}}"#).unwrap(),
            Ending::Succeeded(result) if result.get() == r#"{"ok": true}"#
        ));
        assert!(outcome_ending::<Box<RawValue>>(r#"{"rows": []}"#).is_err());
    }

    #[test]
    fn only_a_kinds_own_failure_code_is_the_external_systems() {
        let failed = |code: &str| OutcomeError::new(code, "m");
        assert!(external_failure("sample", &failed("sample_failed")));
        assert!(external_failure("check", &failed("check_failed")));
        for code in [
            "check_failed",
            "worker_died",
            "invalid_call",
            "failed",
            "auth",
        ] {
            assert!(!external_failure("sample", &failed(code)), "{code}");
        }
    }
}
