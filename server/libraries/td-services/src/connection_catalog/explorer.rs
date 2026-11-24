//
// Copyright 2026 Tabsdata Inc.
//

//! The connection explorer: `POST /check` and `/sample` on its addresses,
//! with its bearer token. Every call carries the connection with
//! its secrets, so the request is never logged and no error repeats it. An
//! address that refuses the connection hands the call to the next one; any
//! other failure ends it, since the explorer may already be reading.

use http::uri::Authority;
use serde::Serialize;
use serde_json::value::RawValue;
use std::time::Duration;
use td_error::td_error;
use td_objects::dxo::connection::KeyValue;
use td_objects::types::addresses::NonEmptyAuthorities;
use td_objects::types::basic::ServiceToken;
use tracing::error;

/// What a call may take past the timeout it sends: the explorer's answer to a
/// call it cut short still arrives.
const CALL_MARGIN: Duration = Duration::from_secs(5);
/// What the explorer lets a check or sample take past its timeout, sent with
/// each, before it kills the worker; under [`CALL_MARGIN`], so the answer to a
/// call it cut short arrives.
pub(crate) const CALL_GRACE: Duration = Duration::from_secs(4);
const _: () = assert!(CALL_GRACE.as_secs() < CALL_MARGIN.as_secs());
/// A busy explorer that names no wait.
const BUSY_RETRY: Duration = Duration::from_secs(1);

#[td_error]
pub enum ExplorerError {
    #[error("sample_failed: {0}")]
    SampleFailed(String) = 0,
    #[error("the connection explorer sent an unexpected answer: {0}")]
    Answer(String) = 5001,
    #[error("the connection explorer cannot be called: {0}")]
    Client(String) = 5002,
    #[error("explorer_unavailable: no connection explorer is configured")]
    Unconfigured = 8000,
    #[error("explorer_busy: the connection explorer is at its limit; retry after {0}s")]
    Busy(u64) = 8001,
    #[error("explorer_unreachable: {0}")]
    Unreachable(String) = 8002,
    #[error("{0}_timeout: the {0} did not finish within {1}s")]
    Timeout(&'static str, u64) = 8003,
    #[error("explorer_misconfigured: the connection explorer refused the call ({0})")]
    Refused(u16) = 8004,
}

#[derive(Serialize)]
pub(crate) struct CheckCall<'a> {
    pub connection: &'a serde_json::Value,
    pub secrets: &'a [KeyValue],
    pub timeout_seconds: u64,
    pub grace_seconds: u64,
}

#[derive(Serialize)]
pub(crate) struct SampleCall<'a> {
    pub connection: &'a serde_json::Value,
    pub secrets: &'a [KeyValue],
    pub entities: &'a [Box<RawValue>],
    pub limit: i32,
    pub timeout_seconds: u64,
    pub grace_seconds: u64,
    pub max_bytes: usize,
}

pub struct Explorer {
    client: reqwest::Client,
    addresses: NonEmptyAuthorities,
    token: ServiceToken,
    #[cfg(test)]
    timeout: Option<Duration>,
}

impl Explorer {
    pub fn new(addresses: NonEmptyAuthorities, token: ServiceToken) -> Result<Self, ExplorerError> {
        let client = reqwest::Client::builder()
            .build()
            .map_err(|e| ExplorerError::Client(e.to_string()))?;
        Ok(Self {
            client,
            addresses,
            token,
            #[cfg(test)]
            timeout: None,
        })
    }

    #[cfg(test)]
    pub(crate) fn with_timeout(self, timeout: Duration) -> Self {
        Self {
            timeout: Some(timeout),
            ..self
        }
    }

    /// The explorer's outcome of a check, as text of at most `max_answer`
    /// bytes. Each call is given the timeout it sends plus a margin, and
    /// dropping the returned future abandons it.
    pub(crate) async fn check(
        &self,
        call: &CheckCall<'_>,
        max_answer: usize,
    ) -> Result<String, ExplorerError> {
        self.call("check", call, call.timeout_seconds, max_answer)
            .await
    }

    pub(crate) async fn sample(
        &self,
        call: &SampleCall<'_>,
        max_answer: usize,
    ) -> Result<String, ExplorerError> {
        self.call("sample", call, call.timeout_seconds, max_answer)
            .await
    }

    async fn call(
        &self,
        what: &'static str,
        call: &impl Serialize,
        timeout_seconds: u64,
        max_answer: usize,
    ) -> Result<String, ExplorerError> {
        let body = serde_json::to_vec(call).map_err(|e| ExplorerError::Client(e.to_string()))?;
        let timeout = Duration::from_secs(timeout_seconds) + CALL_MARGIN;
        #[cfg(test)]
        let timeout = self.timeout.unwrap_or(timeout);
        let failed = |e| transport(e, what, timeout_seconds);
        let mut refused = None;
        for address in self.addresses.iter() {
            match self.send(address, what, body.clone(), timeout).await {
                Err(e) if e.is_connect() => refused = Some(e),
                Err(e) => return Err(failed(e)),
                Ok(response) => return answer(response, max_answer, failed).await,
            }
        }
        Err(refused.map_or_else(
            || ExplorerError::Unreachable("no explorer address".to_owned()),
            failed,
        ))
    }

    async fn send(
        &self,
        address: &Authority,
        path: &str,
        body: Vec<u8>,
        timeout: Duration,
    ) -> Result<reqwest::Response, reqwest::Error> {
        self.client
            .post(format!("http://{address}/{path}"))
            .bearer_auth(&*self.token)
            .header(http::header::CONTENT_TYPE, "application/json")
            .timeout(timeout)
            .body(body)
            .send()
            .await
    }
}

fn transport(error: reqwest::Error, what: &'static str, timeout_seconds: u64) -> ExplorerError {
    if error.is_timeout() {
        ExplorerError::Timeout(what, timeout_seconds)
    } else {
        ExplorerError::Unreachable(error.to_string())
    }
}

async fn answer(
    mut response: reqwest::Response,
    max_answer: usize,
    failed: impl Fn(reqwest::Error) -> ExplorerError,
) -> Result<String, ExplorerError> {
    let status = response.status();
    if status == http::StatusCode::TOO_MANY_REQUESTS {
        let wait = response
            .headers()
            .get(http::header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.trim().parse().ok())
            .unwrap_or(BUSY_RETRY.as_secs())
            .max(1);
        return Err(ExplorerError::Busy(wait));
    }
    if status.is_server_error() {
        return Err(ExplorerError::Unreachable(format!(
            "the connection explorer answered {status}"
        )));
    }
    if !status.is_success() {
        error!("The connection explorer refused a call with {status}: check its token and version");
        return Err(ExplorerError::Refused(status.as_u16()));
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(&failed)? {
        if bytes.len() + chunk.len() > max_answer {
            return Err(ExplorerError::Answer(format!(
                "an answer over {max_answer} bytes"
            )));
        }
        bytes.extend_from_slice(&chunk);
    }
    String::from_utf8(bytes).map_err(|e| ExplorerError::Answer(e.to_string()))
}
