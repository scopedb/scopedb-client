// Copyright 2024 ScopeDB, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use reqwest::StatusCode;

use crate::AppendAdmissionResult;
use crate::AppendDeliveryOutcome;
use crate::AppendDeliveryReport;
use crate::AppendErrorDetails;
use crate::AppendOutcome;
use crate::AppendTrySendError;
use crate::AppendWriteReport;
use crate::CatalogMutationOutcome;
use crate::StatementErrorDetails;

/// Broad failure category for [`Error`].
///
/// Combine with [`Error::operation`] for the failed SDK operation and [`Error::is_retryable`] for
/// retry safety.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ErrorKind {
    /// Invalid configuration, input data, or query arguments.
    InvalidInput,
    /// Missing or invalid authentication credentials.
    Unauthenticated,
    /// Insufficient permissions for the operation.
    PermissionDenied,
    /// Referenced resource or statement execution does not exist.
    NotFound,
    /// Caller-supplied precondition (such as `expected_version` / `If-Match`) failed.
    ConditionNotMatch,
    /// Server-side concurrent state conflict (for example, table schema changed during ingest).
    Conflict,
    /// Request rate or local admission buffer limit reached.
    RateLimited,
    /// Service or transport is temporarily unavailable.
    Unavailable,
    /// Client or server deadline expired.
    Timeout,
    /// Statement execution reached a cancelled terminal state.
    Cancelled,
    /// Response body, headers, or result cells violated the protocol contract.
    InvalidResponse,
    /// Aggregate operation left input unconfirmed; inspect the attached report on [`Error`].
    Incomplete,
    /// Stream is closed and no longer accepts rows.
    Closed,
    /// Unclassified server or internal SDK error.
    Internal,
}

/// Public SDK operation that produced an [`Error`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ErrorOperation {
    /// Building a [`Client`](crate::Client).
    BuildClient,
    /// Building an [`AppendWriter`](crate::AppendWriter).
    BuildAppendWriter,
    /// Building an [`AppendStream`](crate::AppendStream).
    BuildAppendStream,
    /// Single-batch table append request, including retries.
    Append,
    /// Finite-slice write through [`AppendWriter::write`](crate::AppendWriter::write).
    WriteRows,
    /// Local row admission into an [`AppendStream`](crate::AppendStream).
    AdmitRows,
    /// Flushing an [`AppendStream`](crate::AppendStream).
    Flush,
    /// Shutting down an [`AppendStream`](crate::AppendStream).
    Shutdown,
    /// Submitting a [`Statement`](crate::Statement).
    SubmitStatement,
    /// Executing a statement to completion (`query` or `execute`).
    ExecuteStatement,
    /// Refreshing a [`StatementHandle`](crate::StatementHandle).
    RefreshStatement,
    /// Waiting on a [`StatementHandle`](crate::StatementHandle).
    WaitStatement,
    /// Cancelling a [`StatementHandle`](crate::StatementHandle).
    CancelStatement,
    /// Reading a catalog snapshot or table statistics.
    ReadCatalog,
    /// Applying or previewing a catalog definition.
    ApplyCatalog,
    /// Deleting or previewing deletion of a catalog resource.
    DeleteCatalog,
    /// Decoding a [`ResultSet`](crate::ResultSet) into typed rows or objects.
    DecodeResult,
    /// Parsing a [`DataType`](crate::DataType) name.
    ParseDataType,
}

impl ErrorKind {
    /// Returns the stable snake-case label used in logs and metrics.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidInput => "invalid_input",
            Self::Unauthenticated => "unauthenticated",
            Self::PermissionDenied => "permission_denied",
            Self::NotFound => "not_found",
            Self::ConditionNotMatch => "condition_not_match",
            Self::Conflict => "conflict",
            Self::RateLimited => "rate_limited",
            Self::Unavailable => "unavailable",
            Self::Timeout => "timeout",
            Self::Cancelled => "cancelled",
            Self::InvalidResponse => "invalid_response",
            Self::Incomplete => "incomplete",
            Self::Closed => "closed",
            Self::Internal => "internal",
        }
    }

    pub(crate) fn from_http(status: StatusCode) -> Self {
        match status.as_u16() {
            400 | 405 | 413 | 422 => Self::InvalidInput,
            401 => Self::Unauthenticated,
            403 => Self::PermissionDenied,
            404 => Self::NotFound,
            409 => Self::Conflict,
            412 => Self::ConditionNotMatch,
            408 | 504 => Self::Timeout,
            429 => Self::RateLimited,
            500 => Self::Internal,
            502 | 503 => Self::Unavailable,
            _ if status.is_server_error() => Self::Unavailable,
            _ => Self::Internal,
        }
    }

    pub(crate) fn from_statement_code(code: &str) -> Self {
        match code {
            "bad_request" => Self::InvalidInput,
            "unauthorized" => Self::Unauthenticated,
            "forbidden" => Self::PermissionDenied,
            "not_found" => Self::NotFound,
            "conflict" => Self::Conflict,
            "precondition_failed" => Self::ConditionNotMatch,
            "too_many_requests" => Self::RateLimited,
            "service_unavailable" => Self::Unavailable,
            "statement_timeout" | "request_timeout" => Self::Timeout,
            _ => Self::Internal,
        }
    }
}

impl ErrorOperation {
    /// Returns the stable snake-case label used in logs and metrics.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BuildClient => "build_client",
            Self::BuildAppendWriter => "build_append_writer",
            Self::BuildAppendStream => "build_append_stream",
            Self::Append => "append",
            Self::WriteRows => "write_rows",
            Self::AdmitRows => "admit_rows",
            Self::Flush => "flush",
            Self::Shutdown => "shutdown",
            Self::SubmitStatement => "submit_statement",
            Self::ExecuteStatement => "execute_statement",
            Self::RefreshStatement => "refresh_statement",
            Self::WaitStatement => "wait_statement",
            Self::CancelStatement => "cancel_statement",
            Self::ReadCatalog => "read_catalog",
            Self::ApplyCatalog => "apply_catalog",
            Self::DeleteCatalog => "delete_catalog",
            Self::DecodeResult => "decode_result",
            Self::ParseDataType => "parse_data_type",
        }
    }
}

impl fmt::Display for ErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl fmt::Display for ErrorOperation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Reason an in-flight append request was interrupted on the client.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum WriteErrorReason {
    /// A client or transport deadline expired.
    Timeout,
}

impl fmt::Display for WriteErrorReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Timeout => "timeout",
        })
    }
}

/// Reason a statement terminated with `statement_timeout`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum StatementTimeoutCause {
    /// Expired while waiting in the pending queue before execution started.
    Queued,
    /// Deadline expired after a worker claimed the statement for execution.
    Running,
    /// Aborted early because the adaptive execution estimate exceeded the timeout.
    EstimatedExceeded,
    /// Server omitted or returned an unrecognized timeout cause.
    Unknown,
}

/// Structured timeout diagnostics parsed from a terminal `statement_timeout` failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct StatementTimeoutDetails {
    /// Server-enforced statement deadline.
    pub timeout: Duration,
    /// Adaptive estimated runtime when aborted before exhausting `timeout`.
    pub estimated: Option<Duration>,
    /// Classified reason the statement timed out.
    pub cause: StatementTimeoutCause,
}

/// UTF-8 byte span annotation in a submitted ScopeQL statement.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct DiagnosticAnnotation {
    /// Inclusive start byte offset in the submitted UTF-8 statement.
    pub start: usize,
    /// Exclusive end byte offset in the submitted UTF-8 statement.
    pub end: usize,
    /// Human-readable diagnostic message for this span.
    pub message: String,
}

/// Client-side interruption details for an append request.
///
/// When `outcome` is [`AppendOutcome::Ambiguous`], the request may have committed on the server.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct WriteErrorDetails {
    pub reason: WriteErrorReason,
    pub outcome: AppendOutcome,
}

#[derive(Debug, Default, Clone)]
struct RetryFacts {
    transient: bool,
    exhausted: bool,
    retries: usize,
}

#[derive(Debug, Default, Clone)]
struct ErrorDiagnostics {
    code: Option<String>,
    details: Option<serde_json::Value>,
    http_status: Option<StatusCode>,
    request_id: Option<String>,
    retry_after: Option<Duration>,
    server_retryable: Option<bool>,
    context: Vec<(&'static str, String)>,
}

#[derive(Debug, Clone)]
enum FailureDetails {
    Admission(Arc<AppendTrySendError>),
    Append {
        details: AppendErrorDetails,
        interruption: Option<WriteErrorDetails>,
    },
    Statement {
        id: Option<String>,
        details: Option<StatementErrorDetails>,
        submitted: bool,
    },
    Catalog(CatalogMutationOutcome),
}

#[derive(Debug, Clone)]
enum AppendProgress {
    Admission(AppendAdmissionResult),
    Write {
        input_index: Option<usize>,
        report: AppendWriteReport,
    },
    Delivery(AppendDeliveryReport),
}

/// Failure returned by an SDK operation, carrying recovery data and server diagnostics.
#[doc = include_str!("../docs/errors.md")]
#[derive(Clone)]
pub struct Error {
    kind: ErrorKind,
    message: String,
    operation: ErrorOperation,
    retry: RetryFacts,
    diagnostics: Option<Box<ErrorDiagnostics>>,
    failure: Option<Box<FailureDetails>>,
    progress: Option<Box<AppendProgress>>,
    source: Option<Arc<dyn std::error::Error + Send + Sync>>,
}

impl Error {
    /// Returns the failure category.
    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    /// Returns the operation-level error message.
    pub fn message(&self) -> &str {
        &self.message
    }

    /// Returns the server error code, if the server supplied one.
    ///
    /// This is the response body's string category, such as `too_many_requests`.
    /// Use [`http_status`](Self::http_status) for the HTTP status and
    /// [`append_details`](Self::append_details) for an append's commit outcome.
    pub fn code(&self) -> Option<&str> {
        self.diagnostics
            .as_deref()
            .and_then(|d| d.code.as_deref())
            .or_else(|| self.statement_details().map(|d| d.code.as_str()))
    }

    /// Returns the structured server error details from the last failed response.
    pub fn details(&self) -> Option<&serde_json::Value> {
        self.diagnostics
            .as_deref()
            .and_then(|d| d.details.as_ref())
            .or_else(|| self.statement_details().and_then(|d| d.details.as_ref()))
    }

    /// Returns the HTTP status code from the last failed response.
    pub fn http_status(&self) -> Option<StatusCode> {
        self.diagnostics.as_deref().and_then(|d| d.http_status)
    }

    /// Returns the server request ID, if present.
    pub fn request_id(&self) -> Option<&str> {
        self.diagnostics
            .as_deref()
            .and_then(|d| d.request_id.as_deref())
    }

    /// Returns the server `Retry-After` delay, if present.
    pub fn retry_after(&self) -> Option<Duration> {
        self.diagnostics.as_deref().and_then(|d| d.retry_after)
    }

    /// Returns table-append failure details across all attempts of the failed request.
    ///
    /// `status` remains [`AppendOutcome::Ambiguous`] if any attempt had an ambiguous
    /// outcome, even when a later attempt failed definitely.
    pub fn append_details(&self) -> Option<&AppendErrorDetails> {
        match self.failure.as_deref() {
            Some(FailureDetails::Append { details, .. }) => Some(details),
            _ => None,
        }
    }

    /// Returns client-side timeout details when an append attempt timed out.
    pub fn write_details(&self) -> Option<&WriteErrorDetails> {
        match self.failure.as_deref() {
            Some(FailureDetails::Append { interruption, .. }) => interruption.as_ref(),
            _ => None,
        }
    }

    /// Returns the commit outcome of a failed catalog mutation.
    ///
    /// Returns [`CatalogMutationOutcome::Unknown`] when the mutation may have
    /// committed, [`CatalogMutationOutcome::Rejected`] when the server rejected
    /// it without committing, or `None` for reads, dry runs, and local
    /// validation errors.
    pub fn catalog_outcome(&self) -> Option<CatalogMutationOutcome> {
        match self.failure.as_deref() {
            Some(FailureDetails::Catalog(outcome)) => Some(*outcome),
            _ => None,
        }
    }

    /// Returns the server-assigned statement ID for failures after submission.
    ///
    /// Pass the ID to [`Client::statement_handle`](crate::Client::statement_handle) to inspect or
    /// wait on the execution. Failed submissions return `None`. Reconcile possible effects before
    /// replaying a write unless [`is_retryable`](Self::is_retryable) returns `true`.
    pub fn statement_id(&self) -> Option<&str> {
        match self.failure.as_deref() {
            Some(FailureDetails::Statement { id, .. }) => id.as_deref(),
            _ => None,
        }
    }

    /// Returns structured error details for a statement that terminated in
    /// [`StatementStatus::Failed`](crate::StatementStatus::Failed).
    pub fn statement_details(&self) -> Option<&StatementErrorDetails> {
        match self.failure.as_deref() {
            Some(FailureDetails::Statement { details, .. }) => details.as_ref(),
            _ => None,
        }
    }

    /// Returns parsed timeout diagnostics when a statement terminated with `statement_timeout`.
    ///
    /// Returns `None` for non-timeout failures, client wait timeouts, or malformed server payloads.
    pub fn statement_timeout(&self) -> Option<StatementTimeoutDetails> {
        let statement = self.statement_details()?;
        if statement.code != "statement_timeout" {
            return None;
        }
        let obj = statement.details.as_ref()?.as_object()?;
        let timeout = positive_seconds(obj.get("timeout_seconds")?)?;
        let estimated = match obj.get("estimated_seconds") {
            Some(value) => Some(positive_seconds(value)?),
            None => None,
        };
        let cause = match obj.get("cause").and_then(serde_json::Value::as_str) {
            Some("queued") => StatementTimeoutCause::Queued,
            Some("running") => StatementTimeoutCause::Running,
            Some("estimated") => StatementTimeoutCause::EstimatedExceeded,
            Some(_) => StatementTimeoutCause::Unknown,
            None if estimated.is_some() => StatementTimeoutCause::EstimatedExceeded,
            None => StatementTimeoutCause::Unknown,
        };
        Some(StatementTimeoutDetails {
            timeout,
            estimated,
            cause,
        })
    }

    /// Returns validated UTF-8 byte-span annotations from structured statement error details.
    pub fn diagnostic_annotations(&self) -> Option<Vec<DiagnosticAnnotation>> {
        let items = self.details()?.get("annotations")?.as_array()?;
        if items.is_empty() {
            return None;
        }
        let mut annotations = Vec::with_capacity(items.len());
        for item in items {
            let obj = item.as_object()?;
            let start = usize::try_from(obj.get("start")?.as_u64()?).ok()?;
            let end = usize::try_from(obj.get("end")?.as_u64()?).ok()?;
            if start > end {
                return None;
            }
            let message = obj.get("message")?.as_str()?.to_string();
            annotations.push(DiagnosticAnnotation {
                start,
                end,
                message,
            });
        }
        Some(annotations)
    }

    /// Returns whether the underlying failure condition is transient (advisory).
    ///
    /// A transient failure on an ambiguous mutation is not automatically safe to replay;
    /// check [`is_retryable`](Self::is_retryable) before repeating the same call.
    pub fn is_transient(&self) -> bool {
        self.retry.transient
    }

    /// Returns the underlying [`AppendTrySendError`] when converted into [`Error`].
    pub fn try_send_error(&self) -> Option<&AppendTrySendError> {
        match self.failure.as_deref() {
            Some(FailureDetails::Admission(error)) => Some(error.as_ref()),
            _ => None,
        }
    }

    /// Returns admission progress for a failed
    /// [`AppendStream::send_all`](crate::AppendStream::send_all) call.
    ///
    /// Admitted rows remain owned by the stream. Use `flush()` or `shutdown()`
    /// to observe their delivery.
    pub fn append_admission(&self) -> Option<&AppendAdmissionResult> {
        match self.progress.as_deref() {
            Some(AppendProgress::Admission(result)) => Some(result),
            _ => None,
        }
    }

    /// Returns the per-batch report for a failed
    /// [`AppendWriter::write`](crate::AppendWriter::write) call.
    pub fn append_write_report(&self) -> Option<&AppendWriteReport> {
        match self.progress.as_deref() {
            Some(AppendProgress::Write { report, .. }) => Some(report),
            _ => None,
        }
    }

    /// Returns the input slice index of the row that failed local encoding in
    /// [`AppendWriter::write`](crate::AppendWriter::write).
    pub fn append_input_index(&self) -> Option<usize> {
        match self.progress.as_deref() {
            Some(AppendProgress::Write { input_index, .. }) => *input_index,
            _ => None,
        }
    }

    /// Returns the terminal delivery report for a failed
    /// [`AppendStream::flush`](crate::AppendStream::flush) or
    /// [`AppendStream::shutdown`](crate::AppendStream::shutdown).
    pub fn append_delivery_report(&self) -> Option<&AppendDeliveryReport> {
        match self.progress.as_deref() {
            Some(AppendProgress::Delivery(report)) => Some(report),
            _ => None,
        }
    }

    /// Returns whether repeating the failed SDK call as-is is safe and useful.
    ///
    /// Returns `false` for unknown write outcomes, aggregate progress reports,
    /// and submitted SQL execution errors. Transient status-read failures can
    /// be retried on the existing statement handle.
    pub fn is_retryable(&self) -> bool {
        if !self.retry.transient
            || self.retry.exhausted
            || self.progress.is_some()
            || self.kind == ErrorKind::Closed
            || self.catalog_outcome() == Some(CatalogMutationOutcome::Unknown)
            || self
                .append_details()
                .is_some_and(|details| details.status == AppendOutcome::Ambiguous)
        {
            return false;
        }
        if matches!(
            self.operation,
            ErrorOperation::SubmitStatement | ErrorOperation::ExecuteStatement
        ) {
            let submitted = matches!(
                self.failure.as_deref(),
                Some(FailureDetails::Statement {
                    submitted: true,
                    ..
                })
            );
            return !submitted
                && self.kind != ErrorKind::InvalidResponse
                && self.http_status() == Some(StatusCode::TOO_MANY_REQUESTS)
                && self.code().is_some();
        }
        true
    }

    /// Returns the SDK operation that failed.
    pub fn operation(&self) -> ErrorOperation {
        self.operation
    }

    /// Returns whether a retryable append request exhausted its configured retry limit.
    pub fn retry_exhausted(&self) -> bool {
        self.retry.exhausted
    }

    /// Returns the number of retry attempts made by the failed append request.
    pub fn retries(&self) -> usize {
        self.retry.retries
    }

    pub(crate) fn new(
        kind: ErrorKind,
        operation: ErrorOperation,
        message: impl Into<String>,
    ) -> Self {
        Self {
            kind,
            operation,
            message: message.into(),
            retry: RetryFacts::default(),
            diagnostics: None,
            failure: None,
            progress: None,
            source: None,
        }
    }

    pub(crate) fn with_context(mut self, key: &'static str, value: impl ToString) -> Self {
        self.diagnostics_mut()
            .context
            .push((key, value.to_string()));
        self
    }

    /// Sets the underlying cause.
    ///
    /// # Panics
    /// Panics if a source is already present.
    pub(crate) fn set_source(
        mut self,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        assert!(self.source.is_none(), "the source error has been set");
        self.source = Some(Arc::new(source));
        self
    }

    pub(crate) fn with_operation(mut self, operation: ErrorOperation) -> Self {
        if self.operation != operation {
            let previous = self.operation.as_str().to_string();
            self.diagnostics_mut().context.push(("called", previous));
            self.operation = operation;
        }
        self
    }

    pub(crate) fn with_transient_failure(mut self, transient: bool) -> Self {
        self.retry.transient = transient;
        self
    }

    pub(crate) fn with_retry_history(mut self, retries: usize, exhausted: bool) -> Self {
        self.retry.exhausted = exhausted;
        self.retry.retries = retries;
        self
    }

    pub(crate) fn after_submission(mut self) -> Self {
        if let Some(FailureDetails::Statement { submitted, .. }) = self.failure.as_deref_mut() {
            *submitted = true;
        }
        self
    }

    pub(crate) fn for_closed_stream(mut self) -> Self {
        self.kind = ErrorKind::Closed;
        self.operation = ErrorOperation::AdmitRows;
        self
    }

    pub(crate) fn with_append_admission(mut self, accepted_rows: u64) -> Self {
        self.operation = ErrorOperation::AdmitRows;
        if accepted_rows > 0 {
            self.kind = ErrorKind::Incomplete;
        }
        self.progress = Some(Box::new(AppendProgress::Admission(AppendAdmissionResult {
            accepted_rows,
        })));
        self
    }

    pub(crate) fn with_append_write(
        mut self,
        report: AppendWriteReport,
        input_index: Option<usize>,
    ) -> Self {
        self.operation = ErrorOperation::WriteRows;
        if !report.batches().is_empty() {
            self.kind = ErrorKind::Incomplete;
        }
        self.progress = Some(Box::new(AppendProgress::Write {
            report,
            input_index,
        }));
        self
    }

    pub(crate) fn with_append_delivery(mut self, report: AppendDeliveryReport) -> Self {
        if report.outcome != AppendDeliveryOutcome::Succeeded {
            self.kind = ErrorKind::Incomplete;
        }
        self.progress = Some(Box::new(AppendProgress::Delivery(report)));
        self
    }

    pub(crate) fn set_append_details(mut self, details: AppendErrorDetails) -> Self {
        match self.failure.as_deref_mut() {
            Some(FailureDetails::Append {
                details: current, ..
            }) => *current = details,
            None => {
                self.failure = Some(Box::new(FailureDetails::Append {
                    details,
                    interruption: None,
                }))
            }
            _ => unreachable!("append details belong to an append failure"),
        }
        self
    }

    pub(crate) fn set_write_timeout(mut self) -> Self {
        self.kind = ErrorKind::Timeout;
        match self.failure.as_deref_mut() {
            Some(FailureDetails::Append { interruption, .. }) => {
                *interruption = Some(WriteErrorDetails {
                    reason: WriteErrorReason::Timeout,
                    outcome: AppendOutcome::Ambiguous,
                })
            }
            _ => unreachable!("write interruption belongs to an append failure"),
        }
        self
    }

    pub(crate) fn set_catalog_outcome(mut self, outcome: CatalogMutationOutcome) -> Self {
        self.failure = Some(Box::new(FailureDetails::Catalog(outcome)));
        self
    }

    pub(crate) fn set_statement_id(mut self, id: String) -> Self {
        match self.failure.as_deref_mut() {
            Some(FailureDetails::Statement { id: current, .. }) => *current = Some(id),
            None => {
                self.failure = Some(Box::new(FailureDetails::Statement {
                    id: Some(id),
                    details: None,
                    submitted: false,
                }))
            }
            _ => unreachable!("statement ID belongs to a statement failure"),
        }
        self
    }

    pub(crate) fn set_statement_details(mut self, details: StatementErrorDetails) -> Self {
        match self.failure.as_deref_mut() {
            Some(FailureDetails::Statement {
                details: current, ..
            }) => *current = Some(details),
            None => {
                self.failure = Some(Box::new(FailureDetails::Statement {
                    id: None,
                    details: Some(details),
                    submitted: true,
                }))
            }
            _ => unreachable!("statement details belong to a statement failure"),
        }
        self
    }

    pub(crate) fn set_http_status(mut self, status: StatusCode) -> Self {
        self.diagnostics_mut().http_status = Some(status);
        self
    }
    pub(crate) fn set_request_id(mut self, id: String) -> Self {
        self.diagnostics_mut().request_id = Some(id);
        self
    }
    pub(crate) fn set_retry_after(mut self, delay: Duration) -> Self {
        self.diagnostics_mut().retry_after = Some(delay);
        self
    }
    pub(crate) fn set_server_retryable(mut self, retryable: Option<bool>) -> Self {
        self.diagnostics_mut().server_retryable = retryable;
        self
    }
    pub(crate) fn server_retryable(&self) -> Option<bool> {
        self.diagnostics.as_deref().and_then(|d| d.server_retryable)
    }
    pub(crate) fn set_api_error(
        mut self,
        code: Option<String>,
        details: Option<serde_json::Value>,
    ) -> Self {
        if code.is_some() || details.is_some() {
            let diagnostics = self.diagnostics_mut();
            diagnostics.code = code;
            diagnostics.details = details;
        }
        self
    }
    fn diagnostics_mut(&mut self) -> &mut ErrorDiagnostics {
        self.diagnostics.get_or_insert_with(Default::default)
    }
}

impl From<AppendTrySendError> for Error {
    fn from(error: AppendTrySendError) -> Self {
        let (kind, transient) = match &error {
            AppendTrySendError::BufferFull => (ErrorKind::RateLimited, true),
            AppendTrySendError::CircuitOpen => (ErrorKind::Unavailable, true),
            AppendTrySendError::Closed => (ErrorKind::Closed, false),
            _ => (ErrorKind::InvalidInput, false),
        };
        let message = match &error {
            AppendTrySendError::Serialization(_) => "failed to serialize append row".to_string(),
            _ => error.to_string(),
        };
        let mut failure =
            Self::new(kind, ErrorOperation::AdmitRows, message).with_transient_failure(transient);
        failure.failure = Some(Box::new(FailureDetails::Admission(Arc::new(error))));
        failure
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} failed [{}]: {}",
            self.operation, self.kind, self.message
        )?;
        if let Some(diagnostics) = &self.diagnostics {
            for (key, value) in &diagnostics.context {
                write!(f, ", {key}: {value}")?;
            }
        }
        if let Some(code) = self.code() {
            write!(f, ", code: {code}")?;
        }
        if let Some(id) = self.statement_id() {
            write!(f, ", statement_id: {id}")?;
        }
        if let Some(status) = self.http_status() {
            write!(f, ", http_status: {}", status.as_u16())?;
        }
        if let Some(id) = self.request_id() {
            write!(f, ", request_id: {id}")?;
        }
        if let Some(delay) = self.retry_after() {
            write!(f, ", retry_after: {delay:?}")?;
        }
        if let Some(details) = self.append_details() {
            write!(f, ", append_outcome: {}", details.status)?;
        }
        if let Some(details) = self.write_details() {
            write!(
                f,
                ", write_reason: {}, write_outcome: {}",
                details.reason, details.outcome
            )?;
        }
        if let Some(outcome) = self.catalog_outcome() {
            write!(f, ", catalog_outcome: {outcome:?}")?;
        }
        if let Some(admission) = self.append_admission() {
            write!(f, ", accepted_rows: {}", admission.accepted_rows)?;
        }
        if let Some(report) = self.append_write_report() {
            write!(
                f,
                ", committed_rows: {}, input_rows: {}, outcome: {:?}, unsubmitted: {:?}",
                report.committed_rows(),
                report.input_rows(),
                report.outcome(),
                report.unsubmitted()
            )?;
        }
        if let Some(report) = self.append_delivery_report() {
            write!(
                f,
                ", committed_rows: {}, accepted_rows: {}, ambiguous_rows: {}, outcome: {:?}",
                report.committed_rows, report.accepted_rows, report.ambiguous_rows, report.outcome
            )?;
        }
        Ok(())
    }
}

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if f.alternate() {
            return f
                .debug_struct("Error")
                .field("kind", &self.kind)
                .field("message", &self.message)
                .field("operation", &self.operation)
                .field("retry", &self.retry)
                .field("diagnostics", &self.diagnostics)
                .field("failure", &self.failure)
                .field("progress", &self.progress)
                .field("source", &self.source)
                .finish();
        }
        write!(f, "{self}")?;
        let mut cause = std::error::Error::source(self);
        while let Some(error) = cause {
            write!(f, "\n  caused by: {error}")?;
            cause = error.source();
        }
        Ok(())
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source
            .as_ref()
            .map(|source| source.as_ref() as _)
            .or_else(|| self.try_send_error().and_then(std::error::Error::source))
    }
}

fn positive_seconds(value: &serde_json::Value) -> Option<Duration> {
    let seconds = value.as_f64()?;
    if !seconds.is_finite() || seconds <= 0.0 {
        return None;
    }
    Duration::try_from_secs_f64(seconds).ok()
}
