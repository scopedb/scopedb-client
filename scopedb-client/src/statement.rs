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

use std::time::Duration;

use tokio::time::Instant;

use crate::Client;
use crate::Error;
use crate::ErrorKind;
use crate::ErrorOperation;
use crate::ResultSet;
use crate::StatementCancelResult;
use crate::StatementCancelStatus;
use crate::StatementStatus;
use crate::protocol::DecodedStatementResponse;
use crate::protocol::PendingChunkedFinished;
use crate::protocol::StatementRequest;

/// A ScopeQL statement builder.
///
/// Call [`execute`](Self::execute) to run the statement to completion, or [`submit`](Self::submit)
/// to obtain a [`StatementHandle`] for progress polling and cancellation.
#[derive(Debug)]
pub struct Statement {
    client: Client,
    statement: String,
    max_elapsed: Option<Duration>,
}

impl Statement {
    /// Sets the maximum total elapsed time on the server, including queueing.
    pub fn with_max_elapsed(mut self, duration: Duration) -> Self {
        self.max_elapsed = Some(duration);
        self
    }

    /// Submits the statement and returns a [`StatementHandle`] for the server-assigned ID.
    ///
    /// For an immediate chunked result, [`StatementHandle::snapshot`] returns `None` until
    /// [`StatementHandle::refresh`] or [`StatementHandle::wait`] fetches the chunks. If submission
    /// fails, [`Error::statement_id`] returns `None`. Reconcile possible effects before replaying
    /// a write unless [`Error::is_retryable`] returns `true`.
    pub async fn submit(self) -> Result<StatementHandle, Error> {
        if self.max_elapsed.is_some_and(|d| d.is_zero()) {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                ErrorOperation::SubmitStatement,
                "statement duration limits must be positive",
            ));
        }
        let Statement {
            client,
            statement,
            max_elapsed,
        } = self;

        let response = client
            .submit_statement(StatementRequest {
                statement,
                timeout_seconds: max_elapsed.map(|v| v.as_secs_f64()),
                format: "json",
            })
            .await?;

        let (statement_id, snapshot, pending_chunked) = match response {
            DecodedStatementResponse::Status(snapshot) => {
                (snapshot.statement_id().to_owned(), Some(snapshot), None)
            }
            DecodedStatementResponse::PendingChunked(manifest) => {
                (manifest.statement_id.clone(), None, Some(manifest))
            }
        };
        Ok(StatementHandle {
            client,
            statement_id,
            snapshot,
            pending_chunked,
            cancel_result: None,
        })
    }

    /// Submits the statement and waits for its [`ResultSet`].
    ///
    /// Dropping this future stops local polling without cancelling server
    /// execution. Use [`submit`](Self::submit) and [`StatementHandle::cancel`] to cancel a running
    /// statement. If submission fails, [`Error::statement_id`] returns `None`. Reconcile possible
    /// effects before replaying a write unless [`Error::is_retryable`] returns `true`. After
    /// submission, errors retain the server-assigned ID for recovery via
    /// [`Client::statement_handle`].
    pub async fn execute(self) -> Result<ResultSet, Error> {
        let mut handle = self
            .submit()
            .await
            .map_err(|error| error.with_operation(ErrorOperation::ExecuteStatement))?;
        handle.wait().await.map_err(|error| {
            error
                .with_operation(ErrorOperation::ExecuteStatement)
                .after_submission()
        })
    }

    pub(crate) fn new(client: Client, statement: String) -> Self {
        Self {
            client,
            statement,
            max_elapsed: None,
        }
    }
}

/// Handle to a submitted statement execution.
///
/// | Operation                                       | Method                       |
/// | ----------------------------------------------- | ---------------------------- |
/// | Read the last observed status without a request | [`snapshot`](Self::snapshot) |
/// | Fetch the current status                        | [`refresh`](Self::refresh)   |
/// | Wait for results                                | [`wait`](Self::wait)         |
/// | Request cancellation                            | [`cancel`](Self::cancel)     |
///
/// Full terminal snapshots (`Finished`, `Failed`, `Cancelled`) are cached locally, so
/// subsequent calls to [`refresh`](Self::refresh), [`wait`](Self::wait), or
/// [`cancel`](Self::cancel) return without another network request. A cancellation response
/// containing only the terminal outcome leaves the last full snapshot available through
/// [`snapshot`](Self::snapshot). Dropping a `refresh` or `wait`
/// future stops local waiting without cancelling execution on the server.
#[derive(Debug)]
pub struct StatementHandle {
    client: Client,
    statement_id: String,
    snapshot: Option<StatementStatus>,
    pending_chunked: Option<PendingChunkedFinished>,
    cancel_result: Option<StatementCancelResult>,
}

impl StatementHandle {
    /// Returns the statement ID.
    pub fn statement_id(&self) -> &str {
        &self.statement_id
    }

    /// Returns the most recently observed [`StatementStatus`], if any, without
    /// making a network request. An immediate chunked result has no snapshot until
    /// [`refresh`](Self::refresh) or [`wait`](Self::wait) fetches all chunks.
    pub fn snapshot(&self) -> Option<&StatementStatus> {
        self.snapshot.as_ref()
    }

    /// Fetches and caches the latest [`StatementStatus`], or returns the cached
    /// snapshot if already terminal. After a cancellation response containing only the
    /// outcome, this fetches the full snapshot from the server.
    pub async fn refresh(&mut self) -> Result<&StatementStatus, Error> {
        if self
            .snapshot
            .as_ref()
            .is_some_and(StatementStatus::is_terminated)
        {
            return Ok(self
                .snapshot
                .as_ref()
                .expect("terminal snapshot is present"));
        }

        let status = if let Some(manifest) = self.pending_chunked.as_ref() {
            self.client.hydrate_chunked_statement(manifest).await
        } else {
            self.client.fetch_statement(&self.statement_id).await
        }
        .map_err(|error| error.set_statement_id(self.statement_id.clone()))?;
        if status.is_terminated() {
            self.pending_chunked = None;
            self.cancel_result = None;
        }
        self.snapshot = Some(status);
        Ok(self.snapshot.as_ref().expect("status was just assigned"))
    }

    /// Polls until the statement reaches a terminal state and returns its [`ResultSet`].
    ///
    /// Returns [`ErrorKind::Cancelled`] without polling if cancellation was confirmed.
    /// If cancellation reported a finished or failed outcome without a full snapshot,
    /// fetches the full status for the result or failure details. Execution failures
    /// return an [`Error`] with
    /// [`Error::statement_details`]. Retry transient polling errors by calling
    /// `wait` again on this handle.
    pub async fn wait(&mut self) -> Result<ResultSet, Error> {
        const MIN_POLL_INTERVAL: Duration = Duration::from_millis(100);

        if !self
            .snapshot
            .as_ref()
            .is_some_and(StatementStatus::is_terminated)
            && self
                .cancel_result
                .as_ref()
                .is_some_and(|result| result.status == StatementCancelStatus::Cancelled)
        {
            return Err(Error::new(
                ErrorKind::Cancelled,
                ErrorOperation::WaitStatement,
                format!("statement {} was cancelled", self.statement_id),
            )
            .set_statement_id(self.statement_id.clone()));
        }

        loop {
            let started = Instant::now();
            self.refresh()
                .await
                .map_err(|error| error.with_operation(ErrorOperation::WaitStatement))?;

            if let Some(status) = self.snapshot.as_ref() {
                match status {
                    StatementStatus::Finished(finished) => return Ok(finished.result_set()),
                    StatementStatus::Failed(failed) => {
                        return Err(Error::new(
                            ErrorKind::from_statement_code(&failed.error.code),
                            ErrorOperation::WaitStatement,
                            failed.error.message.clone(),
                        )
                        .set_statement_id(self.statement_id.clone())
                        .set_statement_details(failed.error.clone()));
                    }
                    StatementStatus::Cancelled(cancelled) => {
                        return Err(Error::new(
                            ErrorKind::Cancelled,
                            ErrorOperation::WaitStatement,
                            format!("statement {} was cancelled", cancelled.statement_id),
                        )
                        .set_statement_id(self.statement_id.clone()));
                    }
                    StatementStatus::Pending(..) | StatementStatus::Running(..) => {
                        let remaining = MIN_POLL_INTERVAL.saturating_sub(started.elapsed());
                        if !remaining.is_zero() {
                            tokio::time::sleep(remaining).await;
                        }
                    }
                }
            }
        }
    }

    /// Requests cancellation and returns the terminal [`StatementCancelResult`].
    ///
    /// The result reports whether execution was cancelled, finished, or failed. A known
    /// terminal outcome is returned without a request. The cancel response contains only
    /// that outcome and leaves any existing snapshot unchanged, so
    /// [`refresh`](Self::refresh) or [`wait`](Self::wait) fetches the full snapshot when one
    /// is needed.
    pub async fn cancel(&mut self) -> Result<StatementCancelResult, Error> {
        let status = match &self.snapshot {
            Some(StatementStatus::Finished(_)) => Some(StatementCancelStatus::Finished),
            Some(StatementStatus::Failed(_)) => Some(StatementCancelStatus::Failed),
            Some(StatementStatus::Cancelled(_)) => Some(StatementCancelStatus::Cancelled),
            Some(StatementStatus::Pending(_) | StatementStatus::Running(_)) | None => None,
        };
        if let Some(status) = status {
            return Ok(StatementCancelResult {
                statement_id: self.statement_id.clone(),
                status,
            });
        }
        if self.pending_chunked.is_some() {
            return Ok(StatementCancelResult {
                statement_id: self.statement_id.clone(),
                status: StatementCancelStatus::Finished,
            });
        }
        if let Some(result) = &self.cancel_result {
            return Ok(result.clone());
        }
        let result = self
            .client
            .cancel_statement(&self.statement_id)
            .await
            .map_err(|error| error.set_statement_id(self.statement_id.clone()))?;
        self.cancel_result = Some(result.clone());
        Ok(result)
    }

    pub(crate) fn new(client: Client, statement_id: String) -> Self {
        Self {
            client,
            statement_id,
            snapshot: None,
            pending_chunked: None,
            cancel_result: None,
        }
    }
}
