# Changelog

All significant changes to the ScopeDB Rust SDK are documented in this file.

## Unreleased

### Improvements

* Remove the SDK's dependency on `fastrace` and `fastrace-reqwest`. Applications that enabled `fastrace/enable` must create their own statement spans and supply `traceparent` explicitly to preserve tracing.

## v0.9.1 (2027-01-02)

### Bug Fixes

* Classify HTTP 413 `payload_too_large` as a rejected append. Reduce the batch size before resubmitting.

### Improvements

* Base retry decisions on the operation, HTTP status, and validated error code. Ignore the undocumented `retryable` response field and keep honoring `Retry-After`.

## v0.9.0 (2027-01-01)

### Breaking Changes

* Upgrade `jiff` from `0.2` to `1.1` across public timestamp and interval APIs (`Value::Timestamp`, `Value::Interval`, and `StatementStatus::created_at()`). See [Upgrade from 0.8 to 0.9](scopedb-client/docs/migration-0.9.md#upgrade-to-jiff-1).
* Stop enabling `serde_json/arbitrary_precision` for downstream applications. Enable it explicitly to preserve arbitrary-precision numbers in raw Catalog definitions and `Error::details()`. See [Upgrade from 0.8 to 0.9](scopedb-client/docs/migration-0.9.md#preserve-arbitrary-precision-json-numbers).

### Improvements

* Poll active statements in `StatementHandle::wait()` immediately after server long-polls instead of unconditionally backing off up to 1 second, while enforcing a 100 ms minimum interval when the server replies quickly.

## v0.8.0 (2026-12-09)

### Breaking Changes

* Split `ErrorKind::ConditionNotMatch` (HTTP `412 precondition_failed`) from `ErrorKind::Conflict` (HTTP `409 conflict`) so callers can distinguish optimistic-concurrency version mismatches from server-side state conflicts directly via `Error::kind()`. See [Upgrade from 0.7 to 0.8](scopedb-client/docs/migration-0.8.md#distinguish-condition-mismatches-from-conflicts).
* Remove `Table::drop()`, which relied on legacy `DROP TABLE` SQL statements disabled by default on modern ScopeDB servers. Use `table.catalog().delete(CatalogOptions { allow_destructive: true, ..Default::default() })` instead. See [Upgrade from 0.7 to 0.8](scopedb-client/docs/migration-0.8.md#replace-the-removed-table-drop-helper).
* Require the modern `{"error": {"code", "message", "details?"}}` HTTP error envelope and remove legacy `AppendRowError`, `AppendErrorDetails::row_errors`, and `AppendErrorDetails::row_errors_truncated`. See [Upgrade from 0.7 to 0.8](scopedb-client/docs/migration-0.8.md#require-the-modern-error-envelope).
* Remove legacy `"log"` string shorthand compatibility in `CatalogColumnIndex` deserialization; omit `analyzer` or pass `null`/`{}` for the default analyzer, or `{"patterns": [...]}` for custom patterns. See [Upgrade from 0.7 to 0.8](scopedb-client/docs/migration-0.8.md#remove-the-log-analyzer-shorthand).
* Remove legacy full-snapshot decoding from `StatementHandle::cancel()`; call `StatementHandle::refresh()` or `StatementHandle::wait()` after cancellation to fetch full terminal details. See [Upgrade from 0.7 to 0.8](scopedb-client/docs/migration-0.8.md#fetch-full-details-after-cancel).

### New Features

* Add defensively validated optional error views `Error::statement_timeout()` (`StatementTimeoutDetails`) and `Error::diagnostic_annotations()` (`DiagnosticAnnotation`), plus advisory `Error::is_transient()`.

### Improvements

* Record inner operations as `called` context when wrapping errors into an outer `ErrorOperation` (such as `ExecuteStatement` wrapping `WaitStatement`).
* Map statement `"forbidden"` execution errors to `ErrorKind::PermissionDenied` and remove legacy-only statement error code mappings.
* Stop sending the legacy `X-ScopeDB-Uncompressed-Content-Length` header on statement requests.

### Bug Fixes

* Respect server `Retry-After` as a floor in append retry backoff instead of clamping it down to `max_backoff`.
* Accept modern `401 unauthorized` and `403 forbidden` HTTP error responses instead of classifying `unauthorized` as `ErrorKind::InvalidResponse`.

## v0.7.0 (2026-12-09)

### Breaking Changes

* Change statement identifiers from `Uuid` to `String` (`&str` from `StatementStatus::statement_id()` and `StatementHandle::statement_id()`, `Option<&str>` from `Error::statement_id()`, `String` in the status structs). Keys restricted to selected tables identify statements as `<statement-uuid>.<ownership-tag>`, which are not UUIDs; treat the identifier as an opaque token and pass it back unchanged. `Client::statement_handle()` now takes `impl Into<String>`. See [Upgrade from 0.6 to 0.7](scopedb-client/docs/migration-0.7.md#read-statement-identifiers-as-strings).
* Change `StatementHandle::cancel()` to return `Result<StatementCancelResult, Error>` instead of `Result<StatementStatus, Error>`, adding `StatementCancelResult` and `StatementCancelStatus` (`Cancelled`, `Finished`, `Failed`). Servers returning only `{ statement_id, status }` leave the previous `StatementHandle::snapshot()` unchanged; `wait()` returns `ErrorKind::Cancelled` directly for `Cancelled` or fetches the full status for `Finished` or `Failed`, while `refresh()` fetches the full `StatementStatus` when needed. See [Upgrade from 0.6 to 0.7](scopedb-client/docs/migration-0.7.md#inspect-statement-cancellation-outcomes).
* Leave `StatementHandle::snapshot()` as `None` when `Statement::submit()` receives an immediate chunked result until `StatementHandle::refresh()` or `StatementHandle::wait()` fetches all chunks. Calling `cancel()` before fetching chunks resolves locally to `StatementCancelStatus::Finished` without a network request. See [Upgrade from 0.6 to 0.7](scopedb-client/docs/migration-0.7.md#handle-immediate-chunked-snapshots-after-submission).

### New Features

* Add `Table::stats()` to read a table's row count and compressed and uncompressed sizes in bytes.
* Support chunked statement result sets (`"delivery": "chunked"`), fetching chunks sequentially during `StatementHandle::refresh()` and `StatementHandle::wait()` while keeping inline delivery and synchronous `StatementStatusFinished::result_set()` access compatible across server versions.

### Improvements

* Include the Rust SDK version in the `X-ScopeDB-Client` header on every request.
* Stop sending the ignored `format=json` query parameter on statement requests; `POST /v1/statements` continues to send `"format": "json"` in the JSON request body.

## v0.6.0 (2026-12-02)

### Breaking Changes

* Remove `Statement::statement_id()`, `Statement::with_statement_id()`, and `Statement::with_max_estimated()`. The server assigns statement IDs on submission, so failed submissions leave `Error::statement_id()` as `None`; post-submission errors and `StatementHandle::statement_id()` retain the server-assigned ID. Replace estimated limits with `with_max_elapsed(Duration)` only when a total deadline is intended. See [Upgrade from 0.5 to 0.6](scopedb-client/docs/migration-0.6.md).
* Change `CatalogColumnIndex::analyzer` from `Option<String>` to `Option<CatalogSearchAnalyzer>`. Leave `analyzer` as `None` for the default search tokenization patterns, or set `CatalogSearchAnalyzer { patterns }` for custom regular-expression patterns. See [Upgrade from 0.5 to 0.6](scopedb-client/docs/migration-0.6.md#update-catalog-search-index-analyzers).

### Bug Fixes

* Send `with_max_elapsed()` as the supported `timeout_seconds` server deadline and pass `format=json` in the statement submission query string.
* Limit retryable statement submissions to validated HTTP 429 admission refusals, rejecting uncoded proxy responses and inconsistent modern error envelopes across HTTP endpoints.

## v0.5.2 (2026-11-24)

### Bug Fixes

* Update `cookie` to 0.18.3 in the workspace lockfile so source checkouts pass the dependency audit for [RUSTSEC-2026-0594](https://rustsec.org/advisories/RUSTSEC-2026-0594.html). This optional dependency is specific to the repository's development tooling.

## v0.5.1 (2026-11-23)

### Bug Fixes

* Require `url` 2.5.9 or later in the 2.x series so that upgrading the SDK also fixes the stack overflow in `Url::origin()` on nested `blob:` URLs. See [RUSTSEC-2026-0592](https://rustsec.org/advisories/RUSTSEC-2026-0592.html).

## v0.5.0 (2026-11-02)

### Breaking Changes

* Rename `CatalogSnapshot::etag` and `CatalogResult::etag` to `version`, and `CatalogOptions::if_match` to `expected_version`. Pass the opaque tenant catalog version unchanged to guard against concurrent catalog changes. See [Upgrade from 0.4 to 0.5](scopedb-client/docs/migration-0.5.md#inspect-catalog-mutation-outcomes).
* Replace `AppendState` with `AppendOutcome::{Succeeded, Failed, Ambiguous}`. Delivery reports use `Succeeded` and `Ambiguous` in place of `Ok` and `Unknown`. Use `retry_ambiguous()`, `ambiguous_rows`, and `ambiguous_batches` in append builders and reports. See [Upgrade from 0.4 to 0.5](scopedb-client/docs/migration-0.5.md#handle-table-append-confirmations-and-retries) for replacements and serialization compatibility.
* Limit default append retries to validated HTTP 429 admission refusals and treat all HTTP 5xx responses as ambiguous write outcomes. Handle failed batches as a whole. See [Upgrade from 0.4 to 0.5](scopedb-client/docs/migration-0.5.md#handle-table-append-confirmations-and-retries).
* Replace operation-specific `ErrorKind` variants with failure categories and a separate `ErrorOperation`. Use `is_retryable()` for the failed operation and inspect typed commit and progress data before replaying writes. Error construction, context mutation, and retry-state setters are internal; application-specific failures belong to application error types. See [Upgrade from 0.4 to 0.5](scopedb-client/docs/migration-0.5.md).
* `Error`, `AppendLastFailure`, `AppendStreamStats`, and `AppendBatchFailureEvent` no longer implement `UnwindSafe` or `RefUnwindSafe`. Review closures that capture these types across panic boundaries; see [Review panic boundaries](scopedb-client/docs/migration-0.5.md#review-panic-boundaries).

### New Features

* Expose `Error::catalog_outcome()` with `CatalogMutationOutcome` to distinguish known rejections from possibly committed mutations without parsing error codes. Gateway and timeout responses retain an unknown outcome even when they include a structured error code.
* Allocate a statement ID before submission and retain it on submission failures, including lost or malformed responses. Use `Client::statement_handle(error.statement_id().unwrap())` to inspect the existing execution; `with_statement_id()` can still supply an application-owned ID.
* Expose partial admission, finite-write reports, and failed delivery intervals through typed accessors on `Error`, preserving them when SDK operations compose through `?`. Failed stream barriers return a shared terminal report to concurrent waiters and classify unresolved rows as ambiguous.
* Add reusable `AppendWriter` instances through `Table::append_writer()` with bounded concurrent requests, existing append retry policies, per-request input ranges, and partial-failure reports including the unsubmitted input suffix. `AppendWriteReport` describes one write call and `AppendRequestResult` identifies each request within it.

### Improvements

* Confirm table appends from HTTP 200 responses with matching row counts, and derive definite failures from validated HTTP 4xx errors. Expose write outcomes through `AppendRowsResult::status` and `Error::append_details()`.
* Keep transient failures, retry exhaustion, and ambiguous delivery outcomes separate when deciding retries and circuit availability, and preserve raw server codes without synthesizing client-side codes.
* Preserve native result-cell parse errors through `std::error::Error::source()` while retaining row and column diagnostics.
* Make migration guides, HTTP protocol documentation, error-handling guidance, and packaged examples reachable from the generated API documentation.

## v0.4.2 (2026-10-27)

### Bug Fixes

* Upgrade zstd and Tokio to patched versions that address RustSec security advisories. Applications with existing lockfiles should also update `compression-codecs` to 0.4.46 or later to refresh the HTTP response decompression dependencies.

## v0.4.1 (2026-10-23)

### Improvements

* Shorten the API documentation landing page and consolidate the 0.3-to-0.4 upgrade steps, including Ingest migration, in one guide.

## v0.4.0 (2026-10-23)

The minimum supported Rust version remains 1.91.0, unchanged from v0.3.3.

### Breaking Changes

* Replace `with_exec_timeout` with `with_max_elapsed(Duration)`. Remove `with_max_parallelism`; the new `with_max_estimated(Duration)` limits estimated execution time, not parallelism.
* Replace paginated Catalog APIs and `Table::describe()` / `table_schema()` with complete declarative definitions and ETags through `client.catalog()` and `table.catalog().get()`. See [Upgrade from 0.3 to 0.4](scopedb-client/docs/migration-0.4.md) for field and type replacements.
* Remove `Client::insert`, `Client::ingest_stream`, and the transform Ingest types. Use table append APIs and shape rows in the producer; see [Replace Ingest with Append](scopedb-client/docs/migration-0.4.md#replace-ingest-with-append).
* Rename statement cached reads to `snapshot()` and network refreshes to `refresh()`. Replace fetch aliases and handle progress/result accessors with the snapshot or `wait()`. `cancel()` returns the complete `StatementStatus`; waiting on cancellation returns `ErrorKind::StatementCancelled`.
* Rename `AppendRowsResult::append_state` and `AppendErrorDetails::append_state` to `status`, retain the complete error in `AppendLastFailure::error`, and remove deprecated result and stream builder aliases. See [Upgrade from 0.3 to 0.4](scopedb-client/docs/migration-0.4.md) for replacements.
* Upgrade the re-exported reqwest API from 0.12 to 0.13. Custom HTTP clients must use reqwest 0.13 and disable redirects and transport retries to avoid replaying writes. The default HTTPS client uses platform certificate verification.

### New Features

* Add complete Catalog replacements and deletion with dry-run, conditional updates, views, computed columns, and explicit destructive-change authorization. Typed definitions reject unsupported fields; `raw()` preserves them and arbitrary-precision JSON numbers. Interrupted mutations report `catalog_commit_outcome_unknown` and require reconciliation before retrying.
* Bound Append and Catalog mutation HTTP requests with a configurable `write_timeout`, defaulting to 30 seconds through response-body reads. Streams can override it with `attempt_timeout`. Append timeouts expose `WriteErrorReason::Timeout` and an unknown outcome and are never replayed automatically.
* Add opt-in `.retry_unknown(true)` for transient Append outcomes that may already have committed. Retries can insert duplicates; unresolved earlier attempts remain unknown even if later attempts are rejected. The default still retries only temporary rejections, and explicit server retry refusal is honored.
* Preserve structured server error codes and details, including arbitrary-precision JSON numbers, and expose statement compute seconds in progress information.
* Add `PartialEq` for typed result values so applications can compare cells and rows directly. Encoded composite and binary values compare as strings; floats use Rust's usual equality rules.

### Bug Fixes

* Return `RecordTooLarge` instead of `BufferFull` when a `try_send` row exceeds the configured buffer capacity, so callers do not retry a permanently inadmissible row.
* Prevent `query()` and `execute()` from advertising a failed status read as permission to resubmit a statement. Errors retain `statement_id()` so callers can resume the existing execution. Ambiguous submission failures are not classified as retryable.
* Settle every admitted row before publishing stream shutdown completion, including after the waiting future is dropped. Keep partial delivery reports on Stop-mode failures and preserve original diagnostics through subsequent stream errors.
* Fully qualify table identifiers so database-only selectors target the same table through SQL, Catalog, and Append.
* Reject overflowing floating-point results and include row/column diagnostics in numeric conversion errors.
* Display binary results without re-encoding their hexadecimal representation.

### Improvements

* Reduce the default stream batch target from 8 MiB to 4 MiB. Direct table appends now use zstd compression and enforce the 8 MiB uncompressed body and 200,000-row limits before sending.
* Reject invalid endpoints, resource names, and oversized stream timer or channel settings before starting work. Disable redirects and transport retries on the SDK-owned HTTP client.

## v0.3.3 (2026-08-24)

### Improvements

* Pointed the crate repository metadata and packaged documentation links at the standalone `scopedb-client` repository. The public API and runtime behavior are unchanged.

## v0.3.2 (2026-08-22)

### Improvements

* `AppendStream` now caps each uncompressed NDJSON request at 8 MiB.

## v0.3.1 (2026-08-20)

### Improvements

* JSON request bodies and streaming table append batches now use zstd compression by default, and the default HTTP client transparently negotiates compressed responses. Direct caller-encoded table appends remain identity-encoded.

## v0.3.0 (2026-08-06)

### Breaking Changes

* Raised the minimum supported Rust version from 1.85.0 to 1.91.0 so fresh consumers can resolve the current dependency graph without an inherited lockfile.
* Renamed the synchronous `StatementHandle::status()` snapshot accessor to `last_status()` and use the asynchronous `status().await` operation for one remote status check. The previous synchronous name cannot remain as an alias because Rust does not support overloading it with the asynchronous operation.

### New Features

* Added an API-key client builder, `Client::query`, full table descriptions, lazy catalog iterators, and `StatementHandle::status` / `wait` application paths. The released `fetch_once` and `fetch` methods remain as deprecated aliases for `status` and `wait`.
* Added raw, typed-value, keyed-object, and first-row result conversions. Object conversion rejects duplicate output column names instead of silently dropping a value.
* Added streaming-write builder names centered on batches and buffering, plus a configurable `max_batch_rows` below the protocol ceiling. Existing builder names remain compatible deprecated aliases.

### Improvements

* Preserve HTTP status, request ID, `Retry-After`, and explicit server retry classification on errors while keeping server messages unchanged.
* Honor delta-seconds and HTTP-date `Retry-After` values for safe rejected-batch retries, capped by the configured maximum backoff.
* Return typed errors instead of panicking when result metadata and row shapes disagree, and reject repeated catalog page tokens.
* Included the Apache-2.0 license text in the published crate archive.
* Added the user guide to the crate root so docs.rs starts with installation, query, catalog, streaming-write, and error-handling paths.
* Reworked runnable examples around read-only discovery, direct append, asynchronous batching, bulk imports, and best-effort telemetry journeys.

## v0.2.2 (2026-08-05)

### Bug Fixes

* Removed `Client::health_check`, which targeted an internal liveness endpoint and could report non-success HTTP responses as healthy.
* Decode error messages from both direct and nested API error envelopes, including unknown-outcome append failures.

### Improvements

* Prefer `SCOPEDB_API_KEY` in examples while retaining `SCOPEDB_TOKEN` as a backward-compatible fallback, and mark authorization headers as sensitive.

## v0.2.1 (2026-08-05)

### Bug Fixes

* Re-exported the SDK's compatible reqwest version and corrected the installation guide so new consumers do not resolve an incompatible reqwest major.

## v0.2.0 (2026-08-05)

### Breaking Changes

* Replaced the `Connection` and Arrow record-batch API with the async `Client`, `Statement`, `StatementHandle`, and `Table` APIs.
* Replaced Arrow results with the SDK's typed JSON result and value model.
* Set the minimum supported Rust version to 1.85.0.

### New Features

* Added typed statement lifecycle, cancellation, and progress APIs.
* Added JSON ingest with transform support and a bounded asynchronous ingest stream.
* Added read-only REST catalog list and fetch APIs for databases, schemas, and tables.
* Added direct NDJSON table appends and a bounded, concurrent asynchronous append stream.
* Added strict and best-effort delivery policies, settlement reports, retry and unknown-outcome handling, circuit breaking, and local drop statistics.
* Added runnable examples for catalog discovery, direct appends, bulk writes, telemetry, and transform-oriented ingest.

### Improvements

* Preserved structured append rejection details and kept ambiguous commit outcomes distinct from safe-to-retry rejections.
* Added backpressure for queued rows and bytes, bounded HTTP concurrency, and delivery barriers for flushing and shutdown.

## v0.1.1 (2025-02-21)

### New Features

* Added Arrow record-batch insertion with a custom transform.

## v0.1.0 (2025-02-20)

### New Features

* Initial crates.io release.
