# HTTP protocol

All requests identify the SDK and its crate version through `X-ScopeDB-Client: scopedb-client/<version>`. An optional API key is sent as a Bearer token.

## Declarative Catalog

```text
GET, PUT         /v1/catalog
GET, PUT, DELETE /v1/catalog/databases/{database}
GET, PUT, DELETE /v1/catalog/databases/{database}/schemas/{schema}
GET, PUT, DELETE /v1/catalog/databases/{database}/schemas/{schema}/tables/{table}
GET, PUT, DELETE /v1/catalog/databases/{database}/schemas/{schema}/views/{view}
```

Names occupy individual percent-encoded path segments. Empty names and dot segments are rejected before sending. `client.catalog()` selects the root; its `database`, `schema`, `table`, and `view` methods select subtrees. GET returns the complete definition and its opaque `ETag`, without pagination.

PUT replaces the selected subtree, including all its children. Omitted collections are empty and omitted optional fields are cleared. The definition's `name` must match the path. DELETE removes the selected resource. A mutation returns `before`, `after`, and `destructive`, with absent resources represented by JSON null, plus an `ETag` header.

`CatalogSnapshot::version` and `CatalogResult::version` contain the opaque tenant catalog version from the `ETag` response header. `CatalogOptions::expected_version` sends that token unchanged, including its quotes, in `If-Match`. The version covers the entire tenant catalog, so a change outside the selected resource can invalidate it. Data writes do not advance the catalog version.

`CatalogOptions` maps `dry_run` and `allow_destructive` to query parameters. A dry run validates and rolls back the changes; its version identifies the base catalog state. A committed mutation returns the resulting version, which stays the same when no catalog changes occur. The server checks `expected_version` atomically with the mutation. A stale condition returns HTTP 412 with code `precondition_failed`, exposed as `ErrorKind::ConditionNotMatch`; read the resource again and revise the change. Omitting `expected_version` applies the change without a version condition. Potentially destructive changes require explicit authorization.

Definitions include databases, schemas, tables, views, comments, computed-column `expression`, explicit column `indexes` (including `search` indexes with optional `CatalogSearchAnalyzer` `patterns`), partitioning, clustering, `distinct`, and `retention_days`. Storage is accepted on creation and omitted from exports.

Typed definitions reject unknown fields at every modeled level. Use `raw()` to retain them as `serde_json::Value`. If a definition contains numbers that require arbitrary precision, enable the `arbitrary_precision` feature of `serde_json` before reading and applying it. Otherwise a change to an unrelated field can round those numbers.

Mutations use the client's `write_timeout` and never retry automatically. `Error::catalog_outcome()` distinguishes a known `CatalogMutationOutcome::Rejected` from `Unknown`, which requires reading the current definition before replaying. Transport interruptions, malformed responses, and gateway or timeout responses leave the outcome unknown, even when an intermediary supplies an error code. Original server codes and diagnostics remain available; client-side uncertainty does not synthesize a server code. Reads, dry runs, and local validation failures have no mutation outcome.

## Table statistics

```text
GET /v1/catalog/databases/{database}/schemas/{schema}/tables/{table}/stats
```

`Table::stats()` reads the row count and storage sizes for the selected table. A successful HTTP 200 response contains all three counters.

```json
{ "num_rows": 42, "compressed_bytes": 512, "uncompressed_bytes": 2048 }
```

Each counter accepts a non-negative 64-bit signed integer or JSON null. The SDK returns zero for each null counter. A missing or invalid counter produces `ErrorKind::InvalidResponse`.

## Table ingest

```text
POST /v1/catalog/databases/{database}/schemas/{schema}/tables/{table}/ingest
Content-Type: application/x-ndjson
Content-Encoding: zstd
```

Each non-empty line is one row object matching an existing table. The SDK limits each uncompressed request to 8 MiB and 200,000 rows. The request is committed as a whole. A successful HTTP 200 response is:

```json
{ "num_rows_inserted": 2 }
```

The SDK verifies that `num_rows_inserted` matches the number of submitted rows and returns `AppendRowsResult` with `status: AppendOutcome::Succeeded`. An invalid response leaves the write outcome ambiguous.

HTTP 4xx and 5xx responses contain an `error` object with a string `code`, a diagnostic `message`, and optional `details`. For example, an HTTP 429 response is:

```json
{
  "error": {
    "code": "too_many_requests",
    "message": "ingest admission capacity exceeded"
  }
}
```

For a valid response, the HTTP status and `error.code` have the following correspondence. The SDK exposes them separately through `Error::http_status()` and `Error::code()`; `Error::kind()` provides the SDK failure category.

| HTTP status | `error.code`            | SDK `ErrorKind`     | SDK `AppendOutcome` | Default writer/stream retry  |
| ----------- | ----------------------- | ------------------- | ------------------- | ---------------------------- |
| 400         | `bad_request`           | `InvalidInput`      | `Failed`            | No                           |
| 401         | `unauthorized`          | `Unauthenticated`   | `Failed`            | No                           |
| 403         | `forbidden`             | `PermissionDenied`  | `Failed`            | No                           |
| 404         | `not_found`             | `NotFound`          | `Failed`            | No                           |
| 405         | `method_not_allowed`    | `InvalidInput`      | `Failed`            | No                           |
| 408         | `request_timeout`       | `Timeout`           | `Failed`            | No                           |
| 409         | `conflict`              | `Conflict`          | `Failed`            | No                           |
| 412         | `precondition_failed`   | `ConditionNotMatch` | `Failed`            | No                           |
| 413         | `payload_too_large`     | `InvalidInput`      | `Failed`            | No                           |
| 429         | `too_many_requests`     | `RateLimited`       | `Failed`            | Yes, within the retry budget |
| 500         | `internal_server_error` | `Internal`          | `Ambiguous`         | No                           |
| 503         | `service_unavailable`   | `Unavailable`       | `Ambiguous`         | No                           |

`Failed` means no rows in the request took effect or can take effect later; `Ambiguous` means they may have taken effect or may still take effect later. These are SDK recovery states, not response-body fields. HTTP 4xx establishes a definite failure and HTTP 5xx leaves the outcome ambiguous. In particular, the string `too_many_requests` alone does not establish a safe retry: it must accompany HTTP 429 in a valid error response. A known code paired with the wrong status is an invalid response. Unrecognized codes are preserved and follow the HTTP status guarantee when the response is otherwise valid. Codes defined only for statement execution results are not valid ingest HTTP error codes.

The ingest API does not return per-row results. A diagnostic `message` has no stable machine-readable format; handle a failed batch as a whole. Interrupted requests, malformed responses, and client-side timeouts have an ambiguous outcome. A received HTTP 408 error establishes a definite failure, whereas a client-side timeout does not.

Direct `Table::append` makes one attempt. `Table::append_writer` and `Table::append_stream` batch rows up to the SDK request limits and automatically retry validated HTTP 429 refusals. Opting into `.retry_ambiguous(true)` also retries transient ambiguous outcomes and can duplicate rows; client timeouts are never replayed automatically. A later definite failure leaves an earlier ambiguous attempt unresolved. See [Write rows][write-rows] and the [error-handling guide][error-handling] for finite-write reports, stream admission, and barrier settlement.

NDJSON input is limited to signed 64-bit integers, even for `uint` columns and nested JSON values. This input restriction does not apply to query results, whose `uint` cells support the full unsigned 64-bit range.

## Statements

```text
POST /v1/statements
GET  /v1/statements/{statement_id}
GET  /v1/statements/{statement_id}/chunks/{chunk_index}
POST /v1/statements/{statement_id}/cancel
```

A submission request is:

```json
{
  "statement": "SELECT 1",
  "timeout_seconds": 30,
  "format": "json"
}
```

The server assigns `statement_id` when accepting a submission and returns HTTP 202 for `pending` or `running` executions and HTTP 200 for terminal executions. `StatementHandle::statement_id()` and post-submission failures expose that server-assigned identifier through `Error::statement_id()` so callers can inspect or resume waiting on the execution with `Client::statement_handle()`. The identifier is opaque, so pass it back unchanged. Failed submissions before a snapshot is received leave `Error::statement_id()` as `None`; only validated HTTP 429 admission refusals are classified as retryable, while 5xx, timeouts, and interrupted responses leave acceptance uncertain. `with_max_elapsed(Duration)` sets the positive `timeout_seconds` deadline covering queueing, preparation, and execution; omitted values use server defaults.

`POST /v1/statements` and `GET /v1/statements/{statement_id}` return the full status family: `pending`, `running`, `finished`, `failed`, or `cancelled`. Each includes `statement_id`, `created_at`, and `progress` with `compute_seconds`. Finished responses contain `result_set`; failed responses contain `error: { code, message, details? }`. `POST /v1/statements/{statement_id}/cancel` returns HTTP 200 with only `{ "statement_id": "...", "status": "cancelled" | "finished" | "failed" }`.

`snapshot()` returns the cached full status, `refresh()` fetches the full status once, and `wait()` polls to a terminal state. `cancel()` requests cancellation and caches only the returned `StatementCancelResult`. If `cancel()` reports `StatementCancelStatus::Cancelled`, `wait()` returns `ErrorKind::Cancelled` without an extra status request, while `refresh()` still fetches the full `StatementStatus` if it has not been loaded yet. If `cancel()` reports `Finished` or `Failed` without a full snapshot, `refresh()` or `wait()` fetches `GET /v1/statements/{statement_id}` to retrieve the result set or failure details. Terminal snapshots are cached locally and do not trigger another request. Dropping a waiting future stops local polling without cancelling server execution.

The JSON result format encodes cells as strings or null, with field metadata providing their types. Finished `result_set` payloads use either inline delivery (`"delivery": "inline"` or omitted on older servers, carrying `rows`) or chunked delivery (`"delivery": "chunked"`, carrying a `chunks` manifest without `rows`). For chunked results, `refresh()` and `wait()` fetch each chunk sequentially via `GET /v1/statements/{statement_id}/chunks/{chunk_index}` (returning `{ "rows": [...] }`) and validate chunk row counts and column widths before exposing `StatementStatus::Finished`. `raw_rows()` preserves those wire cells. Use value or object conversions for typed values; duplicate field names are rejected by object conversion.

## Errors

All asynchronous SDK operations return the concrete `Error` type. Its `kind()` classifies the failure and `operation()` identifies the public operation. HTTP errors use `{ "error": { "code": "...", "message": "...", "details": ... } }`, with optional `details`. `Error::code()` and `details()` preserve server codes and structured details, while `http_status()`, `request_id()`, and `retry_after()` expose transport diagnostics. Failed statements additionally expose `statement_details()`, `statement_timeout()`, and `diagnostic_annotations()`; append failures expose `append_details()`.

After append retries, raw server details and HTTP diagnostics describe the last failed attempt, while `append_details().status` retains `AppendOutcome::Ambiguous` if any attempt had an ambiguous outcome. See the [error-handling guide][error-handling] for partial-progress accessors, `is_retryable()`, and the diagnostic source chain, and [Upgrade from 0.8 to 0.9][migration-0.9], [Upgrade from 0.7 to 0.8][migration-0.8], [Upgrade from 0.6 to 0.7][migration-0.7], [Upgrade from 0.5 to 0.6][migration-0.6], [Upgrade from 0.4 to 0.5][migration-0.5], or [Upgrade from 0.3 to 0.4][migration-0.4] for version upgrades.

[write-rows]: ../README.md#write-rows
[error-handling]: errors.md
[migration-0.9]: migration-0.9.md
[migration-0.8]: migration-0.8.md
[migration-0.7]: migration-0.7.md
[migration-0.6]: migration-0.6.md
[migration-0.5]: migration-0.5.md
[migration-0.4]: migration-0.4.md
