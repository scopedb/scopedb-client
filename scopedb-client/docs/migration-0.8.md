# Upgrade from 0.7 to 0.8

Update your dependency with `cargo add scopedb-client@0.8`. Applications upgrading from earlier versions should first follow [Upgrade from 0.6 to 0.7](migration-0.7.md).

## Distinguish condition mismatches from conflicts

`ErrorKind::Conflict` now covers only HTTP `409 conflict`. A failed optimistic-concurrency precondition (HTTP `412 precondition_failed`, such as a stale catalog `expected_version` or `If-Match` value) is reported as the new `ErrorKind::ConditionNotMatch`, so callers can tell a retryable version mismatch apart from a server-side state conflict via `Error::kind()`:

| In 0.7                                                 | In 0.8                                                     |
| ------------------------------------------------------ | ---------------------------------------------------------- |
| `409` and `412` both map to `ErrorKind::Conflict`     | `409` maps to `ErrorKind::Conflict`                        |
|                                                      | `412` maps to `ErrorKind::ConditionNotMatch`               |

## Replace the removed Table drop helper

`Table::drop()` is removed. It relied on legacy `DROP TABLE` SQL statements, which modern ScopeDB servers disable by default. Delete the table through the catalog instead, opting in to the destructive operation explicitly:

```rust,no_run
# async fn example(table: scopedb_client::Table) -> Result<(), scopedb_client::Error> {
table
    .catalog()
    .delete(scopedb_client::CatalogOptions {
        allow_destructive: true,
        ..Default::default()
    })
    .await?;
# Ok(())
# }
```

## Require the modern error envelope

HTTP errors must use the modern `{"error": {"code", "message", "details?"}}` envelope. Legacy unwrapped error objects are no longer classified from their fields, and the per-row diagnostics carried by legacy append errors (`AppendRowError`, `AppendErrorDetails::row_errors`, `AppendErrorDetails::row_errors_truncated`) are removed. Read the server code, message, and structured details from the returned `Error` instead, and keep using `append_details().status` for the outcome certainty:

```rust,no_run
# async fn example(error: &scopedb_client::Error) {
println!("code: {:?}, message: {}", error.code(), error.message());
if let Some(details) = error.append_details() {
    println!("append outcome: {}", details.status);
}
# }
```

A response whose code does not match its HTTP status is treated as invalid: appends report an ambiguous outcome rather than a definite failure. Modern `401 unauthorized` and `403 forbidden` responses are accepted as definite rejections.

## Remove the log analyzer shorthand

`CatalogColumnIndex` deserialization no longer accepts the legacy `"analyzer": "log"` string. Omit `analyzer` (or pass `null`/`{}`) for the default analyzer, or pass an object with `patterns` for a custom search analyzer:

```rust,no_run
# async fn example() {
let index = scopedb_client::CatalogColumnIndex {
    index_type: "search".to_owned(),
    analyzer: Some(scopedb_client::CatalogSearchAnalyzer {
        patterns: vec!["[A-Za-z0-9_]+".to_owned()],
    }),
};
# let _ = index;
# }
```

Definitions saved with the string shorthand fail to decode; rewrite them in the object form before upgrading.

## Fetch full details after cancel

`StatementHandle::cancel()` no longer decodes a full terminal snapshot from the cancel response, because the server returns only the terminal outcome (`StatementCancelResult` with `statement_id` and `status`). If cancellation races with completion or failure, call `refresh()` or `wait()` afterwards to fetch the full `ResultSet` or execution failure:

```rust,no_run
# async fn example(mut handle: scopedb_client::StatementHandle) -> Result<(), scopedb_client::Error> {
let cancelled = handle.cancel().await?;
if cancelled.status != scopedb_client::StatementCancelStatus::Cancelled {
    let result = handle.wait().await?;
    println!("rows: {}", result.num_rows());
}
# Ok(())
# }
```
