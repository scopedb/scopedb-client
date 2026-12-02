# Upgrade from 0.5 to 0.6

Update your dependency with `cargo add scopedb-client@0.6`. Applications upgrading from earlier versions should first follow [Upgrade from 0.4 to 0.5][migration-0.5] and [Upgrade from 0.3 to 0.4][migration-0.4].

## Update statement identifiers, deadlines, and submission recovery

The server assigns each statement ID when accepting a submission. Client-supplied statement IDs and estimated execution limits are removed:

| In 0.5                                    | In 0.6                                                               |
| ----------------------------------------- | -------------------------------------------------------------------- |
| `statement.statement_id()`                | `handle.statement_id()` after `submit().await`                       |
| `statement.with_statement_id(id)`         | Removed; read the server-assigned ID from `StatementHandle`          |
| `statement.with_max_estimated(duration)`  | Removed; use `with_max_elapsed(Duration)` if a total deadline fits   |
| `error.statement_id()` on failed `submit` | `None`; reconcile side effects unless `error.is_retryable()` is true |

`Statement::with_max_elapsed(Duration)` sets the server's `timeout_seconds` deadline, covering queueing, preparation, and execution. Remove calls to `with_max_estimated()`, or replace them with `with_max_elapsed()` only when a total elapsed deadline matches your intent.

If `Statement::submit()` (or the submission step of `Statement::execute()` / `Client::query()`) fails before receiving a valid status snapshot, `Error::statement_id()` now returns `None`. Only validated HTTP 429 admission refusals report `Error::is_retryable() == true`; transport failures, timeouts, and HTTP 5xx responses leave acceptance uncertain and require reconciling possible effects before replaying a mutating statement.

Once submission succeeds, `StatementHandle::statement_id()` and any subsequent failure from `Statement::execute()`, `Client::query()`, `StatementHandle::refresh()`, `StatementHandle::wait()`, or `StatementHandle::cancel()` retain the server-assigned ID so you can inspect or resume waiting with `Client::statement_handle()`:

```rust,no_run
use std::time::Duration;

# async fn example(client: scopedb_client::Client) -> Result<(), scopedb_client::Error> {
match client
    .statement("SELECT 1 AS ready")
    .with_max_elapsed(Duration::from_secs(60))
    .execute()
    .await
{
    Ok(result) => println!("{:?}", result.into_objects()?),
    Err(error) => {
        if let Some(id) = error.statement_id() {
            let result = client.statement_handle(id).wait().await?;
            println!("{:?}", result.into_objects()?);
        } else {
            return Err(error);
        }
    }
}
# Ok(())
# }
```

See the [HTTP protocol][http-statements] and [`Error`][error-handling] for statement lifecycle and retry contracts.

## Update Catalog search index analyzers

`CatalogColumnIndex::analyzer` changes from `Option<String>` to `Option<CatalogSearchAnalyzer>`:

| In 0.5                                             | In 0.6                                                         |
| -------------------------------------------------- | -------------------------------------------------------------- |
| `analyzer: None` or `analyzer: Some("log".into())` | `analyzer: None`                                               |
| Raw JSON workarounds for custom regex patterns     | `analyzer: Some(CatalogSearchAnalyzer { patterns: vec![..] })` |

Leave `analyzer` as `None` to use the server's default tokenization patterns (and omit `analyzer` when applying the definition). Pass `Some(CatalogSearchAnalyzer { patterns })` to configure custom regular-expression tokenization patterns; an explicit empty `patterns` vector disables token extraction:

```rust
use scopedb_client::CatalogColumn;
use scopedb_client::CatalogColumnIndex;
use scopedb_client::CatalogSearchAnalyzer;
use scopedb_client::DataType;

let default_search = CatalogColumn {
    name: "message".to_string(),
    data_type: DataType::String,
    expression: None,
    comment: None,
    indexes: vec![CatalogColumnIndex {
        index_type: "search".to_string(),
        analyzer: None,
    }],
};

let custom_search = CatalogColumnIndex {
    index_type: "search".to_string(),
    analyzer: Some(CatalogSearchAnalyzer {
        patterns: vec![r"[A-Za-z0-9_]+".to_string(), r"req-[0-9]+".to_string()],
    }),
};
# let _ = (default_search, custom_search);
```

[migration-0.5]: migration-0.5.md
[migration-0.4]: migration-0.4.md
[error-handling]: errors.md
[http-statements]: http.md#statements
