# Upgrade from 0.6 to 0.7

Update your dependency with `cargo add scopedb-client@0.7`. Applications upgrading from earlier versions should first follow [Upgrade from 0.5 to 0.6][migration-0.6] and [Upgrade from 0.4 to 0.5][migration-0.5].

## Read statement identifiers as strings

Statement identifiers are opaque strings instead of UUIDs. The server still assigns a UUID to each statement, but an API key restricted to selected tables returns `<statement-uuid>.<ownership-tag>` so that the proxy can verify the statement belongs to the key. A UUID-typed identifier rejects that value while decoding the status response, so every statement call fails, including submission.

| In 0.6                                    | In 0.7                                            |
| ----------------------------------------- | ------------------------------------------------- |
| `StatementStatus::statement_id() -> Uuid` | `&str`                                            |
| `StatementHandle::statement_id() -> Uuid` | `&str`                                            |
| `Client::statement_handle(id: Uuid)`      | `Client::statement_handle(id: impl Into<String>)` |
| `Error::statement_id() -> Option<Uuid>`   | `Option<&str>`                                    |
| `statement_id: Uuid` status fields        | `statement_id: String`                            |

Store the identifier as an owned `String` and pass it back unchanged. Submission returns it, and refresh, cancellation, and resume take it back unchanged:

```rust,no_run
# async fn example(client: scopedb_client::Client) -> Result<(), scopedb_client::Error> {
let handle = client.statement("SELECT 1 AS ready").submit().await?;
let statement_id = handle.statement_id().to_owned();

let result = client.statement_handle(statement_id).wait().await?;
println!("{}", result.num_rows());
# Ok(())
# }
```

Recovering from a failed query keeps working with the new type, because `Error::statement_id()` borrows the identifier instead of copying it:

```rust,no_run
# async fn example(client: scopedb_client::Client) -> Result<(), scopedb_client::Error> {
if let Err(error) = client.query("SELECT 1 AS ready").await {
    if let Some(id) = error.statement_id() {
        return client.statement_handle(id).wait().await.map(|_| ());
    }
    return Err(error);
}
# Ok(())
# }
```

Code that parsed the identifier to inspect or log parts of it should key on the string instead. If you must recover the server-assigned UUID, split on the first `.` and parse that part; a restricted key still presents only its own statements, so an identifier accepted by `Client::statement_handle` always belongs to the key that created it.

See the [HTTP protocol][http-statements] and [`Error`][error-handling] for statement lifecycle and recovery contracts.

## Inspect statement cancellation outcomes

`StatementHandle::cancel()` returns [`StatementCancelResult`] instead of [`StatementStatus`]:

| In 0.6                                         | In 0.7                                                      |
| ---------------------------------------------- | ----------------------------------------------------------- |
| `handle.cancel().await?` -> `StatementStatus`  | `handle.cancel().await?` -> `StatementCancelResult`         |
| Match `StatementStatus` variants after cancel  | Match `cancel.status` (`StatementCancelStatus`)             |
| `handle.snapshot()` replaced by cancel payload | Preserved unless the server returns a full terminal snapshot |

When the server responds with only `{ statement_id, status }`, `cancel()` caches the [`StatementCancelResult`] without clearing `handle.snapshot()`. Calling `handle.wait().await` then returns `ErrorKind::Cancelled` without an extra request for `StatementCancelStatus::Cancelled`, or fetches `GET /v1/statements/{statement_id}` to retrieve the [`ResultSet`] or execution failure for `Finished` or `Failed`; `handle.refresh().await` always fetches the full [`StatementStatus`] when a terminal snapshot has not been loaded yet:

```rust,no_run
use scopedb_client::StatementCancelStatus;

# async fn example(client: scopedb_client::Client) -> Result<(), scopedb_client::Error> {
let mut handle = client.statement("SELECT 1 AS ready").submit().await?;
let cancel = handle.cancel().await?;
match cancel.status {
    StatementCancelStatus::Cancelled => println!("cancelled {}", cancel.statement_id),
    StatementCancelStatus::Finished => {
        let rows = handle.wait().await?;
        println!("finished with {} rows", rows.num_rows());
    }
    StatementCancelStatus::Failed => {
        let error = handle.wait().await.unwrap_err();
        println!("failed: {}", error.message());
    }
}
# Ok(())
# }
```

## Handle immediate chunked snapshots after submission

`Statement::submit()` remains admission-only even when the server finishes immediately with chunked result delivery (`"delivery": "chunked"`). In that case, `handle.snapshot()` returns `None` instead of fetching chunks during submission; call `handle.refresh().await?` or `handle.wait().await?` to download the chunks and populate `handle.snapshot()`:

```rust,no_run
# async fn example(client: scopedb_client::Client) -> Result<(), scopedb_client::Error> {
let mut handle = client.statement("SELECT id FROM events").submit().await?;
if handle.snapshot().is_none() {
    let status = handle.refresh().await?;
    println!("hydrated status: {}", status.statement_id());
}
let result = handle.wait().await?;
println!("rows: {}", result.num_rows());
# Ok(())
# }
```

Calling `handle.cancel().await?` while chunks are still unhydrated resolves locally to `StatementCancelStatus::Finished` without making a network request.

[`ResultSet`]: crate::ResultSet
[`StatementCancelResult`]: crate::StatementCancelResult
[`StatementStatus`]: crate::StatementStatus
