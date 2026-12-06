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

Store the identifier as an owned `String` and pass it back unchanged. Submission, refresh, cancellation, and resume already take the value the server returned:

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
