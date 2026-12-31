# Upgrade from 0.9 to 0.10

Update your dependency with `cargo add scopedb-client@0.10`. Applications upgrading from earlier versions should first follow [Upgrade from 0.8 to 0.9][migration-0.9].

## Trace SDK calls

In 0.9, enabling `fastrace/enable` in the application could activate statement spans and propagate the active trace through the `traceparent` header. In 0.10, the SDK leaves both tasks to the application. Applications using the default configuration need no changes.

To trace an operation, wrap the SDK call in an application span. To propagate its context, set `traceparent` with `reqwest::ClientBuilder::default_headers` and pass that HTTP client to `ClientBuilder::http_client`. Use this client only for that trace. Sharing it across traces would send the same parent on every request.
