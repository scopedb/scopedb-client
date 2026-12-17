# Upgrade from 0.8 to 0.9

Update your dependency with `cargo add scopedb-client@0.9`. Applications upgrading from earlier versions should first follow [Upgrade from 0.7 to 0.8][migration-0.8].

## Upgrade to Jiff 1

The SDK now depends on `jiff` `1.1` instead of `jiff` `0.2`. Public types that expose `jiff::Timestamp` and `jiff::SignedDuration` (`Value::Timestamp`, `Value::Interval`, `StatementStatus::created_at()`, and the `created_at` fields on statement status structs) now use `jiff` `1.x` types.

Update your application's `jiff` dependency to `1.x` (`cargo add jiff@1`) so timestamp and interval values interoperate with `scopedb-client` without type mismatches.
