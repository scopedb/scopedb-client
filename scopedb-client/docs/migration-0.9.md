# Upgrade from 0.8 to 0.9

Update your dependency with `cargo add scopedb-client@0.9`. Applications upgrading from earlier versions should first follow [Upgrade from 0.7 to 0.8][migration-0.8].

## Upgrade to Jiff 1

The SDK now depends on `jiff` `1.1` instead of `jiff` `0.2`. Public types that expose `jiff::Timestamp` and `jiff::SignedDuration` (`Value::Timestamp`, `Value::Interval`, `StatementStatus::created_at()`, and the `created_at` fields on statement status structs) now use `jiff` `1.x` types.

Update your application's `jiff` dependency to `1.x` (`cargo add jiff@1`) so timestamp and interval values interoperate with `scopedb-client` without type mismatches.

## Preserve arbitrary-precision JSON numbers

In 0.8, `scopedb-client` enabled `serde_json/arbitrary_precision` for applications sharing its `serde_json` dependency. In 0.9, the application chooses whether to enable this feature.

By default, raw Catalog definitions and `Error::details()` preserve integers in the `i64` and `u64` ranges. Larger integers and decimals can round to `f64`, and numbers outside the finite `f64` range can fail to decode. This also affects fields you leave untouched when reading and applying a raw Catalog definition.

To keep the 0.8 behavior, run `cargo add serde_json@1 --features arbitrary_precision` in your application.
