# tokio-postgres

[tokio-postgres](https://docs.rs/tokio-postgres) is an async PostgreSQL client for Rust.

## Read-only transactions

Use `build_transaction().read_only(true)`:

```rust [main.rs]
let tx = client.build_transaction().read_only(true).start().await?;
// Sends: BEGIN READ ONLY
```

Halephant detects `BEGIN READ ONLY` and routes the transaction to a replica.

## Connection parameters

The `options` of a connection don't reach the PostgreSQL session. Configure session settings under the pool user
instead, as [Special cases](/guide/special-cases#guc) shows.

For connection-level read-only behavior, use a dedicated read-only user. See the
[read replica guide](/guide/read-replicas).
