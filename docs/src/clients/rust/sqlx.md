# sqlx

[sqlx](https://github.com/launchbadge/sqlx) is a compile-time checked SQL toolkit for Rust.

## Read-only transactions

Start the transaction with `begin_with`:

```rust [main.rs]
let mut tx = pool.begin_with("BEGIN READ ONLY").await?;
```

Halephant detects `BEGIN READ ONLY` and routes the transaction to a replica.

Or use a dedicated read-only user configured in halephant:

```rust [main.rs]
let write_pool = PgPoolOptions::new()
    .connect("postgres://myapp:pw@halephant:6432/myapp")
    .await?;

let read_pool = PgPoolOptions::new()
    .connect("postgres://myapp_ro:pw@halephant:6432/myapp")
    .await?;
```

See the [read replica guide](/guide/read-replicas) for halephant configuration.
