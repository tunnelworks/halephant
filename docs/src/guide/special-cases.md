# Special cases

Some special cases to keep in mind.

## GUC

Do not configure `options` (such as `-c search_path=...`) on the client side.
As of now halephant does not forward client startup parameters to the upstream,
because server connections are shared in transaction mode.

Configure `search_path` and other GUCs in the halephant TOML instead:

```toml [halephant.toml]
[cluster.main.pool.myapp.user.myapp.parameters]
options = { search_path = "myschema,public" }
```

## Session state in transaction mode

In transaction mode, a client keeps its server connection for a single transaction. State that belongs to the session
ends with that transaction, in most cases without an error:

- **Settings.** The value of a `SET`, a `SET ROLE`, or a `set_config` is gone before your next transaction. Use
  `SET LOCAL` inside the transaction that needs the value, or configure the setting [under the pool user](#guc). For a
  setting that PostgreSQL reports to its clients, such as `client_encoding`, halephant tells your driver the value that
  holds again.
- **Statements that `PREPARE` creates.** An `EXECUTE` in a later transaction fails. Statements that your driver prepares
  through the protocol stay available.
- **Session-level advisory locks.** `pg_advisory_lock` returns, and the lock is gone before your next statement. Take
  `pg_advisory_xact_lock` inside the transaction that needs the protection.
- **Cursors `WITH HOLD`.** The cursor closes at the end of its transaction. Read it to its end inside the transaction.
- **Temporary tables.** Create, fill, and read a temporary table inside a single transaction.

An application that depends on such state needs a session-mode pool:

```toml [halephant.toml]
[cluster.main.pool.myapp]
mode = "session"
```

## Backups

`pg_dump` and `pg_restore` change the settings of their session and depend on them for the whole run. Connect them to
PostgreSQL directly or through a session-mode pool, because in transaction mode those settings end with each
transaction.
