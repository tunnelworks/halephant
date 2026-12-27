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
ends with that transaction, and PostgreSQL reports no error for it:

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

`pg_dump` and `pg_restore` change the settings of their session and hold it for the whole run. Connect them to
PostgreSQL directly instead of through halephant.
