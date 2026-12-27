# Changelog

## 0.9.0

- In transaction mode, a session `SET` ends with its transaction, and so do `SET ROLE`, `set_config`, and `PREPARE`. Use
  `SET LOCAL`, the `options` of the pool user, or a session-mode pool for a value that has to last.
- The client learns when a setting that PostgreSQL reports, such as `client_encoding`, ends with its transaction. A
  driver used to go on in the encoding of a `SET NAMES` that no longer held.
- A login reports the settings that hold now. It used to report the old ones after a reload of the server configuration.
- A reset between two clients restores the state after the login in both pool modes. It covers every setting, the role,
  the session authorization, and the statements that `PREPARE` creates. It used to cover the parameters of a plain `SET`
  only, so after a `pg_dump`, for example, the next client found an empty `search_path`.
- The `options` of a pool user, `role` included, apply to each client again, whatever the previous one set.
- Replies to one client no longer reach another. Halephant passes a server connection on when PostgreSQL has answered
  everything that the last client sent, and closes it otherwise.
- When a client leaves in the middle of its work, PostgreSQL acts as it does when a direct connection breaks. It rolls
  back an open transaction and a batch without its `Sync`. Any other statement that already runs goes on, and its work
  is committed when it finishes. Halephant used to commit a batch without its `Sync`.
- The place of a client that left can come free while its statement still runs. Halephant sends no cancel request, so
  PostgreSQL can run more statements than `max_connections` until that statement ends. The guide on backpressure names
  the setting that ends it early.
- A reset that fails or takes longer than five seconds closes the connection, and a warning names the node, the
  database, and the user. A reset without an answer used to hold a place in the pool for good.
- The pool closes an idle connection that the server ended or wrote to, at the checkout as well. The next client used to
  receive the error, for example after a restart of PostgreSQL.
- A custom setting such as `SET app.tenant = 'x'` no longer costs the connection.
- Halephant forwards `RESET ALL` and each `SET` or `RESET` of `default_transaction_read_only` to a replica, where
  PostgreSQL itself refuses to write. It used to reject those that end the read-only default.

## 0.8.1

- A notice during the startup of a server connection no longer fails the connect. PostgreSQL sends one when the password
  of a role expires soon, for example, or when a database has a collation version mismatch. Halephant logs the notice at
  the level `debug`.
- `db.query.summary` holds only the leading keyword of a statement, for example `SELECT`, in every `query_text` mode. It
  used to hold the first 120 bytes of the query, with literal values.
- A topology probe fails at once when the server closes the connection before it answers. It used to keep the CPU busy
  until `topology.timeout`.
- When the operating system refuses `TCP_NODELAY` for a client connection, halephant logs the client address and closes
  that connection. The failure used to end the process.
