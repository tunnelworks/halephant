# Changelog

## 0.11.0

- Halephant passes each message on as its sender wrote it. Queries, parameters, results, and errors in an encoding such
  as `LATIN1` reach the other side unchanged. A text that is not valid UTF-8 used to end the connection.
- A message of a type that halephant does not know passes in both directions, and PostgreSQL answers it. It used to end
  the connection.
- PostgreSQL checks the parameters and the types of a statement, so a malformed message gets the error of PostgreSQL,
  and the session goes on. Halephant used to end the connection.
- Two prepared statements with the same bytes stay apart when their clients use a different `client_encoding`. The second
  one used to get the text of the first.
- In the listen mode `multiplex`, a `LISTEN` whose channel name is not valid UTF-8 draws an error.
- A statement takes up to 65,535 parameters, as on a direct connection. The limit used to be 32,767.
- Halephant applies the message limits of PostgreSQL: 10,000 bytes for a startup packet, 65,535 bytes during the login,
  and 1 GiB after it. A longer message ends the connection before its content arrives. Halephant used to collect up to
  4 GiB, also from a client without a login.
- An error that halephant raises itself carries the field `V`, which holds the severity in English for every locale.
- A log line about an unexpected message names its type and not its content. The key of a cancel request no longer
  appears in the log at the level `trace`.
- A client that connects while halephant shuts down gets "connection refused". It used to wait without an answer until
  the process ended.
- The log lines about accepted and closed clients have the target `halephant_core::serve` instead of `halephant`.

## 0.10.0

- A node keeps its role until its third failed probe in a row, and a single successful probe restores it. While a
  replica answered, one failed probe of the primary used to stop every write until the next probe.
- A cluster whose nodes all stay down loses its primary at the third failed probe. `/ready` then answers 503, and a
  login that needs the primary fails at once. Halephant used to keep the last known roles.
- Of two primaries, the one with the higher timeline serves, and on a tie the current primary stays. The other one
  serves nobody, and a warning names both. The last answer used to win, so the primary changed from probe to probe.
- An old primary does not take over from a newer one. When the newer one goes silent, the cluster has no primary until
  that node answers again, or until a node on the same or a higher timeline answers as a primary. To go back to the old
  primary, remove the newer node from `nodes` and reload. A restart of halephant forgets the timelines.
- `db.server.healthy` reports 0 for every node that serves nobody, so also for a second primary that still answers.
- A probe counts as failed unless the node answers whether it is in recovery. Any other answer used to make the node the
  primary.
- Each cluster probes at its own `topology.interval`, and a slow node delays no other cluster. All clusters used to
  share the shortest interval and to wait for each other.
- Halephant logs every change of a role, and a probe that times out appears as an error like every other failed probe.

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
