# Changelog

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
