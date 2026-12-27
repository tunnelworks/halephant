# JDBC

The [PostgreSQL JDBC driver](https://jdbc.postgresql.org/) (pgjdbc) has strong read-only transaction support.

## Read-only transactions

`Connection.setReadOnly(true)` controls read-only behavior. The SQL it sends depends on the `readOnlyMode` connection
property:

| readOnlyMode | autocommit=true | autocommit=false |
|---|---|---|
| `ignore` | No effect | No effect |
| `transaction` (default) | No effect | `BEGIN READ ONLY` |
| `always` | `SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY` | `BEGIN READ ONLY` |

Halephant detects `BEGIN READ ONLY` and routes the transaction to a replica. Keep the default `readOnlyMode` and turn
autocommit off:

```java [DataSource.java]
conn.setAutoCommit(false);
conn.setReadOnly(true);
// All subsequent transactions start with BEGIN READ ONLY.
```

Avoid `readOnlyMode=always`. In autocommit it sends a session setting, which doesn't route a statement to a replica.

## Connection pool integration

Most Java connection pools support a `readOnly` property per pool. You can set up two pools, one for reads and one for
writes. A dedicated read-only user routes every statement of the read pool to a replica, in autocommit as well:

```properties [hikari.properties]
# Write pool
write.jdbcUrl=jdbc:postgresql://halephant:6432/myapp
write.username=myapp

# Read pool
read.jdbcUrl=jdbc:postgresql://halephant:6432/myapp
read.username=myapp_ro
```

With a single user, set `read.autoCommit=false` and `read.readOnly=true` on the read pool instead. See the
[read replica guide](/guide/read-replicas) for halephant configuration.
