# Read replica load balancing

Halephant routes transactions to primary or replica nodes based on read-only signals from the client.

## How routing works

Halephant detects read-only intent through two mechanisms:

1. **Read-only user.** The user has only `replica` capacity, so all its traffic goes to a replica. This is the simplest
   and most reliable approach.
2. **Transaction begin.** The client sends `BEGIN READ ONLY` or `START TRANSACTION READ ONLY`, routing that single
   transaction to a replica.

::: info Note on SET
A `SET` statement never routes. `SET TRANSACTION READ ONLY` runs after `BEGIN`, when the transaction already has its
server. `SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY` and `SET default_transaction_read_only = on` end with
their own transaction in transaction mode, and the next one starts on a primary again. Use `BEGIN READ ONLY` or a
read-only user instead.
:::

## Separate users

The simplest approach is to configure two users per application, one for writes and one for reads:

```toml [halephant.toml]
[cluster.main.pool.myapp]
max_connections = { primary = 20, replica = 80 }

[cluster.main.pool.myapp.user.myapp.parameters]
application_name = "myapp"

[cluster.main.pool.myapp.user.myapp_ro]
alias = "myapp"
max_connections = { replica = 20 }

[cluster.main.pool.myapp.user.myapp_ro.parameters]
application_name = "myapp-ro"
```

`myapp_ro` has only `replica` capacity, so all its traffic routes to replicas. The `alias` field means it authenticates
and connects upstream as `myapp`, so you need no extra PostgreSQL role.

## Read-only transactions

If your application uses a single database user, many drivers support read-only transactions by sending
`BEGIN READ ONLY`. Halephant detects this and routes the transaction to a replica automatically.

See the [client pages](/clients/python/psycopg) for framework-specific setup instructions.

## Read-write override protection

Once a transaction is routed to a replica, halephant rejects attempts to switch to read-write mode with a clear error
instead of letting the statement reach the replica. Intercepted statements:

| Statement | Context |
|-----------|---------|
| `SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE` | Session routed to replica |
| `SET TRANSACTION READ WRITE` | Inside a read-only transaction |
| `BEGIN READ WRITE` | Session default is read-only |

Every other statement reaches the replica, where PostgreSQL itself refuses to write. Connections on the primary are not
affected.

## Role changes and failover

Halephant probes each node for its role, at the [interval](/guide/configuration#cluster-name-topology) of its cluster.
Four rules decide what a probe changes:

- **An answer takes effect at once.** After a promotion, the next probe moves new transactions to the new primary.
- **The third failed probe in a row takes the role of a node away.** Until then, the node keeps its role, and new
  connections to it fail while it is down. With the default settings, a node that refuses connections loses its role
  within 15 seconds, and a silent node within 24 seconds.
- **Of two primaries, the one with the higher timeline serves.** A promotion raises the timeline, so the new primary
  wins against an old one that still runs. On a tie, the current primary stays. The other node serves nobody, and
  halephant logs a warning that names both.
- **An old primary does not take over from a newer one.** Halephant keeps the timeline of a primary that goes silent.
  The cluster has no primary until that node answers again, or until a node on the same or a higher timeline does.

When the role of a node changes, halephant closes its idle connections. A transaction in progress keeps its connection,
and so does a client in session mode.

The admin API lists a node without a role as `unreachable`, and the `db.server.healthy` metric reports `0` for it. This
also applies to a second primary that still answers.

To go back to an old primary and accept the loss of the later writes, remove the newer node from `nodes` and
[reload](/guide/configuration#hot-reload) the configuration. A restart of halephant forgets the timelines, so stop an
old primary after each failover.
