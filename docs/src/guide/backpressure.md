# Backpressure and queueing

When every candidate node for a `(database, user, role)` is at its `max_connections`, halephant queues the checkout
instead of returning an immediate error. The client waits until capacity frees up or `checkout_timeout` expires.

## Checkout lifecycle

1. **Pop an idle connection** from a candidate node's pool if available.
2. **Open a new connection** if the node is below `max_connections`.
3. **Enqueue** on the shared `(database, role)` wait queue if every candidate is full.

Candidates are tried in least-connections order. A replica queue is shared across every replica node and every user
of the same database — a waiter that enqueued while replica A was full is served by replica B if B frees up first.

Each checkout has a single timeout budget (`checkout_timeout`). Spurious wakeups do not reset the clock. On shutdown,
all waiters are woken immediately so drain time stays bounded.

## Configuration

```toml [halephant.toml]
[server]
checkout_timeout = "30s"    # server-wide default

[cluster.main.pool.api]
checkout_timeout = "2s"     # per-pool override: fail fast for OLTP

[cluster.warehouse.pool.analytics]
checkout_timeout = "5m"     # per-pool override: patient analytics clients
```

## Statements without a client

`max_connections` limits the connections that halephant holds, not the statements that PostgreSQL runs. When a client
leaves in the middle of a statement, halephant closes the server connection, and the place goes to the next client.
Halephant sends no cancel request, so PostgreSQL can finish the statement, as it does for a direct connection. Until
then, PostgreSQL can run more statements than `max_connections`.

PostgreSQL 14 and later can end such a statement and roll its work back. The setting `client_connection_check_interval`
turns this check on. It is off by default, and you set it under the pool user:

```toml [halephant.toml]
[cluster.main.pool.myapp.user.myapp.parameters]
options = { client_connection_check_interval = "10s" }
```

One kind of statement keeps its place: a statement that a driver sends through the extended query protocol in
transaction mode, outside a transaction. Halephant holds the server connection until that statement ends, so the limit
holds, and the check has no effect.

## Diagnosing contention

**Queue state:** `GET /admin/queues` returns non-empty queues with depth and oldest wait duration.

**Waiting clients:** `GET /admin/clients` — look for `"state": "waiting"` and the `waiting_for` field.

**Metrics:**

| Metric | What it means |
|---|---|
| `halephant.client.connections{state="waiting"}` | Clients currently blocked. Sustained `> 0` means regular queueing. |
| `halephant.client.queue_depth` | Per-queue depth by `(database, user, role)`. |
| `halephant.client.wait_duration` | Time clients spent blocked (seconds). Only recorded for checkouts that waited. |
| `db.client.connection.errors{error.type="checkout_timeout"}` | Checkout failures from exhausted budget. |
