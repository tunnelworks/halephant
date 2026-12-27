# Django

[Django](https://www.djangoproject.com/) is a Python web framework with built-in ORM and database routing.

## Deploy Django behind halephant

Django works in transaction mode, the default of a pool. A request then holds a server connection only while a
transaction or a statement runs, so a few server connections serve many workers.

Give the pool its size, and set the session settings of the application under its user:

```toml [halephant.toml]
[cluster.main]
nodes = ["postgres:5432"]
admin_user = "halephant"

[cluster.main.pool.myapp]
max_connections = { primary = 20 }

[cluster.main.pool.myapp.user.myapp.parameters]
application_name = "myapp"
options = { timezone = "UTC" }
```

Match these settings in Django:

```python [settings.py]
TIME_ZONE = "UTC"

DATABASES = {
    "default": {
        "ENGINE": "django.db.backends.postgresql",
        "HOST": "halephant",
        "PORT": 6432,
        "NAME": "myapp",
        "USER": "myapp",
        "PASSWORD": "...",
        "CONN_MAX_AGE": 300,
        "CONN_HEALTH_CHECKS": True,
        "DISABLE_SERVER_SIDE_CURSORS": True,
        "OPTIONS": {"sslmode": "disable"},
    },
}
```

Each setting has a reason:

| Setting | Reason |
|---------|--------|
| `DISABLE_SERVER_SIDE_CURSORS` | `.iterator()` opens a cursor that outlives its transaction in autocommit. |
| `CONN_MAX_AGE` | An open connection to halephant is cheap and saves a login per request. Use `0` under ASGI. |
| `CONN_HEALTH_CHECKS` | Django replaces a connection that a restart of halephant closed. |
| `timezone` in the pool | Django changes the time zone of the session unless it matches `TIME_ZONE`. |
| `search_path` in the pool | Add one for tables outside `public`. One in `OPTIONS` doesn't reach the session. |
| No `pool` in `OPTIONS` | Halephant is the pool. A second one inside each process only holds connections open. |
| `sslmode` | Halephant doesn't support TLS yet. |

## Keep session state out of the application

In transaction mode, the next transaction runs on another server connection. Three habits of Django applications depend
on a session and need a replacement:

- **A `SET` in a `connection_created` receiver.** Set the value under the pool user instead, as `timezone` above.
- **`assume_role` in `OPTIONS`.** Set `role` in the `options` of the pool user instead.
- **Session-level advisory locks**, which some libraries take. The next section replaces them.

[Special cases](/guide/special-cases#session-state-in-transaction-mode) lists what else ends with a transaction.

## Take advisory locks

Take an advisory lock inside the transaction that it protects. PostgreSQL releases it at the end of that transaction:

```python [services.py]
from django.db import connection, transaction

with transaction.atomic():
    with connection.cursor() as cursor:
        cursor.execute("SELECT pg_advisory_xact_lock(%s)", [INVOICE_NUMBERS])
    create_invoice()
```

In transaction mode, a lock from `pg_advisory_lock` ends with its transaction as well. In autocommit, that transaction
is the locking statement itself, so the lock protects nothing.

## Run NetBox

[NetBox](https://netboxlabs.com/) takes session-level advisory locks to hand out the next free prefix, address, VLAN,
and AS number, and to schedule its jobs. In transaction mode, you keep these locks by holding each of them in a
transaction on a second database connection. This setup is tested with NetBox 4.7.8 and its official container image.

1. Give the locks a pool of their own. A request that holds a lock needs a second connection for its work, so a shared
   pool can run full of waiting requests:

   ```toml [halephant.toml]
   [cluster.main.pool.netbox]
   max_connections = { primary = 20 }

   [cluster.main.pool.netbox.user.netbox.parameters]
   options = { timezone = "UTC" }

   [cluster.main.pool.netbox_locks]
   database = "netbox"
   max_connections = { primary = 20 }

   [cluster.main.pool.netbox_locks.user.netbox.parameters]
   options = { timezone = "UTC" }
   ```

2. Set the environment of the container, because its defaults turn the pool of Django and server-side cursors on:

   ```sh [netbox.env]
   DB_HOST=halephant
   DB_PORT=6432
   DB_SSLMODE=disable
   DB_POOL=False
   DB_CONN_MAX_AGE=300
   DB_DISABLE_SERVER_SIDE_CURSORS=True
   ```

3. Mount this file as `/etc/netbox/config/extra.py`, in the web container and in each worker:

   ```python [extra.py]
   from contextlib import contextmanager

   import django_pg_utils
   from django.db import transaction
   from netbox.configuration.configuration import DATABASES

   DATABASES["default"]["CONN_HEALTH_CHECKS"] = True
   DATABASES["locks"] = {
       **DATABASES["default"],
       "ENGINE": "django.db.backends.postgresql",
       "NAME": "netbox_locks",
   }

   session_lock = django_pg_utils.advisory_lock


   @contextmanager
   def advisory_lock(lock_id, *, using=None, **options):
       with transaction.atomic(using="locks"), session_lock(lock_id, using="locks", **options) as acquired:
           yield acquired


   django_pg_utils.advisory_lock = advisory_lock
   ```

Keep three limits in mind:

- Leave `idle_in_transaction_session_timeout` and `transaction_timeout` unset for the lock pool. Either one ends a lock
  while its holder still works.
- Leave the `MAINTENANCE_MODE` of NetBox off. It makes the session read-only, which transaction mode doesn't carry.
- After an upgrade of NetBox, check that its code still imports `advisory_lock` from `django_pg_utils`.

## Read replica routing

Django routes reads and writes through its `DATABASE_ROUTERS` system. Point both connections at halephant with different
users:

```python [settings.py]
DATABASES = {
    "default": {
        "ENGINE": "django.db.backends.postgresql",
        "HOST": "halephant",
        "PORT": 6432,
        "NAME": "myapp",
        "USER": "myapp",
        "PASSWORD": "...",
        "OPTIONS": {"sslmode": "disable"},
        "DISABLE_SERVER_SIDE_CURSORS": True,
    },
    "replica": {
        "ENGINE": "django.db.backends.postgresql",
        "HOST": "halephant",
        "PORT": 6432,
        "NAME": "myapp",
        "USER": "myapp_ro",
        "PASSWORD": "...",
        "OPTIONS": {"sslmode": "disable"},
        "DISABLE_SERVER_SIDE_CURSORS": True,
    },
}
```

Define a router:

```python [routers.py]
class ReadReplicaRouter:
    def db_for_read(self, model, **hints):
        return "replica"

    def db_for_write(self, model, **hints):
        return "default"

    def allow_relation(self, obj1, obj2, **hints):
        return True

    def allow_migrate(self, db, app_label, model_name=None, **hints):
        return db == "default"
```

Register it in settings:

```python [settings.py]
DATABASE_ROUTERS = ["myapp.routers.ReadReplicaRouter"]
```

Django doesn't send `BEGIN READ ONLY` or any in-band read-only signal. The separate user approach lets halephant handle
routing transparently. See the [read replica guide](/guide/read-replicas) for halephant configuration.
