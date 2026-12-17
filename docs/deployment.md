# Deployment

celery-manager is several small processes that share one database and one
configuration. This page is the checklist; the details live in the pages it
links to.

`celery-manager serve` takes `--config` (required, an import path such as
`myproject.cm:config`), `--host` (default `127.0.0.1`), `--port` (default
`8000`) and `--root-path` (URL prefix when served behind a proxy path):

```bash
celery-manager serve --config myproject.cm:config --host 0.0.0.0 --port 8000
```

To run it under your own ASGI server, `celery_manager.api.app.create_asgi_app`
returns just the app:

```python
# myproject/asgi.py -- uvicorn myproject.asgi:factory --factory
from celery_manager.api.app import create_asgi_app
from myproject.cm import config


def factory():
    return create_asgi_app(config)
```

## Process layout

| Process | Command | Count |
|---|---|---|
| Dashboard and API | `celery-manager serve --config module:attr` (needs `celery-manager[standalone]`), `uvicorn your_module:app`, or mounted in your ASGI/WSGI app | one or more |
| Celery worker | `celery -A your_module worker -E` | as many as you need |
| Beat | `celery -A your_module beat -S celery_manager.beat:Scheduler` | exactly one |
| Events listener | `celery-manager events --celery-app your_module:app --db-url ...` | one |
| Migrate (deploy step) | `celery-manager migrate --db-url ...` | once per release |

### Events listener health

The listener reconnects to the broker with exponential backoff
(`listener_reconnect_max_seconds`), skips an event it cannot store (logging
only its type and task id) and exits after `listener_max_consecutive_errors`
failures in a row. `SIGTERM` stops capture, writes a last heartbeat and exits 0.

Events are buffered and committed together: once `event_batch_size` (200)
are waiting or the oldest has waited `event_flush_ms` (250). A batch that
fails is retried one event at a time, so one bad event costs only itself.
`SIGTERM`, a dropped broker connection and a lost lease all flush the buffer
first. A listener killed with `SIGKILL` loses at most the buffered events (a
quarter of a second by default); the reconciler repairs those runs. Set
`event_batch_size=1` or `event_flush_ms=0` to commit each event on its own. A
worker heartbeat is written only when the worker's state or minute changed, so
`worker_states.last_seen_at` moves about once a minute per worker.

Every 15 seconds each listener writes its own heartbeat row
(`listener_heartbeat:<instance id>`: last event time, last confirmed
connection, events processed and failed, reconnects, lag, leader). Rows not
written for a day are deleted. `GET /api/health/listener`, the
`listener_stale` alert and the `celery_manager_listener_*` metrics read them;
the legacy single `listener_heartbeat` row is still read for one release.
Per instance the state is:

| State | Meaning |
|---|---|
| `healthy` | Stored an event within `stale_seconds` (120). |
| `quiet` | Connected, no event, and no worker seen online recently: an idle cluster, workers scaled to zero. Not an alert. |
| `standby` | Waiting for the lease (see below); not capturing. |
| `stale` | Stopped writing its heartbeat, or connected but receiving nothing while workers are online. |

The response's `state` is the best capturing instance's; `instances` lists
every row and `leader` names the lease holder.

For a container probe that needs no credentials:

- `celery-manager events --health-file /tmp/alive` touches the file on every heartbeat while healthy; probe on its age.
- `celery-manager events --health-port 8081` answers every GET with an empty 200 while an event arrived or the connection was confirmed in the last two minutes (an idle cluster is healthy), or 503. It binds to `127.0.0.1`; in a container, where the probe comes from outside the process's loopback, add `--health-host 0.0.0.0`. It sends no data.

### Running two listeners

Without a lease every listener captures every event (each write is an
idempotent upsert, but the work doubles). Set `listener_lease_seconds` (for
example 30) and run two or more listeners: they share one lease row in
`app_settings`, taken with a conditional `UPDATE` against the database clock.
The holder captures and runs the queue sampler, the reconciler, the
snapshot collector and housekeeping; the others report `standby` and wait. When the holder
stops cleanly it releases the lease at once; when it dies, a standby takes over
after one lease period, and the events sent in between are lost (the
reconciler repairs those runs). A holder that cannot renew (the database is
unreachable) stops capturing before its lease can expire, so two instances
never capture for longer than one renewal interval. `--with-alerts` is not
gated: alert evaluators already coordinate through their own claims.

Every process must build the same `CeleryManagerConfig` (same `db_url`, same
`db_schema`). Only the dashboard process needs `secret_key`.

A complete Compose file with all of these, PostgreSQL and Redis is in
[`examples/docker/`](https://github.com/Pythondeveloper6/celery-manager/tree/main/examples/docker).
For a drop-in sidecar container driven purely by `CM_*` environment variables
(no Python config file required), see the root `Dockerfile` and
[`examples/docker/compose.sidecar.yaml`](https://github.com/Pythondeveloper6/celery-manager/blob/main/examples/docker/compose.sidecar.yaml):

```bash
celery-manager serve --host 0.0.0.0 --port 8000 --with-events --with-alerts
```

To try it locally against your own Celery app in one command (zero config):

```bash
celery-manager serve --app myproject.celery:app --with-events
```

To run every process on one machine with a single command (no Docker
Compose, just a Redis), see
[`examples/full_stack/`](https://github.com/Pythondeveloper6/celery-manager/tree/main/examples/full_stack).

### Mounted in a synchronous WSGI host

Each Workers or Queues refresh asks the broker and holds a request worker
while it waits. Set `inspect_source = "snapshot"`: the `celery-manager events`
process then stores the workers' replies and the queue listing every
`inspect_snapshot_seconds` (default 10), the pages read only the database and
show the snapshot's time, and no dashboard `GET` opens a broker connection.
The delayed-task list, unacknowledged messages, broker health, registered rate
limits and the Flower-shaped queue lengths are stored the same way, at three
times that interval, and answer with `snapshot: true` and `snapshot_at`. A source
that fails keeps its last snapshot. The one exception is queue message
browsing, which reads message bodies and always asks the broker (its answer
carries `"live": true`). Actions (shutdown, pool resize, purge) still go to the broker. The other
supported layout is a standalone `celery-manager serve` behind the same host
name, signed in through the OIDC flow.

`GET /livez` answers 200 without touching anything; `GET /readyz` answers 200
when the database replies within one second and 503 otherwise. Neither needs
credentials.

## Checklist

1. **Database.** Use PostgreSQL or MySQL for anything beyond a single machine.
   SQLite is for development and the demo.
2. **Migrations.** Run `celery-manager migrate` as a deploy step and start the
   long-running processes with `auto_migrate=False`. See
   [Schema and upgrades](configuration.md#schema-and-upgrades).
3. **Secrets.** Set a long random `secret_key` from your secret store. See
   [`secret_key` in production](configuration.md#secret_key-in-production).
4. **HTTPS.** Serve the dashboard over HTTPS and keep `cookie_secure=True`.
5. **Accounts.** There is no default account: run
   `celery-manager create-user admin --role admin --db-url ...`.
6. **Celery settings.** Enable task events (`worker_send_task_events`,
   `task_send_sent_event`). `celery-manager doctor` is a read-only preflight
   that reports what is missing.
7. **One beat.** Run exactly one beat with the celery-manager scheduler.
8. **Retention.** Set retention rules and run `celery-manager prune` on a
   schedule; see [Data retention](retention.md).
9. **Network.** Keep the dashboard on a private network or behind your
   identity-aware proxy; see [Security](security.md).

## Health and monitoring

Run `celery-manager doctor` after each deploy. For metrics and alerting, see
[Metrics](metrics.md), [Alerts](alerts.md) and [Beat liveness](beat-liveness.md).
Production specifics (external schedulers, OIDC, storage isolation) are in
[Production adoption](production.md).
