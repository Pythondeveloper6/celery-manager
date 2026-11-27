---
title: Listener operations
---

# Listener operations

`celery-manager events` is the process that turns Celery's events into task
history. This page is the operator's view of it: which settings to size, how
to run two of them, how to probe it, and what to do for each health state.
How it works (batching, heartbeat rows, the lease protocol) is described under
[Events listener health](deployment.md#events-listener-health) and
[Running two listeners](deployment.md#running-two-listeners).

## What the listener runs

One listener process does more than capture events. With
`listener_lease_seconds` set, all of this runs only in the lease holder:

| Job | Setting | Default |
|---|---|---|
| Event capture, committed in batches | `event_batch_size`, `event_flush_ms` | 200 events, 250 ms |
| [Reconciler](production.md#reconciling-after-a-listener-gap) | `reconcile_interval_seconds` | 60 (`0` off) |
| Queue depth sampler | `queue_sample_interval_seconds` | 60 (`0` off) |
| Snapshot collector, with `inspect_source="snapshot"` | `inspect_snapshot_seconds` | 10 |
| [Housekeeping](retention.md) | `housekeeping_interval_seconds` | 3600 (`0` off) |
| Alert evaluation, with `--with-alerts` | `alert_interval_seconds` | 60 (not gated by the lease) |

Every process must build the same `CeleryManagerConfig` (same `db_url` and
`db_schema`), so pass the listener the same `--config module:attr` as the
dashboard and workers.

## Sizing

- **Batching.** The defaults suit most clusters. A listener killed with
  `SIGKILL` loses at most the buffered events, about `event_flush_ms` of them;
  the reconciler repairs those runs. Raise `event_batch_size` only if the
  database is the bottleneck at peak event rates; `event_batch_size=1`
  commits each event on its own, as before 0.3.0b3.
- **Lease.** The holder renews every third of `listener_lease_seconds`. When it
  stops cleanly it releases the lease at once; when it dies, a standby takes
  over after at most one lease period, and the events sent in between are not
  captured (the reconciler repairs those runs). 30 seconds is a sensible
  value: shorter means more renewal writes, longer means a longer gap after a
  crash. A holder that cannot reach the database stops capturing before its
  lease can expire, so two listeners never capture together for longer than
  one renewal interval.
- **How many.** Without a lease every listener captures every event (each
  write is an idempotent upsert, so this is safe, but the work doubles). With a
  lease, two listeners on different hosts are enough for availability.

## Probes

| Probe | Use it for | Notes |
|---|---|---|
| `--health-port 8081` | container liveness and readiness | empty `200` while an event arrived or the broker connection was confirmed in the last two minutes, otherwise `503`. Binds to `127.0.0.1`: add `--health-host 0.0.0.0` in a container, where the probe comes from outside the process's loopback |
| `--health-file /tmp/alive` | probes that can only look at files | touched on every heartbeat while healthy; probe on its age |
| `GET /api/health/listener` | dashboards and humans | the overall `state`, the `leader` and every instance under `instances` |
| `listener_stale` alert rule | paging | fires only for `stale` |
| `celery_manager_listener_*` metrics | trends | last-event age, failed events, lag |

A standby listener answers `200` on its health port: it is healthy, just not
capturing. Use `GET /api/health/listener` or the alert, not the port, to know
which instance leads.

## States and what to do

| State | Meaning | What to do |
|---|---|---|
| `healthy` | stored an event within the threshold (120 s) | nothing |
| `quiet` | connected, no events, and no worker seen online recently | nothing: an idle cluster or workers scaled to zero. A large `celery_manager_listener_last_event_age_seconds` with `quiet` is expected |
| `standby` | waiting for the lease | nothing, as long as another instance is `healthy` or `quiet` |
| `stale` | stopped writing its heartbeat, or connected but receiving nothing while workers are online | see below |
| `unknown` | no heartbeat has ever been written | start the listener, or check it points at the same database |

When the listener is `stale`:

1. **Is the process running?** If its heartbeat row is old, the process is
   gone or cannot reach the database. Its log says which: broker reconnects use
   exponential backoff up to `listener_reconnect_max_seconds`, and the process
   exits after `listener_max_consecutive_errors` store failures in a row.
2. **Are workers sending events?** A connected listener that receives nothing
   while workers are online usually means the workers run without `-E` (or
   `worker_send_task_events`), or were restarted without it.
   `celery-manager doctor --check-workers` reports it.
3. **Is it the right broker and vhost?** A listener on a different broker URL
   is connected and receives nothing.
4. Once fixed, the reconciler repairs the runs whose final event was missed;
   `celery-manager reconcile --once` does a pass straight away.

## Example

[`examples/features/listener_lease/`](https://github.com/Pythondeveloper6/celery-manager/tree/main/examples/features/listener_lease)
runs two listeners on one SQLite database without a broker, so you can watch
one hold the lease as `quiet`, the other wait as `standby`, and the standby
take over when the holder stops.
