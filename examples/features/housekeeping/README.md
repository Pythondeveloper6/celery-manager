# Housekeeping and side-table retention

`demo.py` seeds old and recent rows in the side tables and runs one
housekeeping pass, the same function the hourly thread of
`celery-manager events` calls.

| Setting | Here | Deletes |
|---|---|---|
| `housekeeping_interval_seconds` | 3600 (default; `0` turns the thread off) | how often the pass runs |
| `schedule_firing_retention_days` | 14 (default) | beat firings older than that |
| `external_call_retention_days` | 7 (default 30) | outbound call rows older than that |
| `revoke_retention_hours` | 48 (default) | sets each durable revoke's expiry; the pass deletes expired ones |
| (always) | | attempt rows whose run no longer exists |

## Run it

From this directory, with celery-manager installed:

```shell
python demo.py
celery-manager doctor --config demo:config
```

## What to look at

- The first pass prints
  `{'revokes_deleted': 1, 'firings_deleted': 2, 'external_calls_deleted': 2, 'attempts_deleted': 1}`:
  the 30-day-old firings and calls, the expired revoke and the orphaned
  attempt. The rows from an hour ago stay. The second pass deletes nothing.
- `doctor` reports the remaining row counts of these tables and the age of the
  last prune (`History rows: ... last prune: never`).
- With `listener_lease_seconds` set, only the lease holder runs housekeeping
  (see the [listener example](../listener_lease/)).

Housekeeping does not replace the `task_runs` retention rules and
`celery-manager prune`; see [Data retention](../../../docs/retention.md).
