# Control check policies

Before a tracked task runs its body, `@track` reads the stored revoke and the
schedule's pause, skip and maintenance-window state. `control_check_on_failure`
decides what happens when that read fails (the store is down or times out).
`demo.py` simulates the outage and runs one manual call and one beat-stamped
firing under the policy you pick.

| Policy | Manual call | Beat firing |
|---|---|---|
| `run` (default) | runs | runs |
| `skip_scheduled` | runs | recorded as `skipped`, body not run |
| `retry` | requeued after `control_check_retry_seconds`, up to `control_check_max_retries`, then runs | same |

## Run it

From this directory, with celery-manager installed:

```shell
python demo.py run
python demo.py skip_scheduled
python demo.py retry
```

No broker is needed (`.apply()` runs the task in-process; under `retry` the
requeues also run in-process). Delete `control_check.db` between runs to start
from an empty history.

## What to look at

- Every policy logs `control check failed for task ... policy '...'` at
  WARNING. Alert on that line in your log pipeline.
- `skip_scheduled` returns `None` for the beat firing and stores it as
  `skipped`; the manual call still runs.
- `retry` shows `retries=2` in the body: two requeues, then it runs. The
  demo sets the delay to 0 and the limit to 2; the defaults are 30 seconds and
  20 retries. Under `retry`, the telemetry breaker opens after three failures
  (`telemetry writes paused`), so these runs are not stored (`stored runs: []`):
  the breaker treats the failed reads as a store outage. See the [telemetry budget example](../telemetry_budget/).
- `control_check_on_failure="skip"` still works but emits a
  `DeprecationWarning` and becomes `skip_scheduled`.

Reference: [When the check cannot be read](../../../docs/decorator.md#when-the-check-cannot-be-read).
