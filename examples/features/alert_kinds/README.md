# Alert kinds: `retry_rate`, `external_error_rate`, `external_latency`

`demo.py` seeds the history these rule kinds read, creates one rule of each
through `POST /api/alerts/rules`, and runs the evaluator once with a stand-in
webhook sender that prints each message instead of posting it.

| Kind | Target | Fires when (parameters used here) |
|---|---|---|
| `retry_rate` | task glob (`billing.*`) | retried attempts / finished runs in `window_minutes` (15) exceeds `threshold` (0.2), with at least `min_runs` (10) runs; one incident per task |
| `external_error_rate` | call-target glob (`https://*.example.test`) | failed calls (an exception or status 400 and above) / calls exceeds `threshold` (0.1), with at least `min_calls` (20); one incident per target |
| `external_latency` | call-target glob | p95 duration of the stored calls exceeds `p95_ms` (2000), with at least `min_calls` (20) |

The outbound call rows come from `celery_manager.contrib.http` (see the
[outbound calls example](../outbound_calls/)); here they are inserted directly.

## Run it

From this directory, with celery-manager and `httpx` installed:

```shell
python demo.py
celery-manager alerts --config demo:config --once
```

No broker is needed: these three kinds read only the database.

## What to look at

- Three `firing` messages: `billing.charge` at a retry rate of 0.33 (4 of 12),
  `https://payments.example.test` at 20% errors (6 of 30), and a p95 of
  2600 ms. Each links under `dashboard_url`.
- The rule list shows `state=firing` and the `firing_keys`.
- `alerts --once` afterwards sends nothing: one incident, one message, until
  it resolves. Run `python demo.py` again after 15 minutes and the seeded
  rows have left the window; the next check resolves the incidents (the
  `ops webhook` channel points at `hooks.example.test`, so a real delivery
  attempt fails and is recorded on the channel).
- With fewer than `min_runs` / `min_calls` in the window a rule is
  *unknown* (`last_check_error` says why), never a recovery.
- `retry_rate` also feeds the metric `celery_manager_task_retries_window{task}`
  and the retried count on the Insights task table.

Reference: [Alerts](../../../docs/alerts.md#production-rule-kinds-03).
