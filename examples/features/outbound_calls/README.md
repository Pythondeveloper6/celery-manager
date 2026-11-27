# Outbound HTTP calls and LLM usage

`demo.py` instruments `requests` and `httpx` with
`celery_manager.contrib.http.instrument()`, runs one tracked task that calls a
local stand-in API six times (three `200`s, a `429`, a `500` and a `404`) and
records one LLM call, then reads everything back through the API.

## Run it

From this directory, with celery-manager, `requests` and `httpx` installed
(both are in the `dev` extra):

```shell
python demo.py
```

Nothing leaves the machine: the remote API is an `http.server` on a free
port of 127.0.0.1, and the task runs in-process with `.apply()`.

## What to look at

- `http clients patched: ['requests', 'httpx']`. `urllib3` and `aiohttp`
  are opt-in (`instrument(urllib3=True, aiohttp=True)`); `requests` already
  runs on urllib3, so enabling both records a `requests` call twice.
- `llm SDKs patched: []` unless the `anthropic` or `openai` SDK is installed;
  with one installed, its calls (streamed ones too) are recorded without code
  in the task. `record_llm_usage()` records a call yourself.
- `GET /api/analytics/external?hours=24` returns one row per target
  (`scheme://host:port` only, never the path or query): `calls: 6`,
  `errors: 3` (an exception or status 400 and above), `status_429: 1`,
  `error_rate`, total and longest time, p50/p95.
- The task detail's `external_calls` summary, and the LLM totals priced
  from `llm_prices` (1,200 input and 300 output tokens at 3 and 15 USD per
  million = 0.0081 USD).
- Calls are buffered per run and written with the run's outcome in one
  transaction (and every `external_calls_flush_seconds` for long runs). Past
  `external_calls_max_per_run` they are summed per target into one summary row.

Alert on these numbers with the `external_error_rate` and `external_latency`
rule kinds: see the [alert kinds example](../alert_kinds/).
Reference: [LLM usage and outbound calls](../../../docs/llm-usage.md) and
[Insights](../../../docs/insights.md).
