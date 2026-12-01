# Moving from Flower

celery-manager can replace Flower's dashboard; the scripts and Grafana JSON
data sources around Flower are usually what makes switching expensive. These
endpoints answer in Flower's shapes, so those keep working with only a
base-URL and credential change:

| Flower | celery-manager | Notes |
|---|---|---|
| `GET /api/tasks` | `GET /api/flower/tasks` | `{task_id: task}`; `limit` (max 1000), `offset`, `before_id` (only runs with a smaller internal id: keyset paging that stays fast deep into history), `sort_by` (`name`, `state`, `received`, `started`, prefix `-` to reverse), `workername`, `taskname`, `state` (`SUCCESS`, `FAILURE`, `STARTED`, ...), `received_start` / `received_end` (ISO 8601 or Unix seconds). |
| `GET /api/task/info/<id>` | `GET /api/flower/task/info/<id>` | One task; 404 when unknown. |
| `GET /api/task/result/<id>` | `GET /api/flower/task/result/<id>` | `{"task-id", "state", "result"}` from the stored run (Flower asks the result backend). For a failed run `result` is the exception text and `traceback` is added. 404 when unknown. |
| `GET /api/workers?status=true` | `GET /api/flower/workers?status=true` | `{hostname: online}`; without `status`, the last observed state, active and processed counts. |
| `GET /api/queues/length` | `GET /api/flower/queues/length` | `{"active_queues": [{"name", "messages"}]}`. |
| `POST /api/task/revoke/<id>` | `POST /api/flower/task/revoke/<id>` | `terminate`, `signal` (`SIGKILL` needs admin, in any case and from any parameter source). Operator role; audited. |
| `POST /api/task/async-apply/<name>` | `POST /api/flower/task/async-apply/<name>` | Query, form, or JSON with `args`, `kwargs`, and `countdown`. Encode `args` and `kwargs` as JSON in query or form values. The dispatch allowlist applies. Returns `{"task-id", "state"}`. |
| `POST /api/worker/pool/grow/<name>` | `POST /api/flower/worker/pool/grow/<name>` | `n` (default 1). Operator role; audited. |
| `POST /api/worker/pool/shrink/<name>` | `POST /api/flower/worker/pool/shrink/<name>` | As grow. |
| `POST /api/task/rate-limit/<name>` | `POST /api/flower/task/rate-limit/<name>` | `ratelimit` (`10/s`, `10/m`, `100/h`; empty removes the limit), optional `workername` (all workers when left out). Operator role; audited. |
| `POST /api/task/timeout/<name>` | `POST /api/flower/task/timeout/<name>` | `soft` and/or `hard` (seconds, soft <= hard). Applied to every worker; `workername` is accepted and ignored. Operator role; audited. |
| `POST /api/worker/shutdown/<name>` | `POST /api/flower/worker/shutdown/<name>` | Admin role, as the native route; audited. Returns `{"message": "Shutting down!"}`. |

**Where write parameters come from.** As with Flower, `terminate`, `signal`,
`n`, `ratelimit`, `workername`, `soft` and `hard` can be sent in the query
string, as a form body (`application/x-www-form-urlencoded`) or as a JSON
object body:

```
POST /api/flower/task/revoke/<id>          body: terminate=true&signal=SIGTERM   (form, JSON or query)
POST /api/flower/worker/pool/grow/<name>   body: n=2
```

The query string wins over the body. A body that is neither a form nor a JSON
object is ignored, not refused. Multipart bodies are not read. Booleans accept
`true`/`false`, `1`/`0`, `yes`/`no` and `on`/`off`; a value that cannot be
read is `400` (Flower answers some of these with `500`). The request body size
limit applies as on every route.

Each is also under `/api/v1/flower/...`. Times are Unix seconds, as in Flower.
States map from celery-manager's statuses: `queued` → `PENDING`, `received` →
`RECEIVED`, `started` → `STARTED`, `succeeded` → `SUCCESS`, `failed` and
`interrupted` and `lost` → `FAILURE`, `retried` → `RETRY`, `revoked`,
`skipped` and `cancelled` → `REVOKED`. A cooperative cancel also writes
`REVOKED` to the task's own result backend, so Celery clients see the same
state as this map.

`result`, `exception`, `args`/`kwargs` and `traceback` follow
`result_view_role`, `exception_view_role`, `args_view_role` and
`traceback_view_role`: a role below one gets `null` (or the masked shape for
arguments). See [Redacting arguments](production.md#redacting-arguments-results-and-errors).

Differences to plan for:

- **Authentication.** Requests need a celery-manager session cookie, the
  host's bearer token, or an API token for scripts: an admin creates one with
  `POST /api/tokens` (`{"name", "role", "expires_at", "scopes"}`; `expires_at`
  is required; the token is returned once) and revokes it with
  `DELETE /api/tokens/<id>`. Send it as `Authorization: Bearer cmk_...`; its
  actions are audited as `token:<name>`. A token with scope `flower:read` can
  call the Flower read routes but not `task/revoke`, `task/async-apply` or the
  pool routes (those need `tasks:cancel`, `tasks:start`, `workers:control`).
  With `tenant_resolver` configured a token must carry a `tenant_id`. Flower's
  basic auth is not accepted.
- **History, not memory.** Data comes from celery-manager's database, so it
  survives restarts and is bounded by [retention](retention.md), not by Flower's
  in-memory task limit.
- **Other controls.** Flower's remaining endpoints (synchronous `apply`,
  `send-task`, `abort`, pool restart, autoscale, add and cancel consumer,
  `/api/task/types`) are not mirrored. Use the audited [REST API](rest-api.md)
  routes, which include `POST /api/workers/<name>/pool-restart` (admin; the
  worker needs `worker_pool_restarts = True`),
  `POST /api/workers/<name>/autoscale` (`{"max", "min"}`) and
  `POST /api/workers/<name>/queues/add` / `cancel` (`{"queue"}`).
- **Tenant mode.** With `tenant_resolver` configured these global views are
  refused (403), like every other global view.
- **Metrics.** celery-manager's own [`/metrics`](metrics.md) has different
  names, and ships a ready Grafana dashboard. With `metrics_flower_names=True`
  it also emits `flower_worker_online`,
  `flower_worker_number_of_currently_executing_tasks` and
  `flower_task_runtime_seconds_bucket`/`_sum`/`_count`, so existing Flower
  panels keep working ([Flower metric names](metrics.md#flower-metric-names)).
  Flower's event counters (`flower_events_total`) and prefetch metrics have no
  equivalent.
