# Flower-shaped routes: form and JSON bodies

Scripts written against Flower's API keep working against `/api/flower/...`.
Write parameters (`terminate`, `signal`, `n`, `ratelimit`, `soft`, `hard`, ...)
are read the way Flower reads them: from the query string, a form body
(`application/x-www-form-urlencoded`) or a JSON object body. The query string
wins; any other body is ignored. `demo.py` revokes five runs through
`POST /api/flower/task/revoke/{id}` with each kind of request.

## Run it

From this directory, with celery-manager and `httpx` installed:

```shell
python demo.py
```

It writes `flower_routes.db` here and creates `ops` (operator) and `admin`
accounts. Revokes go to Celery's in-memory transport; no broker is needed.

## What to look at

| Request | Result |
|---|---|
| form `terminate=true&signal=sigterm` | `200`, audited as terminate with `SIGTERM` (the signal is normalised) |
| JSON `{"terminate": true}` | `200`, terminate with the default `SIGTERM` |
| query `terminate=false` and form `terminate=true` | `200`, a plain revoke: the query string wins |
| `text/plain` body | `200`, body ignored: a plain revoke |
| form `signal=sigkill` as an operator | `403`: the admin check runs after normalising |
| form `terminate=maybe` | `400` |

The same holds for `async-apply`, pool grow and shrink, `rate-limit`,
`timeout` and worker `shutdown`. From an existing Flower client:

```python
import requests
requests.post("https://ops.example.test/celery/api/flower/task/revoke/" + task_id,
              data={"terminate": "true"}, headers={"Authorization": "Bearer cmk_..."})
```

Give such a script an [API token](../api_tokens/) with the `flower:read` and
`tasks:cancel` scopes. Reference: [Moving from Flower](../../../docs/flower-compat.md).
