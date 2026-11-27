# API tokens: expiry, scopes, allow-lists and rotation

`demo.py` runs the dashboard API in-process and walks one token through its
whole life: the refused requests, a scoped token limited to `reports.*`, a
rotation with an overlap window, and revocation.

## Run it

From this directory, with celery-manager and `httpx` installed (`httpx` is in
the `dev` extra; FastAPI's `TestClient` needs it):

```shell
python demo.py
```

It writes `api_tokens.db` here and creates a local `admin` /
`admin-password` account. No broker is needed: starting a task publishes to
Celery's in-memory transport.

## What to look at

| Step | Expected |
|---|---|
| no `expires_at` | `422`: every token must expire |
| expiry beyond `api_token_max_days` (30 here) | `422` |
| role above `api_token_max_role` (`operator`) | `422` |
| start `reports.daily` | `200`: in `allowed_tasks` and the token has `tasks:start` |
| start `billing.refund_all` | `403`: not in `allowed_tasks` |
| cancel a run | `403`: the token lacks `tasks:cancel` |
| `GET /api/tokens` with the token | `403`: tokens cannot manage tokens |
| old secret after rotate | still `200` until `previous_valid_until` |
| any secret after revoke | `401` |

## The same against a running dashboard

```shell
# as an admin, with a session cookie in cookies.txt
curl -b cookies.txt -H 'Content-Type: application/json' \
  -d '{"name": "reports-ci", "role": "operator", "expires_at": "2026-12-31T00:00:00Z",
       "scopes": ["tasks:start", "tasks:read"], "allowed_tasks": ["reports.*"]}' \
  https://ops.example.test/celery/api/tokens

# from the script
curl -H "Authorization: Bearer cmk_..." https://ops.example.test/celery/api/whoami

# rotate: the old secret keeps working for overlap_seconds (default 3600, at most 7 days)
curl -b cookies.txt -H 'Content-Type: application/json' -d '{"overlap_seconds": 600}' \
  https://ops.example.test/celery/api/tokens/1/rotate
```

State-changing cookie requests also need the same-origin headers the dashboard
sends; see [the REST API reference](../../../docs/rest-api.md#api-tokens).
Guide: [API tokens](../../../docs/api-tokens.md).
