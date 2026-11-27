# `celery-manager serve`

The dashboard and API as their own process, without writing an ASGI module.
`cm.py` holds the `CeleryManagerConfig`; `serve` imports it, builds the app
and runs it with uvicorn.

## Run it

From this directory, with `celery-manager[standalone]` installed (it adds
uvicorn):

```shell
celery-manager migrate --db-url sqlite:///standalone.db
celery-manager create-user admin --role admin --db-url sqlite:///standalone.db
celery-manager serve --config cm:config --port 8000
```

Open <http://127.0.0.1:8000/> and sign in. To record task history, run the
listener beside it with the same config and a real broker:

```shell
export CM_EXAMPLE_BROKER_URL=redis://127.0.0.1:6379/0
celery-manager events --config cm:config
```

## What to look at

- `curl http://127.0.0.1:8000/livez` and `/readyz` answer
  `{"status":"ok"}` without credentials: use them as the container's liveness
  and readiness probes (`/readyz` answers 503 when the database does not reply
  within a second).
- `auto_migrate=False`: the server does not upgrade the schema; `migrate` is
  a deploy step. Without the `migrate` above, the server logs that the schema
  is not current.
- Behind a reverse proxy under a path, pass `--root-path /celery`; for a
  public address bind with `--host 0.0.0.0` and set `CM_EXAMPLE_COOKIE_SECURE=1`
  behind HTTPS.
- `secret_key` signs the session cookies: set a private, random one
  (`CM_EXAMPLE_SECRET`) anywhere but your own machine. `serve` refuses the
  placeholder default.

Reference: [Deployment](../../../docs/deployment.md).
