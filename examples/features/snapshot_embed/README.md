# Snapshot mode for an embedded dashboard

A dashboard mounted in a synchronous WSGI host (Flask here, through `a2wsgi`)
holds a request worker for every broker call a page makes. With
`inspect_source="snapshot"` the `celery-manager events` process asks the
workers and the broker every `inspect_snapshot_seconds` and stores the
replies; the dashboard's `GET` routes read only the database.

`app.py` mounts the dashboard under `/ops/` in a Flask app, reads four
snapshot-served routes before anything was collected, runs one collection
(what the listener does on its interval) and reads them again.

## Run it

From this directory, with celery-manager, Flask and `a2wsgi` installed (the
`flask` extra):

```shell
python app.py
```

To serve it, run the listener next to the web app so snapshots keep coming
(both with a real broker in `CM_EXAMPLE_BROKER_URL`):

```shell
celery-manager events --config app:config
flask --app app run --port 5000     # http://127.0.0.1:5000/ops/
```

Create a sign-in first with
`celery-manager create-user admin --role admin --db-url sqlite:///snapshot_embed.db`
(`python app.py` creates `admin` / `admin-password`).

## What to look at

- Before the first collection every route answers at once with a `null`
  timestamp (`/api/queues` also says "No snapshot yet; is celery-manager
  events running?" in `broker.error`).
- After it, `inspected_at` / `snapshot_at` carry the collection time: the
  Workers and Queues pages show it. The delayed list, unacknowledged
  messages, broker health and rate limits are collected every third interval.
  A source that fails keeps its last snapshot.
- Snapshots never store task arguments: `GET /api/delayed?reveal_args=true`
  answers `409` unless an operator adds `live=true`. Queue message browsing
  always asks the broker and says `"live": true`.
- Actions (shutdown, pool resize, purge) still go to the broker.
- `live_stream="poll"`: no long-lived SSE connections through WSGI.

Reference: [Mounted in a synchronous WSGI host](../../../docs/deployment.md#mounted-in-a-synchronous-wsgi-host)
and [Integrating with your app](../../../docs/integrations.md).
