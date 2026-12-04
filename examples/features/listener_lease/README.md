# Listener lease and health

Run two `celery-manager events` processes against one database. With
`listener_lease_seconds` set they share a lease: one captures, the other
reports `standby` and takes over when the holder stops.

## Run it

From this directory, with celery-manager and `httpx` installed:

```shell
celery-manager migrate --db-url sqlite:///listener_lease.db
celery-manager events --config demo:config --health-port 8081    # terminal 1
celery-manager events --config demo:config --health-port 8082    # terminal 2
python demo.py                                                   # terminal 3, after ~15 s
curl -i http://127.0.0.1:8081/
```

Stop the first listener with Ctrl-C (`SIGTERM` works the same), wait a few
seconds and run `python demo.py` again.

No broker is needed: with `memory://` each listener has a private in-process
broker, so it is connected but receives no events. To capture a real worker,
set `CM_EXAMPLE_BROKER_URL=redis://127.0.0.1:6379/0` in every process and run
`celery -A demo worker -E`.

## What to look at

- `GET /api/health/listener`: the overall `state`, the `leader`, and one row
  per instance under `instances`. The holder is `quiet` (connected, no events,
  no worker online: an idle cluster is healthy), the other is `standby`.
- After the holder stops, it releases the lease at once; the standby takes it
  and becomes `quiet`. The stopped instance's heartbeat row stays (listed as
  `standby`) until it is a day old. `listener_stale` alerts fire only for `stale` (no heartbeat, or
  connected and receiving nothing while workers are online), never for
  `quiet` or `standby`.
- `--health-port` answers an empty `200` or `503` for container probes and
  binds to `127.0.0.1`. In a container, where the probe comes from outside
  the process's loopback, add `--health-host 0.0.0.0`.

Guide: [Listener operations](../../../docs/listener-operations.md).
