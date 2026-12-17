from __future__ import annotations

import ast
import json
from datetime import datetime, timedelta, timezone

from celery_manager.config import CeleryManagerConfig
from celery_manager.db.rollup import ROLLUP_STATUSES, note_change, state_of
from celery_manager.db.runs import commit_with_deadlock_retry, lock_task_run

_STATUS_BY_EVENT = {
    "task-sent": "queued",
    "task-received": "queued",
    "task-started": "started",
    "task-succeeded": "succeeded",
    "task-failed": "failed",
    "task-retried": "retried",
    "task-revoked": "revoked",
}

# Statuses the decorator owns outright and that no Celery lifecycle event can
# describe, so the listener must never overwrite them.
#
# `skipped` means "@track matched a schedule override and never called the task
# body". Celery knows nothing about that: the wrapper still returns normally,
# so the worker emits a perfectly ordinary task-succeeded for the same uuid.
# In the documented two-process topology (worker + a separate
# `celery-manager events` process) that event lands after the decorator's
# write and used to flip the row back to `succeeded` — so a paused occurrence
# displayed as if it had run, exactly whenever the listener is running.
#
# Deliberately narrow: `skipped` and `cancelled`. `succeeded`/`failed`/`retried`
# are shared vocabulary where a later listener update is the normal, correct
# sequence, and blanket-guarding them would break the ordinary case. (Stale
# *pre*-terminal events are a different problem with a narrower guard; see
# `_accepts_status`.)
_DECORATOR_OWNED_STATUSES = frozenset({"skipped", "cancelled"})


# Where a status sits in a single attempt's life, for ordering stale events.
# Celery events reach us from more than one producer — `task-sent` from the
# client that dispatched, everything else from the worker — and also race the
# decorator's direct writes, so "last event processed wins" is not "latest
# state wins". The observed failure: a `task-sent` processed after the worker
# had already started (or finished) the run flipped it back to `queued`, and
# nothing later ever corrected it.
_TERMINAL_STATUSES = frozenset({"succeeded", "failed", "revoked", "cancelled"})


def _accepts_status(current: str | None, incoming: str) -> bool:
    """Whether a lifecycle event's status may replace the row's current one.

    Only *backwards* moves to a pre-terminal state are refused:

    - `queued` (task-sent / task-received) only ever replaces `queued`. It
      is the earliest state there is, so seeing it over anything else means
      the event is stale. That includes `retried`: the next attempt's
      task-received leaves the row showing `retried` until it actually
      starts, which is accurate.
    - `lost` (set by the reconciler) is replaced by any later lifecycle event.
    - `started` never replaces a terminal status — a task-started landing
      after task-succeeded/the decorator's outcome is stale. It *does*
      replace `retried`, which is the ordinary next attempt.

    Terminal statuses and `retried` are applied as before (later wins),
    including `retried` over `failed` — see
    test_normal_status_transitions_are_unaffected_by_the_skipped_guard — and
    `skipped` stays untouchable (_DECORATOR_OWNED_STATUSES).

    Known gap, accepted: an undecorated task redelivered under the same id
    after a terminal `failed` (acks_late + worker lost) keeps showing
    `failed` until its new outcome arrives. A decorated one is corrected
    straight away by the decorator's own `started` write, which is not
    subject to this guard.
    """
    if current in _DECORATOR_OWNED_STATUSES:
        return False
    if incoming == "queued":
        return current in (None, "queued", "lost")
    if incoming == "started":
        return current not in _TERMINAL_STATUSES
    return True


def _is_json(value: str | None) -> bool:
    if value is None:
        return False
    try:
        json.loads(value)
    except ValueError:
        return False
    return True


def _normalise_call_argument(value) -> str:
    """Store event args/kwargs as JSON, the format the decorator writes.

    Celery events carry them as *reprs* — `"('x',)"`, `"{'b': 2}"` — and
    storing those verbatim gave the table two formats for one column: search
    (`q=`) matched differently by writer, and every reader had to know to try
    `ast.literal_eval` after `json.loads`. `literal_eval` is the safe
    evaluator (literals only, never `eval`). Celery truncates long reprs
    (`argsrepr_maxsize`), and some literals have no JSON form (sets, bytes,
    non-string keys); for those the original string is kept, and
    `control.tasks._decode_stored_call_argument` still refuses to guess.
    """
    if not isinstance(value, str):
        try:
            return json.dumps(list(value) if isinstance(value, tuple) else value)
        except (TypeError, ValueError):
            return str(value)
    try:
        decoded = ast.literal_eval(value)
    except (ValueError, SyntaxError, TypeError, MemoryError, RecursionError):
        return value
    if isinstance(decoded, tuple):
        decoded = list(decoded)
    try:
        return json.dumps(decoded)
    except (TypeError, ValueError):
        return value


def _merge_call_argument(existing: str | None, incoming, empty: str) -> str | None:
    """Pick the stored args/kwargs, given what the row has and what the event
    says.

    The decorator records the real call as JSON from inside the worker,
    whereas the event only has a possibly-truncated repr — so a non-empty
    JSON value already on the row is kept. The event's value wins only when
    the row has nothing useful: no value, the column default, or a non-JSON
    repr from an older listener.
    """
    if incoming is None:
        return existing
    if _is_json(existing) and existing != empty:
        return existing
    return _normalise_call_argument(incoming)


def _event_time(event: dict) -> datetime | None:
    """The event's own timestamp (Celery stamps every event with epoch
    seconds, from the sender's clock), or None if it has none."""
    value = event.get("timestamp")
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        return datetime.fromtimestamp(value, timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None


def _event_eta(event: dict) -> datetime | None:
    """task-sent / task-received carry `eta` as an ISO string (None when the
    task has no ETA or countdown)."""
    value = event.get("eta")
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)


def _earliest(current: datetime | None, incoming: datetime | None) -> datetime | None:
    """Keep the earlier of two instants. SQLite hands stored datetimes back
    naive (they were written as UTC), so both sides are made aware first."""
    if incoming is None:
        return current
    if current is None:
        return incoming
    current_utc = current.replace(tzinfo=timezone.utc) if current.tzinfo is None else current
    return incoming if incoming < current_utc else current


def _lifecycle_time(event: dict, config, stats) -> datetime:
    """When the event happened: its own timestamp, unless it is missing or
    differs from this process's clock by more than `event_clock_skew_seconds`
    (a worker with a wrong clock), in which case the arrival time is used and
    the event is counted."""
    now = datetime.now(timezone.utc)
    stamp = _event_time(event)
    if stamp is None:
        return now
    if abs((stamp - now).total_seconds()) > getattr(config, "event_clock_skew_seconds", 300):
        if stats is not None:
            stats.clock_skew += 1
        return now
    return stamp


def upsert_task_run(session, event: dict, config=None, stats=None) -> None:
    """Apply a single Celery event to the task_runs table.

    Pure function over a SQLAlchemy session so it's testable without a
    real broker/receiver — EventListener.run() below just feeds it events.

    Get-or-create goes through `db.runs.lock_task_run`, so a row the
    decorator or `retry_task` inserted between our lookup and our commit is
    merged into rather than colliding on the UNIQUE task_id — which used to
    raise out of the handler and drop the event, worker/queue and all.
    Fields are merged, never nulled: an event that lacks a field (or carries
    None for it) leaves the stored value alone.
    """
    event_type = event["type"]
    status = _STATUS_BY_EVENT.get(event_type)
    if status is None:
        return  # worker-* events etc. are not task_runs concerns here

    task_id = event["uuid"]
    # A new row is seeded open and then moved to the event's status, so the
    # rollup sees a final status as the transition it is (db/rollup.py).
    run = lock_task_run(session, task_id, seed={
        "task_name": event.get("name") or "unknown",
        "status": "queued" if status in ROLLUP_STATUSES else status,
    })
    if run.source != "celery":
        return  # An external observation's identity is never a Celery lifecycle.
    before = state_of(run)  # read from the locked row
    status_applied = _accepts_status(run.status, status)
    if status_applied:
        if run.status == "lost":
            run.exception = None  # the reconciler's reason no longer holds
        run.status = status
        run.status_source = None
    # else: a decorator-owned or later status is already there (see
    # _accepts_status). Only `status` and the lifecycle timestamps below are
    # protected — every other field still merges, so a skipped run keeps
    # picking up the worker/queue the listener knows about and the decorator
    # doesn't.

    if event.get("name"):
        run.task_name = event["name"]
    if event.get("queue"):
        run.queue = event["queue"]
    # Workflow lineage: task-sent / task-received carry it, later events don't,
    # so merge-never-null (a `None` or missing key keeps what is stored).
    # `group` is not in Celery's event payload; the decorator records it.
    for key in ("parent_id", "root_id", "group_id"):
        if event.get(key):
            setattr(run, key, event[key])
    # `hostname` on task-sent is the *producer's* (the API process or beat
    # that dispatched), not a worker's; recording it as `worker` showed the
    # wrong machine and, if task-sent arrived late, overwrote the real one.
    if event.get("hostname") and event_type != "task-sent":
        run.worker = event["hostname"]
    if "args" in event:
        run.args = _merge_call_argument(run.args, event["args"], "[]")
    if "kwargs" in event:
        run.kwargs = _merge_call_argument(run.kwargs, event["kwargs"], "{}")
    # Timestamps follow the status: a stale task-started must not move
    # started_at past a finish time already recorded.
    # They use the event's own time, so a lagging or reconnecting listener
    # does not shift them (and does not inflate queue wait).
    if status_applied and event_type == "task-started":
        run.started_at = _lifecycle_time(event, config, stats)
    if status_applied and event_type in ("task-succeeded", "task-failed"):
        run.finished_at = _lifecycle_time(event, config, stats)
        runtime = event.get("runtime")
        if run.started_at is not None and isinstance(runtime, (int, float)) and not isinstance(runtime, bool) and runtime >= 0:
            started = run.started_at
            started = started.replace(tzinfo=timezone.utc) if started.tzinfo is None else started
            run.finished_at = started + timedelta(seconds=runtime)
    # Queue wait inputs. Merged outside the status guard on purpose: a
    # task-sent processed after the worker already started the run is stale
    # for *status* but its timestamp is exactly the fact we want. Earliest
    # wins, so a duplicate or late event can never push the send time later
    # (which would shrink the wait).
    stamp = _event_time(event)
    if event_type == "task-sent":
        run.sent_at = _earliest(run.sent_at, stamp)
    elif event_type == "task-received":
        run.received_at = _earliest(run.received_at, stamp)
    if event_type in ("task-sent", "task-received"):
        eta = _event_eta(event)
        if eta is not None:
            run.eta = eta
    elif event_type == "task-retried" and status_applied:
        # A retry is a new attempt that reuses the task id: the first
        # attempt's send time (and ETA) would make its wait look like the
        # whole time since the original send. Forget them; the new attempt's
        # task-received refills what it can, and a run with no send time is
        # simply left out of wait statistics.
        run.sent_at = None
        run.received_at = None
        run.eta = None
    if event.get("runtime") is not None:
        run.runtime_seconds = event["runtime"]
    if event.get("exception") is not None:
        run.exception = event["exception"]
    if (status_applied and event_type == "task-succeeded" and "result" in event
            and run.result_repr is None and (config is None or config.store_results)):
        from celery_manager.logcapture import result_fields
        for key, value in result_fields(event["result"], config).items():
            setattr(run, key, value)
    if event.get("traceback") is not None:
        run.traceback = event["traceback"]
    # Attempt history (Celery reuses the task id across retries).
    retries = event.get("retries")
    has_retries = isinstance(retries, int) and not isinstance(retries, bool)
    if event_type == "task-received" and has_retries:
        run.retry_count = max(run.retry_count or 0, retries)
    if event_type in ("task-retried", "task-succeeded", "task-failed"):
        from celery_manager.control.attempts import upsert_attempt
        attempt = retries if (event_type == "task-retried" and has_retries) else (run.retry_count or 0)
        # An attempt row only when it adds information: a retried attempt, or
        # any attempt after the first. A plain first outcome is the run row.
        if event_type == "task-retried" or attempt > 0:
            upsert_attempt(session, task_id, attempt, config=config, task_name=run.task_name,
                           args=run.args, kwargs=run.kwargs, status=status,
                           worker=event.get("hostname"), finished_at=_lifecycle_time(event, config, None),
                           runtime_seconds=event.get("runtime") if isinstance(event.get("runtime"), (int, float)) else None,
                           exception=event.get("exception"), traceback=event.get("traceback"))
        if event_type == "task-retried":
            run.retry_count = max(run.retry_count or 0, attempt + 1)
    from celery_manager.redaction import redact_run
    redact_run(config, run)
    note_change(session, before, run)


class ListenerGaveUp(RuntimeError):
    """Too many consecutive events failed to be stored; the database is
    probably down, and a restart by the platform is the honest outcome."""


class EventListener:
    """Long-running consumer of the Celery event bus. Run via the
    `celery-manager events` CLI command (Task 16 wires this up for the
    Django demo; see cli.py)."""

    def __init__(self, config: CeleryManagerConfig, session_factory, event_bus=None):
        # `event_bus` is accepted for compatibility and ignored. The listener
        # used to publish each event straight onto it, but the dashboard's
        # stream now hears every write through the task_runs change feed
        # (api/sse.py), which a direct publish would only duplicate.
        self._config = config
        self._session_factory = session_factory

    def run(self, *, enable_events=True, health_file=None, health_port=None, health_host="127.0.0.1",
            leader=None) -> None:
        """Capture events until SIGTERM (or the receiver is asked to stop).

        Events are buffered and committed together once `event_batch_size`
        are waiting or the oldest has waited `event_flush_ms`; a batch that
        fails is retried one event at a time, so one bad event costs only
        itself. The buffer is flushed whenever capture stops.

        With `listener_lease_seconds`, capture runs only while this process
        holds the lease; `leader` (a `threading.Event`) mirrors it, so the
        caller can gate its own background work. Without a lease it is set
        at once."""
        app = self._config.celery_app

        import logging
        import signal
        import threading
        import time

        from celery_manager.events.lease import LeaseKeeper
        from celery_manager.events.liveness import (
            ListenerStats,
            start_heartbeat,
            write_heartbeat,
        )
        from celery_manager.events.workers import (
            heartbeat_signature,
            record_worker_event,
        )
        log = logging.getLogger(__name__)
        config = self._config
        batch_size = max(1, int(getattr(config, "event_batch_size", 200) or 1))
        flush_seconds = max(0, int(getattr(config, "event_flush_ms", 250) or 0)) / 1000
        if flush_seconds == 0:
            batch_size = 1
        lease_seconds = getattr(config, "listener_lease_seconds", None)
        leader = leader if leader is not None else threading.Event()
        stop = threading.Event()
        stats = ListenerStats()
        last_heartbeat = [time.monotonic()]
        consecutive_errors = [0]
        receiver_box = [None]
        delay = [1.0]
        gave_up: list[ListenerGaveUp | None] = [None]
        buffer: list[dict] = []
        buffered_since = [0.0]
        buffer_lock = threading.Lock()
        flush_lock = threading.Lock()
        # hostname -> ("online"|"offline", minute bucket) last written.
        written_workers: dict = {}

        def enable():
            try:
                app.control.enable_events()
            except Exception:
                log.warning("celery-manager: could not enable worker events", exc_info=True)

        def maintain():
            ticks = 0
            while not stop.wait(30):
                ticks += 1
                if receiver_box[0] is not None:
                    stats.mark_connected()  # capture is running on a live connection
                if enable_events and ticks % 2 == 0:
                    enable()
                if receiver_box[0] is not None and time.monotonic() - last_heartbeat[0] > 120:
                    log.warning("celery-manager: no worker heartbeat received in two minutes")

        # A restarted worker forgot its revokes. The re-send runs on its own
        # thread: the capture thread never waits on it, and a failure there
        # only loses the re-send, never the event.
        from celery_manager.control.revokes import RevokeResender
        resender = RevokeResender(self._config.celery_app, self._session_factory)
        resend = resender.submit

        def apply(session, event):
            signature = heartbeat_signature(event)
            if signature is not None and written_workers.get(signature[0]) == ("online", signature[1]):
                pass  # unchanged worker, same minute: nothing new to store
            else:
                record_worker_event(session, event, retention_days=config.worker_heartbeat_retention_days)
            upsert_task_run(session, event, config, stats)

        def stored(events):
            for event in events:
                kind, hostname = event.get("type"), event.get("hostname")
                if kind in ("worker-online", "worker-heartbeat", "worker-offline") and isinstance(hostname, str):
                    try:
                        bucket = datetime.fromtimestamp(float(event["timestamp"]), timezone.utc).replace(
                            second=0, microsecond=0)
                    except (KeyError, ValueError, TypeError, OverflowError, OSError):
                        bucket = None
                    if len(written_workers) > 10_000:
                        written_workers.clear()
                    written_workers[hostname] = ("offline" if kind == "worker-offline" else "online", bucket)
                if kind == "worker-online" and hostname and config.celery_app is not None:
                    resend(hostname)
                    try:
                        from celery_manager.control.workers import (
                            reapply_rate_limits,
                        )
                        with self._session_factory() as session:
                            reapply_rate_limits(config.celery_app, session, hostname, timeout=config.inspect_timeout_seconds)
                    except Exception:
                        log.debug("celery-manager: could not reapply rate limits for %s", hostname, exc_info=True)
                consecutive_errors[0] = 0
                stats.processed += 1
                stats.last_event_mono = time.monotonic()
                stats.last_event_at = datetime.now(timezone.utc)
                stamp = _event_time(event)
                if stamp is not None:
                    stats.lag_seconds = max(0.0, (stats.last_event_at - stamp).total_seconds())

        def failed(event):
            # Called from an except block. Never log the event body: it
            # carries task arguments.
            stats.failed += 1
            consecutive_errors[0] += 1
            log.warning("celery-manager: could not store %s event for task %s", event.get("type"),
                        event.get("uuid"), exc_info=True)  # noqa: LOG014
            if consecutive_errors[0] >= config.listener_max_consecutive_errors:
                gave_up[0] = ListenerGaveUp(f"{consecutive_errors[0]} events in a row could not be stored")

        def write_one(event):
            t0 = time.monotonic()
            try:
                with self._session_factory() as session:
                    commit_with_deadlock_retry(session, lambda: apply(session, event))
            except Exception:  # noqa: BLE001 — counted; one bad event must not stop capture
                failed(event)
                return
            stats.write_latency_seconds = round(time.monotonic() - t0, 6)
            stored([event])

        def flush():
            """Commit everything buffered. Never raises: a fatal run of
            failures is left in `gave_up` and capture is asked to stop."""
            with flush_lock:
                with buffer_lock:
                    batch = buffer[:]
                    buffer.clear()
                    stats.buffer_depth = 0
                if not batch or gave_up[0] is not None:
                    return
                if len(batch) > 1:
                    t0 = time.monotonic()
                    try:
                        with self._session_factory() as session:
                            def write_all():
                                for event in batch:
                                    apply(session, event)
                            commit_with_deadlock_retry(session, write_all)
                    except Exception:
                        stats.batch_fallbacks += 1
                        log.warning("celery-manager: a batch of %d events could not be stored; "
                                    "storing them one by one", len(batch), exc_info=True)
                    else:
                        stats.write_latency_seconds = round(time.monotonic() - t0, 6)
                        stored(batch)
                        return
                for event in batch:
                    write_one(event)
                    if gave_up[0] is not None:
                        break
                if gave_up[0] is not None and receiver_box[0] is not None:
                    receiver_box[0].should_stop = True

        def flusher():
            while not stop.wait(flush_seconds / 2 if flush_seconds else 0.25):
                with buffer_lock:
                    due = bool(buffer) and time.monotonic() - buffered_since[0] >= flush_seconds
                if due:
                    flush()

        def on_event(event):
            if event.get("type") in ("worker-online", "worker-heartbeat"):
                last_heartbeat[0] = time.monotonic()
            stats.mark_connected()
            delay[0] = 1.0  # the connection is demonstrably working
            with buffer_lock:
                if not buffer:
                    buffered_since[0] = time.monotonic()
                buffer.append(event)
                stats.buffer_depth = len(buffer)
                due = len(buffer) >= batch_size or time.monotonic() - buffered_since[0] >= flush_seconds
            if due:
                flush()
            if gave_up[0] is not None:
                raise gave_up[0]

        def on_term(signum, frame):
            stop.set()
            if receiver_box[0] is not None:
                receiver_box[0].should_stop = True

        def lost_lease():
            stats.leader = False
            if receiver_box[0] is not None:
                receiver_box[0].should_stop = True

        def checked_store():
            if not leader.is_set():
                stats.mark_connected()  # a standby is healthy while it reaches the store

        keeper = None
        if lease_seconds:
            stats.leader = False
            keeper = LeaseKeeper(self._session_factory, stats.instance_id, float(lease_seconds), leader,
                                 on_lost=lost_lease, on_check=checked_store)
        else:
            leader.set()
        if enable_events:
            enable()
        thread = threading.Thread(target=maintain, name="cm-enable-events", daemon=True)
        thread.start()
        flush_thread = None
        if batch_size > 1:
            flush_thread = threading.Thread(target=flusher, name="cm-listener-flush", daemon=True)
            flush_thread.start()
        stop_probe = start_heartbeat(self._session_factory, stats, stop, health_file=health_file,
                                     health_port=health_port, health_host=health_host)
        if keeper is not None:
            keeper.start()
        previous = None
        try:
            previous = signal.signal(signal.SIGTERM, on_term)
        except ValueError:  # not the main thread
            pass
        try:
            while not stop.is_set():
                if keeper is not None and not leader.is_set():
                    stats.leader = False
                    leader.wait(0.5)  # standby: wait for the lease
                    continue
                if keeper is not None:
                    stats.leader = True
                try:
                    with app.connection() as connection:
                        receiver = app.events.Receiver(connection, handlers={"*": on_event})
                        receiver_box[0] = receiver
                        stats.mark_connected()
                        while not stop.is_set() and (keeper is None or leader.is_set()):
                            try:
                                receiver.capture(limit=None, timeout=1.0, wakeup=True)
                                break
                            except TimeoutError:
                                continue
                except ListenerGaveUp:
                    raise
                except Exception:
                    log.warning("celery-manager: lost the broker connection; retrying in %.0fs", delay[0], exc_info=True)
                else:
                    if keeper is None or leader.is_set():
                        stop.set()  # capture only returns when asked to stop
                finally:
                    receiver_box[0] = None
                    flush()
                if gave_up[0] is not None:
                    raise gave_up[0]
                if stop.is_set() or (keeper is not None and not leader.is_set()):
                    continue  # stopping, or the lease moved: wait for it, no reconnect
                stats.reconnects += 1
                stop.wait(delay[0])
                delay[0] = min(delay[0] * 2, self._config.listener_reconnect_max_seconds)
        finally:
            stop.set()
            if previous is not None:
                signal.signal(signal.SIGTERM, previous)
            flush()  # never raises
            if keeper is not None:
                keeper.stop()
                stats.leader = False
            stop_probe()
            resender.stop()
            try:
                write_heartbeat(self._session_factory, stats)
            except Exception:
                log.warning("celery-manager: could not write the final listener heartbeat", exc_info=True)
            thread.join(timeout=1)
            if flush_thread is not None:
                flush_thread.join(timeout=1)
