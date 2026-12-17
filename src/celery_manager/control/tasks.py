from __future__ import annotations

import ast
import inspect
import json
import logging
from datetime import datetime, timezone

from celery import Celery
from sqlalchemy import or_
from sqlalchemy.orm import defer

from celery_manager.control.audit import record as record_audit
from celery_manager.db.models import TaskRun
from celery_manager.db.runs import commit_with_deadlock_retry, lock_task_run

logger = logging.getLogger(__name__)

# Maximum rows a list endpoint will hand back in one response, and the ceiling
# each route clamps a caller-supplied `limit` to (`GET /api/tasks` and
# `GET /api/audit` both use it — one number, so the API has one answer to
# "how much can I ask for"). Lives here next to the query builder rather than
# in the routes so the control layer documents its own contract, but the
# clamping itself happens at the API boundary — a Python caller of
# `list_task_runs` is trusted and may legitimately ask for more.
MAX_PAGE_SIZE = 500


class TaskRunNotFound(ValueError):
    """No `task_runs` row exists for the given task id.

    Subclasses `ValueError` rather than `LookupError` purely so this stays a
    non-breaking change: `retry_task` has always raised a bare `ValueError`
    here, and any Python caller already catching that keeps working. The
    reason for having a type at all is the REST layer — it needs to tell
    "you asked about a task we've never heard of" (404) apart from "the row
    exists but we could not make sense of its stored args" (also a
    `ValueError`, but a 500-worthy one), and a message-string match is not a
    way to tell exceptions apart.
    """


def _decode_stored_call_argument(raw: str | None, field: str, task_id: str, empty):
    """Decode a stored `task_runs.args`/`.kwargs` back into real Python.

    Two writers, and historically two formats. The decorator writes
    `json.dumps(...)`; the events listener used to write `str(event["args"])`,
    and Celery's event payload is already a *repr* — `"(5,)"`, `"{'b': 2}"`.
    The listener now normalises those to JSON (`listener._normalise_call_argument`),
    but it keeps the repr when it cannot convert it, and rows written by
    older versions are still repr. So `json.loads` alone raised
    `JSONDecodeError` for every run the listener recorded and the decorator
    did not, i.e. every undecorated task, which surfaced as a 500 from the
    dashboard's retry button. Try JSON first (the format we write), then
    `ast.literal_eval` (the format we read back from Celery); the latter is
    the safe evaluator, never `eval`.

    Refuses rather than guesses when neither works, or when the decoded value
    is the wrong shape: re-dispatching somebody's task with silently dropped
    or reinterpreted arguments is a much worse outcome than an error message
    telling the operator to supply args explicitly. Celery's own event repr
    is truncated for long values, so "neither works" is a real case, not a
    theoretical one.
    """
    if not raw:
        return empty
    try:
        value = json.loads(raw)
    except ValueError:
        try:
            value = ast.literal_eval(raw)
        except (ValueError, SyntaxError, TypeError, MemoryError, RecursionError):
            raise ValueError(
                f"could not decode the stored {field} for {task_id} ({raw!r}); "
                f"pass {field} explicitly to retry this run"
            ) from None
    if isinstance(empty, list) and isinstance(value, tuple):
        value = list(value)
    if not isinstance(value, type(empty)):
        # ValueError is the contract callers (and tests) rely on for bad input.
        raise ValueError(  # noqa: TRY004
            f"the stored {field} for {task_id} decoded to "
            f"{type(value).__name__}, not {type(empty).__name__}; "
            f"pass {field} explicitly to retry this run"
        )
    return value


def _escape_like(term: str) -> str:
    """Neutralize LIKE wildcards in user-supplied search text.

    `%` and `_` are wildcards inside a LIKE pattern, so an operator searching
    their task kwargs for the literal string "100%" would otherwise match
    *every* row — a search box that silently returns everything looks like a
    broken filter, not like zero results. The escape character itself has to
    go first, or escaping `%` would re-escape the backslash we just added.

    Callers must pass `escape="\\\\"` alongside the returned pattern; the
    escape character is only meaningful to LIKE if it is declared.
    """
    return term.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


# How `q` matches (see _apply_task_filters). "contains" stays the default for
# this release; it becomes "prefix" in the next one (docs/upgrading.md).
Q_MODES = ("prefix", "contains")
DEFAULT_Q_MODE = "contains"


def _apply_task_filters(
    query,
    *,
    status: str | None = None,
    task_name: str | None = None,
    q: str | None = None,
    date_from: datetime | None = None,
    date_to: datetime | None = None,
    initiator: str | None = None,
    q_mode: str = DEFAULT_Q_MODE,
    q_args: bool = True,
):
    """Apply the shared task-run filter chain to a query.

    `q_args=False` keeps a "contains" search off args and kwargs: callers
    pass it for a role below `args_view_role`, which sees only the masked
    shape of the arguments and must not learn their values by searching.

    `q_mode` picks how `q` matches: "contains" (this release's default) is a
    substring match over task name, task id, args and kwargs, which no index
    can serve; "prefix" matches the start of the task id or task name only,
    which an index on those columns can serve. The default becomes "prefix"
    in the next release.

    Deliberately the *single* place the filters are expressed, used by both
    `list_task_runs` and `count_task_runs`. The classic bug in a paginated,
    filtered list is a total that quietly disagrees with the page it labels —
    "Showing 50 of 1,284" when the 1,284 was counted without the search term.
    Duplicating the chain in two functions is what lets them drift; sharing
    the builder makes drift structurally impossible, so keep it that way and
    add new filters only here.
    """
    if initiator is not None:
        query = query.filter(TaskRun.initiator == initiator)
    if status is not None:
        query = query.filter_by(status=status)
    if task_name is not None:
        query = query.filter_by(task_name=task_name)
    if q_mode not in Q_MODES:
        raise ValueError(f"q_mode must be one of {', '.join(Q_MODES)}")
    if q and q_mode == "prefix":
        pattern = f"{_escape_like(q)}%"
        query = query.filter(or_(TaskRun.task_id.like(pattern, escape="\\"),
                                 TaskRun.task_name.like(pattern, escape="\\")))
    elif q:
        # args/kwargs are JSON stored as Text (see db/models.py), so this is a
        # pragmatic substring match over the serialized JSON, not a real JSON
        # query — searching "alice" finds a run whose kwargs contain it, but
        # there is no way to ask for `kwargs.user == "alice"`. That trade-off
        # was accepted for v1. `.ilike()` compiles to a case-insensitive LIKE
        # on SQLite, which has no native ILIKE.
        pattern = f"%{_escape_like(q)}%"
        columns = [TaskRun.task_name, TaskRun.task_id] + ([TaskRun.args, TaskRun.kwargs] if q_args else [])
        query = query.filter(or_(*(column.ilike(pattern, escape="\\") for column in columns)))
    # Either date bound excludes rows with `started_at IS NULL` — SQL
    # comparisons against NULL are never true — and that is the intended
    # meaning: a queued run has not started, so it did not run "within this
    # range" and should not appear under a date filter.
    #
    # `date_to` is a plain `<=` against the instant, not a calendar day. A
    # caller who means "all of Aug 14" must pass an end-of-day `date_to`
    # (23:59:59.999999, or the start of Aug 15 if they prefer a half-open
    # range) — the frontend's date picker does exactly that. Truncating to a
    # day here would be wrong for the callers that legitimately want an hour
    # window.
    if date_from is not None:
        query = query.filter(TaskRun.started_at >= date_from)
    if date_to is not None:
        query = query.filter(TaskRun.started_at <= date_to)
    return query


def list_task_runs(
    session,
    *,
    status: str | None = None,
    task_name: str | None = None,
    q: str | None = None,
    date_from: datetime | None = None,
    date_to: datetime | None = None,
    initiator: str | None = None,
    limit: int = 50,
    offset: int = 0,
    before_id: int | None = None,
    q_mode: str = DEFAULT_Q_MODE,
    q_args: bool = True,
) -> list[TaskRun]:
    """One page of task runs, newest first, under the given filters.

    `before_id` pages by key (runs with a smaller id), which stays fast deep
    into history where a large `offset` does not. The large text columns are
    deferred: a list never shows them, and accessing one still loads it.

    Ordered by the surrogate `id` rather than `started_at`: `started_at` is
    nullable (a queued run has none), so ordering by it would scatter queued
    rows unpredictably, and `id` is monotonic in insertion order anyway.
    """
    query = _apply_task_filters(
        session.query(TaskRun),
        status=status, task_name=task_name, q=q, date_from=date_from, date_to=date_to, initiator=initiator,
        q_mode=q_mode, q_args=q_args,
    )
    if before_id is not None:
        query = query.filter(TaskRun.id < before_id)
    query = query.options(defer(TaskRun.log_output), defer(TaskRun.result_repr), defer(TaskRun.traceback),
                          defer(TaskRun.exception), defer(TaskRun.args), defer(TaskRun.kwargs))
    return query.order_by(TaskRun.id.desc()).offset(offset).limit(limit).all()


def count_task_runs(
    session,
    *,
    status: str | None = None,
    task_name: str | None = None,
    q: str | None = None,
    date_from: datetime | None = None,
    date_to: datetime | None = None,
    initiator: str | None = None,
    cap: int | None = None,
    q_mode: str = DEFAULT_Q_MODE,
    q_args: bool = True,
) -> int:
    """How many runs match these filters, ignoring limit/offset. With
    `cap`, counts at most `cap + 1` rows, so a result above `cap` means "more
    than cap" and a huge table is not scanned for an exact number.

    Exists so the dashboard can honestly say "showing 50 of 1,284" and know
    whether a next page exists. Takes exactly the filter arguments
    `list_task_runs` takes, and routes them through the same
    `_apply_task_filters` — see that function for why sharing matters.
    """
    query = _apply_task_filters(
        session.query(TaskRun),
        status=status, task_name=task_name, q=q, date_from=date_from, date_to=date_to, initiator=initiator,
        q_mode=q_mode, q_args=q_args,
    )
    # count() over the filtered entity; SQLAlchemy wraps this in a
    # SELECT count(*) subquery, so no rows are loaded into memory.
    if cap is not None:
        return query.with_entities(TaskRun.id).limit(cap + 1).count()
    return query.count()


def list_retries_of(session, task_id: str) -> list[TaskRun]:
    """Every run dispatched as a retry of `task_id`, oldest first.

    More than one is normal: an operator can retry the same failed run
    repeatedly, and each attempt gets its own row pointing back here.
    Oldest-first because the detail view renders this as a chronological
    "retry history" list, unlike the newest-first main task list.
    """
    return session.query(TaskRun).filter_by(retried_from_id=task_id).order_by(TaskRun.id).all()


def get_task_run(session, task_id: str) -> TaskRun | None:
    return session.query(TaskRun).filter_by(task_id=task_id).one_or_none()


def start_task(
    celery_app: Celery,
    task_name: str,
    args: list,
    kwargs: dict,
    session=None,
    username: str | None = None,
    queue: str | None = None,
    countdown: float | None = None,
    eta: datetime | None = None,
    config=None,
    principal=None,
    _preserve_queue=False,
    _delivery_options=None,
    _run_context=None,
) -> str:
    """Dispatch a task on demand (e.g. from the dashboard's 'run now' action).

    Pass `session` and `username` to record the operator action in the audit
    log, the way `retry_task` already does. Both are optional because
    `retry_task` calls this internally and records its own, more specific
    `retry` entry — auditing here unconditionally would double-log every
    retry as a retry *and* a start.
    """
    # Only forward the options the caller actually set, so a plain start
    # reaches the broker exactly as it always has.
    from celery_manager.control.policy import DispatchDenied, validate_dispatch
    if celery_app is None:
        raise DispatchDenied("No Celery executor is configured.", 409)
    config = config or (session.info.get("cm_config") if session is not None else None)
    principal = principal or (session.info.get("cm_principal") if session is not None else None)
    validate_dispatch(config, task_name, args, kwargs, queue=None if _preserve_queue else queue, session=session, principal=principal)
    options: dict = dict(_delivery_options or {})
    allowed_options = {"exchange", "routing_key", "priority", "expires", "headers"}
    if set(options) - allowed_options:
        raise ValueError("Unsupported delivery option")
    if "headers" in options:
        options["headers"] = {k: v for k, v in options["headers"].items() if not str(k).startswith("cm_")}
    if queue:
        options["queue"] = queue
    if countdown is not None:
        options["countdown"] = countdown
    if eta is not None:
        options["eta"] = eta
    initiator = (getattr(principal, "subject", None) or getattr(principal, "username", None)
                 or getattr(username, "subject", None) or username)
    if isinstance(initiator, str) and 0 < len(initiator) <= 255:
        options["headers"] = {**options.get("headers", {}), "cm_initiator": str(initiator)}
    normalized_context = None
    if _run_context is not None:
        from celery_manager.run_context import normalize_context
        normalized_context = normalize_context(_run_context, config)
        options["headers"] = {**options.get("headers", {}), "cm_context": normalized_context}
    result = celery_app.send_task(task_name, args=args, kwargs=kwargs, **options)
    if session is not None:
        # Seed the run row now (the same upsert retry uses) so the dashboard
        # can open the new run's page straight away; the events listener
        # fills in the rest when it hears about the task.
        seeded_run = lock_task_run(session, result.id, seed={
            "task_name": task_name, "status": "queued",
            "args": json.dumps(args), "kwargs": json.dumps(kwargs),
            "queue": queue, "eta": eta, "initiator": initiator,
        })
        from celery_manager.redaction import redact_run
        redact_run(config, seeded_run, celery_app)
        if normalized_context is not None:
            from celery_manager.run_context import merge_storage_context
            merge_storage_context(seeded_run, normalized_context)
        session.commit()
    if session is not None and username is not None:
        from celery_manager.redaction import redact_call
        audit_args, audit_kwargs = redact_call(config, task_name, args, kwargs, celery_app)
        details = {"task_name": task_name, "args": audit_args, "kwargs": audit_kwargs, "delivery_options": json.loads(json.dumps(options, default=str))}
        if queue:
            details["queue"] = queue
        if countdown is not None:
            details["countdown"] = countdown
        if eta is not None:
            details["eta"] = eta.isoformat()
        record_audit(session, username, "start", "task", result.id, details)
    return result.id


def _task_signature(task) -> list[dict] | None:
    """Parameter names/defaults/annotations of a task's run function.

    Best effort: builtins, C extensions and odd callables have no inspectable
    signature, and a registered task must still be listed (the operator can
    type JSON by hand), so any failure is None rather than an error.
    """
    try:
        fn = getattr(task, "run", task)
        params = inspect.signature(fn).parameters.values()
        out = []
        for p in params:
            if p.kind in (p.VAR_POSITIONAL, p.VAR_KEYWORD):
                out.append({"name": p.name, "kind": "var_args" if p.kind is p.VAR_POSITIONAL else "var_kwargs",
                            "required": False, "default": None, "annotation": None})
                continue
            has_default = p.default is not inspect.Parameter.empty
            default = None
            if has_default:
                try:
                    json.dumps(p.default)
                    default = p.default
                except (TypeError, ValueError):
                    default = repr(p.default)
            annotation = None
            if p.annotation is not inspect.Parameter.empty:
                annotation = p.annotation if isinstance(p.annotation, str) else getattr(p.annotation, "__name__", None) or str(p.annotation)
            out.append({
                "name": p.name,
                "kind": "keyword_only" if p.kind is p.KEYWORD_ONLY else "positional",
                "required": not has_default,
                "has_default": has_default,
                "default": default,
                "annotation": annotation,
            })
        return out
    except Exception:  # noqa: BLE001 - introspection must never break the listing
        return None


_ANNOTATION_TO_JSON_TYPE = {
    "str": "string",
    "int": "integer",
    "float": "number",
    "bool": "boolean",
    "list": "array",
    "dict": "object",
}


def infer_args_schema(parameters: list[dict] | None) -> dict | None:
    """Synthesize a lightweight JSON Schema from a task's introspected Python
    parameters/type hints so the dashboard can render typed form fields even
    when no explicit ``args_schemas`` Pydantic model is configured."""
    if not parameters:
        return None
    properties: dict[str, dict] = {}
    required: list[str] = []
    for param in parameters:
        if param.get("kind") in ("var_positional", "var_keyword"):
            continue
        name = param.get("name")
        if not name:
            continue
        ann = (param.get("annotation") or "").strip()
        prop: dict = {"title": name}
        base = ann.split("[", 1)[0].split("|", 1)[0].strip()
        if base in _ANNOTATION_TO_JSON_TYPE:
            prop["type"] = _ANNOTATION_TO_JSON_TYPE[base]
        if param.get("has_default"):
            default_repr = param.get("default")
            try:
                prop["default"] = json.loads(default_repr) if isinstance(default_repr, str) else default_repr
            except (TypeError, ValueError):
                pass
        else:
            required.append(name)
        properties[name] = prop
    if not properties:
        return None
    schema: dict = {"type": "object", "properties": properties}
    if required:
        schema["required"] = required
    return schema


def _default_queue(celery_app: Celery, task, name: str) -> str | None:
    try:
        queue = getattr(task, "queue", None)
        if not queue:
            router = celery_app.amqp.router
            if not router.routes:
                return None
            queue = router.route({}, name).get("queue")
        return getattr(queue, "name", None) or (str(queue) if queue else None)
    except Exception:  # noqa: BLE001
        return None


def list_registered_tasks(celery_app: Celery) -> list[dict]:
    """Tasks registered on the Celery app, minus Celery's own `celery.*` ones."""
    # Import the app's configured task modules (`include`/`imports`), which
    # a web process otherwise never loads; best effort, the listing is still
    # useful without them.
    try:
        celery_app.loader.import_default_modules()
    except Exception:  # noqa: BLE001, S110
        pass
    items = []
    for name in sorted(celery_app.tasks.keys()):
        if name.startswith("celery."):
            continue
        task = celery_app.tasks[name]
        try:
            doc = inspect.getdoc(task) or ""
        except Exception:  # noqa: BLE001
            doc = ""
        items.append({
            "name": name,
            "signature": _task_signature(task),
            "queue": _default_queue(celery_app, task, name),
            "doc": doc.strip().splitlines()[0] if doc.strip() else None,
        })
    return items


def cancel_task(
    celery_app: Celery,
    task_id: str,
    terminate: bool = False,
    session=None,
    username: str | None = None,
    mode: str | None = None,
    signal: str | None = None,
) -> None:
    """Cancel a run. `mode`:

    - `cooperative`: only flag the run; the task stops itself when it next
      calls `cancel_requested()`, `raise_if_cancelled()` or `report_progress()`.
      A finished run is refused (`DispatchDenied`, 409); a queued one also
      gets a stored revoke, so it is dropped when a worker picks it up.
    - `revoke` (default): a queued task never starts.
    - `terminate`: also signal a running one (`signal`: SIGTERM by default,
      SIGUSR1 for Celery's soft time limit, SIGKILL).

    Revokes are stored (`revoked_tasks`) so a restarted worker is told again.
    Pass `session` and `username` to record the action in the audit log; see
    `start_task` above for why they're optional.
    """
    mode = mode or ("terminate" if terminate else "revoke")
    if mode not in CANCEL_MODES:
        raise ValueError(f"mode must be one of {', '.join(CANCEL_MODES)}")
    if signal is not None and (mode != "terminate" or signal not in TERMINATE_SIGNALS):
        raise ValueError(f"signal applies to terminate and must be one of {', '.join(TERMINATE_SIGNALS)}")
    if mode == "cooperative":
        run = get_task_run(session, task_id) if session is not None else None
        if run is None:
            raise TaskRunNotFound(f"no task run found for {task_id}")
        _require_celery_origin(run)
        if run.status in FINISHED_STATUSES:
            from celery_manager.control.policy import DispatchDenied
            raise DispatchDenied(f"The run has already finished ({run.status}).", 409)
        queued = run.status == "queued"
        run.cancel_requested_at = datetime.now(timezone.utc)
        run.cancel_requested_by = username
        session.commit()
        if queued:
            _remember(session, [task_id], False, username)
        if username is not None:
            record_audit(session, username, "cancel", "task", task_id, {"mode": mode})
        return
    terminate = mode == "terminate"
    if session is not None:
        _require_celery_origin(get_task_run(session, task_id))
    elif task_id.startswith("external:"):
        from celery_manager.control.policy import DispatchDenied
        raise DispatchDenied("External observations cannot be revoked through Celery.", 409)
    if celery_app is None:
        from celery_manager.control.policy import DispatchDenied
        raise DispatchDenied("No Celery executor is configured.", 409)
    celery_app.control.revoke(task_id, terminate=terminate, **({"signal": signal} if signal else {}))
    if session is not None:
        _remember(session, [task_id], terminate, username, signal=signal if terminate else None)
    if session is not None and username is not None:
        details = {"terminate": terminate}
        if signal:
            details["signal"] = signal
        record_audit(session, username, "cancel", "task", task_id, details)


CANCEL_MODES = ("cooperative", "revoke", "terminate")
TERMINATE_SIGNALS = ("SIGTERM", "SIGUSR1", "SIGKILL")
# A cooperative cancel of a run in one of these is refused.
FINISHED_STATUSES = frozenset({"succeeded", "failed", "cancelled", "revoked", "skipped", "interrupted", "lost"})


def _remember(session, task_ids, terminate, username, signal=None):
    """Store the revokes; a storage failure never undoes the broadcast."""
    from celery_manager.control.revokes import remember_revokes
    config = session.info.get("cm_config")
    try:
        remember_revokes(session, task_ids, terminate=terminate, username=username, signal=signal,
                         retention_hours=getattr(config, "revoke_retention_hours", 48))
        session.commit()
    except Exception:
        session.rollback()
        logger.exception("celery-manager: revokes could not be stored; a restarted worker may run them")


class ArgumentsRedacted(ValueError):
    """The stored arguments were redacted, so the run cannot be replayed from them."""


def retry_task(
    celery_app: Celery,
    session,
    task_id: str,
    username: str,
    args: list | None = None,
    kwargs: dict | None = None,
    *,
    countdown: float | None = None,
) -> str:
    """Re-run a task, by default with its original args/kwargs; pass
    args/kwargs to override them.

    Raises `TaskRunNotFound` if `task_id` names no stored run (the REST layer
    turns that into a 404), and a plain `ValueError` if the stored args or
    kwargs cannot be decoded — see `_decode_stored_call_argument` for why
    that is refused rather than guessed at.

    Also stamps the new dispatch's row with `retried_from_id`, so the retry
    chain is visible on the detail view immediately — before any Celery event
    for the new task_id has been received, which in the documented topology
    (a separate `celery-manager events` process) may be seconds away or, if
    the listener isn't running at all, never.
    """
    run = get_task_run(session, task_id)
    if run is None:
        raise TaskRunNotFound(f"no task run found for {task_id}")

    _require_celery_origin(run)
    if run.args_redacted and (args is None or kwargs is None):
        raise ArgumentsRedacted("this run's arguments were redacted; supply both args and kwargs explicitly to retry it")
    final_args = args if args is not None else _decode_stored_call_argument(run.args, "args", task_id, [])
    final_kwargs = kwargs if kwargs is not None else _decode_stored_call_argument(run.kwargs, "kwargs", task_id, {})

    edited = args is not None or kwargs is not None
    from celery_manager.control.policy import validate_dispatch
    config = session.info.get("cm_config")
    principal = session.info.get("cm_principal")
    validate_dispatch(config, run.task_name, final_args, final_kwargs, edited=edited,
                      session=session, principal=principal)
    from celery_manager.run_context import context_for_run
    run_context = context_for_run(run, config)
    new_id = start_task(celery_app, run.task_name, final_args, final_kwargs,
                        username=username, countdown=countdown, config=config, principal=principal, _run_context=run_context)

    # Upsert, never check-then-insert. `task_runs.task_id` is UNIQUE, and by
    # the time send_task() returns, two other writers may already be racing
    # us for this brand-new uuid: the events listener (task-sent /
    # task-received) and, if the worker is quick, the `@track` decorator's
    # `started` row. The previous version *checked* for an existing row and
    # then inserted, which only narrowed the window — a row landing between
    # the check and the commit still raised IntegrityError, so the dashboard's
    # retry button returned 500 for a retry that had in fact been dispatched,
    # and the lineage was lost. `lock_task_run` makes the insert itself
    # tolerate a concurrent one (see db/runs.py), which also covers
    # bulk_retry, whose next item used to fail on the poisoned session.
    #
    # Why not pre-assign the uuid and write the lineage row *before*
    # dispatching? It would close the window from the other side, but a
    # dispatch that then fails would leave a phantom `queued` run behind, and
    # it changes the send_task call every caller and test asserts on. The
    # upsert is sufficient on its own.
    #
    # Only `retried_from_id` is forced on an existing row. The listener owns
    # status/queue/worker and the decorator owns the outcome, and both know
    # more than we do; the seed values are create-only, so the dashboard has
    # something to show for the new run in the meantime without ever
    # restating `queued` over a run that has already started or finished.
    def record_lineage():
        new_run = lock_task_run(session, new_id, seed={
            "task_name": run.task_name,
            "status": "queued",
            "args": json.dumps(final_args),
            "kwargs": json.dumps(final_kwargs),
            "initiator": getattr(principal, "subject", None) or getattr(username, "subject", None) or str(username),
        })
        from celery_manager.redaction import redact_run
        redact_run(config, new_run, celery_app)
        if run_context is not None:
            from celery_manager.run_context import merge_storage_context
            merge_storage_context(new_run, run_context)
        new_run.retried_from_id = task_id

    # record_audit commits, which flushes the row above with it — but commit
    # explicitly rather than relying on that, so the lineage is durable even
    # if auditing is ever made optional here the way it is in start_task.
    # The task is already dispatched at this point, so a database deadlock
    # (see `commit_with_deadlock_retry`) restarts only this write, never the
    # dispatch.
    commit_with_deadlock_retry(session, record_lineage)
    details: dict = {"new_task_id": new_id}
    if edited:
        # Record what was actually sent: an edited retry is a different call
        # from the one the run stored, and the audit log is the only place
        # that difference is kept.
        from celery_manager.redaction import redact_call
        audit_args, audit_kwargs = redact_call(config, run.task_name, final_args, final_kwargs, celery_app)
        details.update({"args_edited": True, "args": audit_args, "kwargs": audit_kwargs})
    record_audit(session, username, "retry", "task", task_id, details)
    return new_id


# Most runs one bulk retry may dispatch. Above this the request is refused,
# not truncated, for the same reason as MAX_BULK_CANCEL.
MAX_BULK_RETRY = 500


class BulkRetryRejected(ValueError):
    """The batch is too large or repeats an id; nothing was dispatched."""


def bulk_retry(
    celery_app: Celery,
    session,
    task_ids: list[str],
    username: str,
    *,
    dry_run: bool = False,
    rate_per_minute: float | None = None,
) -> list[str]:
    """Re-dispatch each stored run. With `dry_run`, validate the whole batch
    exactly as a real retry would (unknown ids, origin, dispatch policy) and
    return the ids that would be retried, publishing nothing.

    When `rate_per_minute` is given, retries are staggered via Celery's
    `countdown` (`i * 60 / rate_per_minute` seconds) so a large replay does
    not overwhelm downstream services."""
    from celery_manager.run_context import context_for_run
    if len(task_ids) > MAX_BULK_RETRY:
        raise BulkRetryRejected(f"bulk retry is limited to {MAX_BULK_RETRY} runs at a time")
    if len(set(task_ids)) != len(task_ids):
        raise BulkRetryRejected("bulk retry ids must be unique")
    if rate_per_minute is not None and (not isinstance(rate_per_minute, (int, float)) or isinstance(rate_per_minute, bool) or rate_per_minute <= 0):
        raise BulkRetryRejected("rate_per_minute must be a positive number")
    for task_id in task_ids:
        candidate = get_task_run(session, task_id)
        if candidate is None:
            raise TaskRunNotFound(f"no task run found for {task_id}")
        _require_celery_origin(candidate)
        if candidate.args_redacted:
            raise ArgumentsRedacted(
                f"stored arguments for {task_id} were redacted; retry this run individually with explicit args/kwargs"
            )
        context_for_run(candidate, session.info.get("cm_config"))
        args = _decode_stored_call_argument(candidate.args, "args", task_id, [])
        kwargs = _decode_stored_call_argument(candidate.kwargs, "kwargs", task_id, {})
        if session.info.get("cm_config") is not None:
            from celery_manager.control.policy import validate_dispatch
            validate_dispatch(session.info["cm_config"], candidate.task_name, args, kwargs,
                              session=session, principal=session.info.get("cm_principal"))
    if dry_run:
        return list(task_ids)
    step = (60.0 / float(rate_per_minute)) if rate_per_minute else 0.0
    dispatched: list[str] = []
    for idx, task_id in enumerate(task_ids):
        delay = round(idx * step, 3) if (step and idx > 0) else None
        dispatched.append(retry_task(celery_app, session, task_id, username, countdown=delay))
    return dispatched


# Bulk cancel. A run in one of these statuses may still be stopped; anything
# else (succeeded/failed/revoked/skipped) has nothing left to cancel and is
# reported as skipped. `retried` counts as live: Celery will run the same
# task_id again, and revoking it prevents that.
CANCELLABLE_STATUSES = ("queued", "started", "retried")

# Most runs one bulk cancel may touch. Above this the request is refused, not
# truncated: cancelling an arbitrary first-N of a larger set is a destructive
# action whose scope the operator didn't choose. Narrow the filter instead.
MAX_BULK_CANCEL = 1000

# Task ids per revoke broadcast. `control.revoke` takes a list, so this is the
# same primitive `cancel_task` uses, sent in chunks so 1,000 ids is ten
# broadcasts rather than one enormous message or a thousand tiny ones.
_REVOKE_CHUNK = 100


class BulkCancelTooLarge(ValueError):
    """The selection exceeds MAX_BULK_CANCEL; nothing was revoked."""

    def __init__(self, count: int):
        self.count = count
        super().__init__(
            f"{count} runs match; bulk cancel is limited to {MAX_BULK_CANCEL} at a time. "
            "Narrow the filter and try again."
        )


def bulk_cancel(
    celery_app: Celery,
    session,
    *,
    username: str,
    task_ids: list[str] | None = None,
    filters: dict | None = None,
    terminate: bool = False,
    dry_run: bool = False,
) -> dict:
    """Revoke many runs, chosen either by id or by the task-list filters.

    Exactly one of `task_ids` / `filters` should be given (task_ids wins if
    both are). With `filters`, the same `_apply_task_filters` chain the list
    uses selects the rows — so "cancel all matching" means exactly the rows
    the operator is looking at — narrowed to `CANCELLABLE_STATUSES`.

    With `task_ids`, ids we have no row for are reported as `unknown` and not
    revoked: bulk actions only touch runs the operator could see. (The
    single-run cancel endpoint still revokes any id it is given.)

    Like `cancel_task`, this only *asks* workers to revoke; the run's status
    changes when the worker's task-revoked event comes back through the
    listener. `dry_run=True` returns the same counts without revoking or
    auditing, which is how the dashboard shows "Cancel 37 matching" before
    the operator confirms.

    Raises `BulkCancelTooLarge` (before revoking anything) when more than
    `MAX_BULK_CANCEL` runs would be cancelled or ids were sent.
    """
    if task_ids is not None:
        ids = list(dict.fromkeys(task_ids))  # de-dupe, keep order
        if len(ids) > MAX_BULK_CANCEL:
            raise BulkCancelTooLarge(len(ids))
        for run in session.query(TaskRun).filter(TaskRun.task_id.in_(ids)).all() if ids else []:
            _require_celery_origin(run)
        rows = session.query(TaskRun.task_id, TaskRun.status).filter(TaskRun.task_id.in_(ids)).all() if ids else []
        status_by_id = dict(rows)
        targets = [i for i in ids if status_by_id.get(i) in CANCELLABLE_STATUSES]
        unknown = [i for i in ids if i not in status_by_id]
        skipped = len(ids) - len(targets) - len(unknown)
    else:
        query = _apply_task_filters(session.query(TaskRun), **(filters or {}))
        query = query.filter(TaskRun.status.in_(CANCELLABLE_STATUSES), TaskRun.source == "celery")
        count = query.count()
        if count > MAX_BULK_CANCEL:
            raise BulkCancelTooLarge(count)
        targets = [run.task_id for run in query.order_by(TaskRun.id).all()]
        unknown = []
        skipped = 0

    result = {
        "revoked": 0 if dry_run else len(targets),
        "matched": len(targets),
        "skipped_finished": skipped,
        "unknown": len(unknown),
        "limit": MAX_BULK_CANCEL,
        "dry_run": dry_run,
    }
    if dry_run or not targets:
        return result

    for start in range(0, len(targets), _REVOKE_CHUNK):
        celery_app.control.revoke(targets[start:start + _REVOKE_CHUNK], terminate=terminate)
    _remember(session, targets, terminate, username)

    record_audit(session, username, "cancel_bulk", "task", "filter" if task_ids is None else "selection", {
        "terminate": terminate,
        "revoked": len(targets),
        "skipped_finished": skipped,
        "unknown": len(unknown),
        "filter": None if task_ids is not None else {
            k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in (filters or {}).items()
            if v is not None and k != "q_args" and (k != "q_mode" or (filters or {}).get("q"))
        },
        "task_ids": targets,
    })
    return result


def _require_celery_origin(run):
    from celery_manager.control.policy import DispatchDenied
    if run is not None and run.source != "celery":
        raise DispatchDenied("External observations are read-only; execution belongs to the host application.", 409)
