"""Redaction of task arguments, results, exceptions and tracebacks.

Every writer that stores a call or its outcome (decorator, events listener,
publish hook, `start_task`, reconciler, audit details, queue browser) goes
through the functions here, so one policy applies everywhere:

1. Values under a sensitive key (`CeleryManagerConfig.sensitive_keys`, regular
   expressions matched anywhere in the key, case-insensitively), or under a
   per-task path from `@track(redact_kwargs=...)` or
   `CeleryManagerConfig.redact_tasks`, become `[redacted]`.
2. Text (strings inside arguments, results, exceptions, tracebacks) is scrubbed
   of `key=value` / `key: value` pairs for those keys, bearer/basic
   credentials and signed-URL query parameters.
3. `payload_redactor(kind, task_name, value)` has the last word. If it raises,
   the value is withheld rather than stored unredacted.

All of it is idempotent, so a value redacted by one writer is left alone by
the next.
"""
from __future__ import annotations

import functools
import json
import logging
import re

logger = logging.getLogger(__name__)

PLACEHOLDER = "[redacted]"
WITHHELD = "[redaction failed; value withheld]"
DEFAULT_SENSITIVE_KEYS = (
    "password", "passwd", "secret", "token", "authorization", "cookie", "api.?key", "credential",
    "signature",
)
KINDS = ("args", "kwargs", "result", "exception", "traceback")
_BEARER = re.compile(r"(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=-]{6,}")
# celery-manager's own API tokens (`cmk_` + 43 URL-safe characters), wherever
# they appear, not only after a sensitive key or `Bearer`.
_API_TOKEN = re.compile(r"\bcmk_[A-Za-z0-9_-]{20,}")


@functools.lru_cache(maxsize=32)
def _patterns(keys: tuple[str, ...]):
    if not keys:
        return None, None
    union = "|".join(f"(?:{key})" for key in keys)
    key_re = re.compile(union, re.IGNORECASE)
    # `token=abc`, `"token": "abc"`, `Authorization: Bearer abc`, `?sig=abc`
    text_re = re.compile(
        r"(?i)((?:" + union + r")[\w-]*[\"']?\s*[:=]\s*[\"']?)(?!(?:(?:bearer|basic)\s+)?\[redacted\])(?:(?:bearer|basic)\s+)?[^\s,\"'&}\]]+"
    )
    return key_re, text_re


def _keys(config) -> tuple[str, ...]:
    return tuple(getattr(config, "sensitive_keys", DEFAULT_SENSITIVE_KEYS) or ()) if config is not None else DEFAULT_SENSITIVE_KEYS


def scrub_text(text: str, config=None, secrets: tuple[str, ...] = ()) -> str:
    """Scrub credentials out of free text; `secrets` are literal values to drop."""
    _, text_re = _patterns(_keys(config))
    text = _BEARER.sub(lambda m: m.group(1) + " " + PLACEHOLDER, text)
    text = _API_TOKEN.sub(PLACEHOLDER, text)
    if text_re is not None:
        text = text_re.sub(lambda m: m.group(1) + PLACEHOLDER, text)
    for secret in secrets:
        text = text.replace(secret, PLACEHOLDER)
    return text


def _walk(value, config, key_re, paths, path, secrets):
    if isinstance(value, dict):
        out = {}
        for key, item in value.items():
            here = path + (str(key),)
            if ".".join(here) in paths or (key_re is not None and key_re.search(str(key))):
                _collect(item, secrets)
                out[key] = PLACEHOLDER
            else:
                out[key] = _walk(item, config, key_re, paths, here, secrets)
        return out
    if isinstance(value, (list, tuple)):
        return [_walk(item, config, key_re, paths, path, secrets) for item in value]
    if isinstance(value, str):
        return scrub_text(value, config)
    return value


def _collect(value, secrets: list) -> None:
    """Remember redacted strings so they can be dropped from exception text too."""
    if isinstance(value, str) and len(value) >= 4 and value != PLACEHOLDER:
        secrets.append(value)
    elif isinstance(value, dict):
        for item in value.values():
            _collect(item, secrets)
    elif isinstance(value, (list, tuple)):
        for item in value:
            _collect(item, secrets)


def _apply_hook(config, kind, task_name, value):
    hook = getattr(config, "payload_redactor", None)
    if hook is None:
        return value, False
    try:
        result = hook(kind, task_name, value)
        if kind in ("args", "kwargs"):
            expected = list if kind == "args" else dict
            if not isinstance(result, expected):
                raise TypeError(f"payload_redactor must return a {expected.__name__} for {kind}")
        elif not isinstance(result, str):
            raise TypeError("payload_redactor must return a string")
        return result, result != value
    except Exception:  # noqa: BLE001 - a failing redactor withholds, never stores raw
        logger.warning("celery-manager: payload_redactor failed; value withheld")
        return ([WITHHELD] if kind == "args" else {"withheld": WITHHELD} if kind == "kwargs" else WITHHELD), True


def _redact_json(text, kind, config, task_name, rule, secrets):
    """`(new_text, changed)` for a stored args/kwargs JSON document."""
    if not isinstance(text, str):
        return text, False
    key_re, _ = _patterns(_keys(config))
    all_args, paths = rule
    try:
        value = json.loads(text)
    except ValueError:
        # A truncated repr from an event: scrub as text, cannot be walked.
        # Under a rule that redacts the whole value it is replaced instead.
        if (kind == "args" and all_args) or (kind == "kwargs" and getattr(rule, "all_kwargs", False)):
            return PLACEHOLDER, text != PLACEHOLDER
        new = scrub_text(text, config)
        new, hooked = _apply_text_hook(config, kind, task_name, new)
        return new, new != text or hooked
    if kind == "args" and all_args and isinstance(value, list):
        _collect(value, secrets)
        new_value = [PLACEHOLDER] * len(value)
    elif kind == "kwargs" and getattr(rule, "all_kwargs", False) and isinstance(value, dict):
        new_value = _redact_all_kwargs(value, secrets)
    else:
        new_value = _walk(value, config, key_re, paths if kind == "kwargs" else (), (), secrets)
    new_value, hooked = _apply_hook(config, kind, task_name, new_value)
    if new_value == value and not hooked:
        return text, False
    return json.dumps(new_value, default=repr), True


def _apply_text_hook(config, kind, task_name, text):
    hook = getattr(config, "payload_redactor", None)
    if hook is None:
        return text, False
    try:
        result = hook(kind, task_name, text)
        if not isinstance(result, str):
            raise TypeError
        return result, result != text
    except Exception:  # noqa: BLE001
        logger.warning("celery-manager: payload_redactor failed; value withheld")
        return WITHHELD, True


_RULE_KEYS = {"args", "kwargs", "result", "store_args"}


def validate_task_rules(rules) -> None:
    """Check `CeleryManagerConfig.redact_tasks`; raises ValueError."""
    if not isinstance(rules, dict):
        raise ValueError("redact_tasks must be a dict of glob -> rule")  # noqa: TRY004 - config errors are ValueError
    for pattern, rule in rules.items():
        if not isinstance(pattern, str) or not pattern:
            raise ValueError("redact_tasks keys must be non-empty glob strings")
        if not isinstance(rule, dict):
            raise ValueError(f"redact_tasks[{pattern!r}] must be a dict")  # noqa: TRY004
        unknown = set(rule) - _RULE_KEYS
        if unknown:
            raise ValueError(f"redact_tasks[{pattern!r}] has unknown keys {sorted(unknown)}; "
                             f"use {', '.join(sorted(_RULE_KEYS))}")
        for key in ("args", "result", "store_args"):
            if key in rule and not isinstance(rule[key], bool):
                raise ValueError(f"redact_tasks[{pattern!r}][{key!r}] must be True or False")
        paths = rule.get("kwargs", ())
        if paths is not True and (isinstance(paths, str) or not all(isinstance(p, str) for p in paths)):
            raise ValueError(f"redact_tasks[{pattern!r}]['kwargs'] must be a sequence of key paths or True")


class Rule(tuple):
    """`(redact_args, redact_kwargs paths)`, plus the rest of a matched rule.

    A tuple so callers that unpack `task_rule()` keep working.
    """

    def __new__(cls, args=False, paths=frozenset(), *, all_kwargs=False, result=False, store_args=True, known=True):
        rule = super().__new__(cls, (bool(args), frozenset(paths)))
        rule.all_kwargs, rule.result, rule.store_args, rule.known = all_kwargs, result, store_args, known
        return rule


def _decorator_rule(task_name, app):
    try:
        from celery import current_app
        # `_tasks`, not `.tasks`: reading the public property finalizes the app
        task = (app or current_app)._tasks.get(task_name)
        options = getattr(getattr(task, "run", None), "_cm_redaction", None)
    except Exception:  # noqa: BLE001 - an unknown task just gets the global rules
        options = None
    return options if isinstance(options, tuple) and len(options) == 2 else None


def resolve_rule(task_name, app=None, config=None) -> Rule:
    """The redaction rule for `task_name`, in this order: every matching
    `config.redact_tasks` glob, then the `@track` options registered in this
    process (merged: either can only add redaction), then, for a name neither
    knows and `redact_unknown_tasks == "all"`, placeholders for every value."""
    from fnmatch import fnmatchcase

    args, paths, all_kwargs, result, store_args, known = False, set(), False, False, True, False
    if task_name:
        for pattern, rule in (getattr(config, "redact_tasks", None) or {}).items():
            if fnmatchcase(task_name, pattern):
                known = True
                args = args or bool(rule.get("args"))
                kwargs = rule.get("kwargs", ())
                if kwargs is True:
                    all_kwargs = True
                else:
                    paths.update(kwargs)
                result = result or bool(rule.get("result"))
                store_args = store_args and rule.get("store_args", True)
    decorated = _decorator_rule(task_name, app)
    if decorated is not None:
        known = True
        args = args or decorated[0]
        paths.update(decorated[1])
    if not known and task_name and getattr(config, "redact_unknown_tasks", "global") == "all":
        return Rule(True, frozenset(), all_kwargs=True, known=False)
    return Rule(args, frozenset(paths), all_kwargs=all_kwargs, result=result, store_args=store_args, known=known)


def task_rule(task_name, app=None, config=None) -> tuple[bool, frozenset]:
    """Per-task `(redact_args, redact_kwargs paths)` from configuration and `@track`."""
    return resolve_rule(task_name, app, config)


def _redact_all_kwargs(value, secrets):
    if not isinstance(value, dict):
        return value
    _collect(value, secrets)
    return {key: PLACEHOLDER for key in value}


_PAYLOAD = ("args", "kwargs", "exception", "traceback", "result_repr", "progress_message")


def redact_fields(config, task_name, fields: dict, app=None) -> dict:
    """Return `fields` (TaskRun column values) with every payload column redacted.

    Sets `args_redacted=True` when the stored arguments differ from the call.
    """
    if not any(k in fields for k in _PAYLOAD):
        return fields
    out = dict(fields)
    rule = resolve_rule(task_name, app, config)
    secrets: list[str] = []
    changed = False
    if not rule.store_args:
        # Nothing of the call is kept; the flag says so (and blocks a retry
        # that would silently resend empty arguments).
        for kind, empty in (("args", "[]"), ("kwargs", "{}")):
            if kind in out:
                _collect_text(out[kind], secrets)
                out[kind] = empty
                changed = True
    for kind in ("args", "kwargs"):
        if out.get(kind) is not None:
            out[kind], did = _redact_json(out[kind], kind, config, task_name, rule, secrets)
            changed = changed or did
    if rule.result and isinstance(out.get("result_repr"), str) and out["result_repr"] != PLACEHOLDER:
        out["result_repr"] = PLACEHOLDER
    for kind, column in (("result", "result_repr"), ("exception", "exception"), ("traceback", "traceback")):
        if isinstance(out.get(column), str):
            text = scrub_text(out[column], config, tuple(secrets))
            out[column], _ = _apply_text_hook(config, kind, task_name, text)
    if isinstance(out.get("progress_message"), str):
        out["progress_message"] = scrub_text(out["progress_message"], config, tuple(secrets))
    if changed:
        out["args_redacted"] = True
    return out


def _collect_text(text, secrets):
    if isinstance(text, str):
        try:
            _collect(json.loads(text), secrets)
        except ValueError:
            pass


_COLUMNS = _PAYLOAD


def redact_run(config, run, app=None) -> None:
    """Redact a `TaskRun` in place (listener, reconciler, publish hook, seeds)."""
    current = {c: getattr(run, c) for c in _COLUMNS}
    for column, value in redact_fields(config, run.task_name, current, app).items():
        if column == "args_redacted":
            run.args_redacted = True
        elif value != current[column]:
            setattr(run, column, value)


def redact_call(config, task_name, args, kwargs, app=None):
    """Redact an in-memory call (audit details): `(args, kwargs)`."""
    out = redact_fields(config, task_name, {"args": json.dumps(args, default=repr), "kwargs": json.dumps(kwargs, default=repr)}, app)
    return json.loads(out["args"]), json.loads(out["kwargs"])


def redact_text(config, kind, task_name, text):
    return _apply_text_hook(config, kind, task_name, scrub_text(text, config))[0] if isinstance(text, str) else text


def view_fields(config, role, args, kwargs, traceback, result=None, exception=None) -> dict:
    """The payload columns as `role` may see them.

    Roles below `args_view_role` get the masked shape (counts and types, never
    values); roles below `traceback_view_role`, `result_view_role` and
    `exception_view_role` get `None` for that value. Keys: `args`, `kwargs`,
    `traceback`, `result`, `exception` and an `*_restricted` flag for each of
    `args`, `traceback`, `result` and `exception`.
    """
    from celery_manager.auth.roles import role_allows
    from celery_manager.control.masking import mask_call

    see_args = role_allows(role, config.args_view_role)
    see_trace = role_allows(role, config.traceback_view_role)
    see_result = role_allows(role, getattr(config, "result_view_role", "viewer"))
    see_exception = role_allows(role, getattr(config, "exception_view_role", "viewer"))
    if not see_args:
        def decode(text, empty):
            try:
                return json.loads(text)
            except (TypeError, ValueError):
                return text if text else empty
        masked = mask_call(decode(args, []), decode(kwargs, {}))
        args, kwargs = json.dumps(masked["args"]), json.dumps(masked["kwargs"])
    return {
        "args": args, "kwargs": kwargs,
        "traceback": traceback if see_trace else None,
        "result": result if see_result else None,
        "exception": exception if see_exception else None,
        "args_restricted": not see_args, "traceback_restricted": not see_trace,
        "result_restricted": not see_result, "exception_restricted": not see_exception,
    }


def view_payload(config, role, args, kwargs, traceback):
    """Deprecated tuple form of `view_fields`, kept for one release:
    `(args, kwargs, traceback, args_restricted, traceback_restricted)`."""
    view = view_fields(config, role, args, kwargs, traceback)
    return view["args"], view["kwargs"], view["traceback"], view["args_restricted"], view["traceback_restricted"]
