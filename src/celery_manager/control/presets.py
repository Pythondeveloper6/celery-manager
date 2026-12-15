"""Saved task dispatch presets stored in ``app_settings``.

Presets let developers and operators save reusable parameter bundles
(``task_name``, ``args``, ``kwargs``, ``queue``, ``description``) for the
dashboard's Start Task workflow without requiring a new database table.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone

from celery_manager.control.audit import record as record_audit
from celery_manager.db.models import AppSetting

PRESETS_KEY = "task_presets"
MAX_PRESETS = 200
MAX_NAME_LENGTH = 100


def _load(session) -> dict[str, dict]:
    row = session.get(AppSetting, PRESETS_KEY)
    if row is None or not row.value:
        return {}
    try:
        parsed = json.loads(row.value)
        return parsed if isinstance(parsed, dict) else {}
    except ValueError:
        return {}


def _save(session, presets: dict[str, dict], username: str) -> None:
    now = datetime.now(timezone.utc)
    row = session.get(AppSetting, PRESETS_KEY)
    encoded = json.dumps(presets, sort_keys=True)
    if row is None:
        session.add(AppSetting(key=PRESETS_KEY, value=encoded, updated_at=now, updated_by=str(username)))
    else:
        row.value, row.updated_at, row.updated_by = encoded, now, str(username)
    session.commit()


def list_presets(session, *, task_name: str | None = None) -> list[dict]:
    """Return saved presets, sorted by name, optionally filtered to one task."""
    presets = _load(session)
    items = []
    for name in sorted(presets):
        entry = presets[name]
        if not isinstance(entry, dict):
            continue
        if task_name and entry.get("task_name") != task_name:
            continue
        items.append({"name": name, **entry})
    return items


def save_preset(
    session,
    *,
    name: str,
    task_name: str,
    args: list | None = None,
    kwargs: dict | None = None,
    queue: str | None = None,
    description: str | None = None,
    username: str,
) -> dict:
    """Create or update a named task preset."""
    clean_name = (name or "").strip()
    if not clean_name or len(clean_name) > MAX_NAME_LENGTH:
        raise ValueError(f"preset name must be between 1 and {MAX_NAME_LENGTH} characters")
    if "/" in clean_name:
        raise ValueError("preset name cannot contain '/'")
    clean_task = (task_name or "").strip()
    if not clean_task:
        raise ValueError("task_name is required")
    final_args = list(args) if args is not None else []
    final_kwargs = dict(kwargs) if kwargs is not None else {}

    presets = _load(session)
    if clean_name not in presets and len(presets) >= MAX_PRESETS:
        raise ValueError(f"at most {MAX_PRESETS} task presets can be stored")
    now = datetime.now(timezone.utc).isoformat()
    existing = presets.get(clean_name) if isinstance(presets.get(clean_name), dict) else {}
    entry = {
        "task_name": clean_task,
        "args": final_args,
        "kwargs": final_kwargs,
        "queue": (queue or "").strip() or None,
        "description": (description or "").strip()[:500] or None,
        "created_by": existing.get("created_by") or str(username),
        "created_at": existing.get("created_at") or now,
        "updated_by": str(username),
        "updated_at": now,
    }
    presets[clean_name] = entry
    _save(session, presets, username)
    record_audit(session, username, "preset_save", "task_preset", clean_name, {"task_name": clean_task})
    return {"name": clean_name, **entry}


def delete_preset(session, name: str, username: str) -> bool:
    """Delete a saved preset by name. Returns True if it existed."""
    presets = _load(session)
    if name not in presets:
        return False
    removed = presets.pop(name)
    _save(session, presets, username)
    record_audit(
        session,
        username,
        "preset_delete",
        "task_preset",
        name,
        {"task_name": removed.get("task_name") if isinstance(removed, dict) else None},
    )
    return True
