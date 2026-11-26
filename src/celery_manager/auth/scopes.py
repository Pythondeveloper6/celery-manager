"""API token scopes. A token with a non-empty scope list may only use routes
that declare one of its scopes; an empty list means everything its role
allows. Routes declare scopes with ``require_role(role, scope=...)``."""
from __future__ import annotations

FLOWER_READ = "flower:read"
TASKS_READ = "tasks:read"

SCOPES: tuple[str, ...] = (
    FLOWER_READ,
    TASKS_READ,
    "tasks:start",
    "tasks:cancel",
    "workers:control",
    "schedules:write",
)

# Declared by a write route no scope grants (user, alert, queue and settings
# administration): a token with a scope list is refused there.
NO_SCOPE = "-"


def validate_scopes(scopes) -> list[str]:
    if isinstance(scopes, str) or not isinstance(scopes, (list, tuple)):
        raise ValueError("scopes must be a list")  # noqa: TRY004
    unknown = sorted({str(s) for s in scopes} - set(SCOPES))
    if unknown:
        raise ValueError(f"unknown scope(s) {', '.join(unknown)}; expected: {', '.join(SCOPES)}")
    return list(dict.fromkeys(scopes))


def read_scope_for(path: str) -> str:
    """The scope a read route needs: Flower-shaped reads need flower:read,
    every other read needs tasks:read."""
    path = path.replace("/api/v1/", "/api/", 1)
    return FLOWER_READ if path.startswith("/api/flower/") or path == "/api/flower" else TASKS_READ
