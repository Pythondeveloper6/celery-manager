"""Outbound calls per target (celery_manager.contrib.http), for the
analytics route and the external_* alert kinds.

Summary rows (written past the per-attempt cap) count as their `calls`;
percentiles come from detail rows only, which carry one duration each."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from statistics import quantiles

from sqlalchemy import case, func

from celery_manager.db.external import ExternalCall

SUMMARY_KIND = "%:summary"
MAX_SAMPLES = 50_000


def call_count():
    return func.coalesce(ExternalCall.calls, 1)


def error_count():
    failed = case((ExternalCall.error.isnot(None) | (ExternalCall.status >= 400), 1), else_=0)
    return func.coalesce(ExternalCall.errors, failed)


def _percentile(values, q):
    if not values:
        return None
    if len(values) == 1:
        return round(values[0], 1)
    return round(quantiles(values, n=100, method="inclusive")[q - 1], 1)


def target_stats(session, since: datetime, until: datetime | None = None) -> list[dict]:
    """Per target: calls, errors, 429 responses, total and maximum time,
    and p50/p95 latency over the window, busiest first."""
    until = until or datetime.now(timezone.utc)
    window = (ExternalCall.at >= since, ExternalCall.at <= until)
    rows = (session.query(ExternalCall.target, func.sum(call_count()), func.sum(error_count()),
                          func.sum(case((ExternalCall.status == 429, 1), else_=0)),
                          func.sum(ExternalCall.duration_ms),
                          func.max(func.coalesce(ExternalCall.max_ms, ExternalCall.duration_ms)))
            .filter(*window).group_by(ExternalCall.target).all())
    samples: dict[str, list[float]] = {}
    for target, duration in (session.query(ExternalCall.target, ExternalCall.duration_ms)
                             .filter(*window, ~ExternalCall.kind.like(SUMMARY_KIND))
                             .order_by(ExternalCall.at.desc()).limit(MAX_SAMPLES)):
        samples.setdefault(target, []).append(duration)
    out = []
    for target, calls, errors, throttled, total, longest in rows:
        values = samples.get(target, [])
        calls = int(calls or 0)
        out.append({
            "target": target, "calls": calls, "errors": int(errors or 0), "status_429": int(throttled or 0),
            "error_rate": round((errors or 0) / calls, 4) if calls else None,
            "total_ms": round(total or 0, 1), "max_ms": round(longest, 1) if longest is not None else None,
            "p50_ms": _percentile(values, 50), "p95_ms": _percentile(values, 95), "sampled_calls": len(values),
        })
    return sorted(out, key=lambda r: (-r["calls"], r["target"]))


def external_overview(session, hours: int = 24, now: datetime | None = None) -> dict:
    now = now or datetime.now(timezone.utc)
    since = now - timedelta(hours=hours)
    return {"hours": hours, "since": since.isoformat(), "until": now.isoformat(),
            "targets": target_stats(session, since, now)}


def run_summary(session, task_id: str) -> list[dict]:
    """Per target for one run: calls, total time and errors."""
    rows = (session.query(ExternalCall.target, func.sum(call_count()), func.sum(ExternalCall.duration_ms),
                          func.sum(error_count()))
            .filter(ExternalCall.task_id == task_id).group_by(ExternalCall.target).all())
    return [{"target": target, "calls": int(calls or 0), "total_ms": round(total or 0, 1), "errors": int(errors or 0)}
            for target, calls, total, errors in sorted(rows, key=lambda r: -(r[2] or 0))]
