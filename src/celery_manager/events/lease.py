"""A store-backed lease so only one `celery-manager events` process captures.

The lease is one `app_settings` row: `updated_by` is the owner and
`updated_at` the expiry time (renewal time plus the holder's TTL), both written
with the database's clock so hosts with different clocks agree on expiry. The
TTL is the holder's own, so a standby with a longer TTL still sees a short
lease expire on time. Taking it is a conditional UPDATE
(`... WHERE key = :k AND (updated_by = :owner OR updated_at < :now)`),
which every supported engine executes atomically; the first owner ever
inserts the row, and a concurrent insert loses on the primary key.

This is not a fencing protocol: a holder that stalls for longer than the TTL
without noticing may overlap with its successor for one renewal interval.
Duplicated event writes are idempotent upserts, so the cost is extra writes,
not wrong rows.
"""
from __future__ import annotations

import json
import logging
import threading
import time
from datetime import datetime, timedelta, timezone

from sqlalchemy import or_, select, update
from sqlalchemy.exc import IntegrityError

from celery_manager.db.dialect import utcnow
from celery_manager.db.models import AppSetting

LEASE_KEY = "listener_lease"
_RELEASED = datetime(2000, 1, 1, tzinfo=timezone.utc)
log = logging.getLogger(__name__)


def database_now(session) -> datetime:
    """The database server's current UTC time."""
    value = session.execute(select(utcnow())).scalar()
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def _value(owner: str, ttl: float) -> str:
    return json.dumps({"owner": owner, "ttl_seconds": ttl})


def acquire(session, name: str, owner: str, ttl: float, *, now: datetime | None = None) -> bool:
    """Take or renew the lease `name` for `owner`; True when `owner` holds it.
    Commits."""
    now = now or database_now(session)
    expires = now + timedelta(seconds=ttl)
    result = session.execute(
        update(AppSetting)
        .where(AppSetting.key == name, or_(AppSetting.updated_by == owner, AppSetting.updated_at < now))
        .values(value=_value(owner, ttl), updated_at=expires, updated_by=owner)
        .execution_options(synchronize_session=False))
    if result.rowcount == 1:
        session.commit()
        return True
    if session.execute(select(AppSetting.key).where(AppSetting.key == name)).first() is not None:
        session.commit()
        return False
    try:
        with session.begin_nested():
            session.add(AppSetting(key=name, value=_value(owner, ttl), updated_at=expires, updated_by=owner))
        session.commit()
        return True
    except IntegrityError:
        session.rollback()
        return False


def renew(session, name: str, owner: str, ttl: float, *, now: datetime | None = None) -> bool:
    """Extend a lease `owner` already holds; False when someone else took it.
    Commits."""
    now = now or database_now(session)
    result = session.execute(
        update(AppSetting).where(AppSetting.key == name, AppSetting.updated_by == owner)
        .values(value=_value(owner, ttl), updated_at=(now + timedelta(seconds=ttl)))
        .execution_options(synchronize_session=False))
    session.commit()
    return result.rowcount == 1


def release(session, name: str, owner: str) -> bool:
    """Give the lease up at once, so a standby need not wait for expiry."""
    result = session.execute(
        update(AppSetting).where(AppSetting.key == name, AppSetting.updated_by == owner)
        .values(updated_at=_RELEASED).execution_options(synchronize_session=False))
    session.commit()
    return result.rowcount == 1


def holder(session, name: str = LEASE_KEY) -> str | None:
    """The current owner, or None when nobody holds an unexpired lease."""
    row = session.get(AppSetting, name)
    if row is None or row.updated_by is None:
        return None
    try:
        ttl = float(json.loads(row.value or "{}").get("ttl_seconds"))
    except (TypeError, ValueError, AttributeError):
        return None
    expires = row.updated_at
    expires = expires.replace(tzinfo=timezone.utc) if expires.tzinfo is None else expires
    return row.updated_by if expires > database_now(session) else None


class LeaseKeeper:
    """Acquire, then keep renewing, the listener lease on a daemon thread.

    `leader` is set while the lease is held. It is cleared at once when a
    renewal is refused (another owner holds it), and when renewals have
    failed with errors (store down) for long enough that the lease may have
    expired, so two instances never both believe they lead for longer than one
    renewal interval. `on_lost` runs after the event is cleared; `on_check`
    after every attempt that reached the store."""

    def __init__(self, session_factory, owner: str, ttl: float, leader: threading.Event, *,
                 name: str = LEASE_KEY, on_lost=None, on_check=None):
        self.session_factory, self.owner, self.ttl, self.leader, self.name = session_factory, owner, ttl, leader, name
        self.on_lost, self.on_check = on_lost, on_check
        self.interval = max(0.2, ttl / 3)
        self._renewed: float | None = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def tick(self) -> None:
        try:
            with self.session_factory() as session:
                if self.leader.is_set():
                    ok = renew(session, self.name, self.owner, self.ttl)
                else:
                    ok = acquire(session, self.name, self.owner, self.ttl)
        except Exception:
            log.warning("celery-manager: could not reach the store to keep the listener lease", exc_info=True)
            if (self.leader.is_set() and self._renewed is not None
                    and time.monotonic() - self._renewed >= self.ttl - self.interval):
                self._lose()
            return
        if self.on_check is not None:
            self.on_check()
        if ok:
            if not self.leader.is_set():
                log.info("celery-manager: this listener (%s) took the lease", self.owner)
            self._renewed = time.monotonic()
            self.leader.set()
        elif self.leader.is_set():
            self._lose()

    def _lose(self) -> None:
        log.warning("celery-manager: this listener (%s) lost the lease; capture stops", self.owner)
        self.leader.clear()
        if self.on_lost is not None:
            self.on_lost()

    def start(self) -> None:
        def loop():
            while True:
                self.tick()
                if self._stop.wait(self.interval):
                    return

        self._thread = threading.Thread(target=loop, name="cm-listener-lease", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=self.interval + 1)
        if self.leader.is_set():
            self.leader.clear()
            try:
                with self.session_factory() as session:
                    release(session, self.name, self.owner)
            except Exception:
                log.warning("celery-manager: could not release the listener lease", exc_info=True)
