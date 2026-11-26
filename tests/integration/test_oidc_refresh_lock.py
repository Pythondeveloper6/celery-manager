"""Role refresh under a row lock on a real database engine.

SQLite serialises writers with its database lock, so the unit test cannot
show a lost update; this one runs the same race against PostgreSQL, MySQL or
SQL Server. Set CM_TEST_DB_URL to a disposable database (the
browser_sessions and login_backoff tables are dropped and recreated).
"""
import os
import threading
import time
from datetime import timedelta
from urllib.error import HTTPError

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from celery_manager import CeleryManagerConfig
from celery_manager.auth import oidc_flow
from celery_manager.auth.external import ExternalUser
from celery_manager.auth.state import create_session, now, session_hash
from celery_manager.db.auth_state import BrowserSession, LoginBackoff

pytest.importorskip("cryptography")
_TABLES = (BrowserSession.__table__, LoginBackoff.__table__)
pytestmark = pytest.mark.skipif(not os.environ.get("CM_TEST_DB_URL"), reason="needs CM_TEST_DB_URL (a server database)")


class CountingProvider:
    def __init__(self):
        self.calls, self.refuse = 0, False
        self._lock = threading.Lock()

    def discovery(self):
        return {"issuer": "https://identity.example", "authorization_endpoint": "https://identity.example/authorize",
                "token_endpoint": "https://identity.example/token"}

    def post_form(self, url, data, auth=None):
        with self._lock:
            self.calls += 1
            number = self.calls
        time.sleep(0.3)
        if self.refuse:
            raise HTTPError(url, 401, "Unauthorized", {}, None)
        return {"access_token": "access", "refresh_token": f"rotated-{number}"}

    def validate(self, token):
        return ExternalUser("dana", "operator", "person-1")


@pytest.fixture
def store():
    engine = create_engine(os.environ["CM_TEST_DB_URL"])
    for table in _TABLES:
        table.drop(engine, checkfirst=True)
        table.create(engine)
    provider = CountingProvider()
    config = CeleryManagerConfig(celery_app=None, secret_key="k", principal_providers=(provider,),
                                 oidc_client_id="dash", dashboard_url="https://dash.example")
    yield config, sessionmaker(bind=engine, expire_on_commit=False), provider
    for table in _TABLES:
        table.drop(engine, checkfirst=True)
    engine.dispose()


def _session(config, factory):
    with factory() as db:
        sid = create_session(db, config, "dana", "external", "person-1")
        row = db.get(BrowserSession, session_hash(sid))
        row.refresh_token = oidc_flow.stored_refresh_token(config, "first", row.session_id)
        row.role, row.roles_checked_at = "viewer", now() - timedelta(seconds=config.oidc_role_refresh_seconds + 1)
        db.commit()
    return sid


def _parallel(config, factory, sid, count=10):
    gate, roles = threading.Barrier(count), []

    def request():
        gate.wait()
        with factory() as db:
            roles.append(oidc_flow.session_role(config, db, sid, "dana", "person-1"))

    threads = [threading.Thread(target=request) for _ in range(count)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return roles


def test_parallel_requests_refresh_once(store):
    config, factory, provider = store
    sid = _session(config, factory)
    assert _parallel(config, factory, sid) == ["operator"] * 10
    assert provider.calls == 1
    with factory() as db:
        row = db.get(BrowserSession, session_hash(sid))
        assert oidc_flow.unseal(config, row.refresh_token, row.session_id) == "rotated-1"


def test_parallel_refusal_revokes_once(store):
    config, factory, provider = store
    provider.refuse = True
    sid = _session(config, factory)
    assert _parallel(config, factory, sid) == [None] * 10
    assert provider.calls == 1
