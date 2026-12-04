"""Authorization code + PKCE sign-in, session role refresh and revocation; no real identity provider."""
import base64
import hashlib
import json
import logging
import threading
import time
from datetime import timedelta
from unittest.mock import patch
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlparse

import pytest
from celery import Celery
from fastapi.testclient import TestClient

jwt = pytest.importorskip("jwt")
rsa = pytest.importorskip("cryptography.hazmat.primitives.asymmetric.rsa")

from celery_manager import CeleryManagerConfig
from celery_manager.api.app import create_app
from celery_manager.auth import oidc_flow
from celery_manager.auth.external import ExternalUser
from celery_manager.auth.providers import OIDCBearerProvider
from celery_manager.auth.state import create_session, now, session_hash
from celery_manager.db.auth_state import BrowserSession
from celery_manager.db.session import get_session_factory, init_db

ISSUER = "https://identity.example"


@pytest.fixture
def env():
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(key.public_key()))
    jwk.update(kid="k", use="sig", alg="RS256")
    state = {"roles": ["Ops.Read"], "refresh_ok": True, "posts": []}

    def access():
        return jwt.encode({"iss": ISSUER, "aud": "manager", "sub": "person-1", "exp": int(time.time()) + 60,
                           "preferred_username": "dana", "roles": state["roles"]}, key, algorithm="RS256",
                          headers={"kid": "k"})

    def fetch_json(url):
        assert url.endswith("/.well-known/openid-configuration")
        return {"issuer": ISSUER, "authorization_endpoint": ISSUER + "/authorize",
                "token_endpoint": ISSUER + "/token", "jwks_uri": ISSUER + "/keys"}

    def post_form(url, data, auth=None):
        state["posts"].append((url, data, auth))
        if data["grant_type"] == "refresh_token" and not state["refresh_ok"]:
            raise HTTPError(url, 400, "Bad Request", {}, None)
        return {"access_token": access(), "refresh_token": "r-" + str(len(state["posts"]))}

    provider = OIDCBearerProvider(issuer=ISSUER, audience="manager", role_map={"Ops.Admin": "admin", "Ops.Read": "viewer"},
                                  leeway_s=0, fetch_json=fetch_json, post_form=post_form)
    config = CeleryManagerConfig(celery_app=Celery("flow"), db_url="sqlite:///:memory:", secret_key="s",
                                 local_login_enabled=False, principal_providers=(provider,),
                                 oidc_client_id="dash", oidc_client_secret="shh", oidc_role_refresh_seconds=900,
                                 dashboard_url="https://dash.example")
    app, _ = create_app(config)
    client = TestClient(app, base_url="https://testserver", follow_redirects=False)
    with patch.object(jwt.PyJWKClient, "fetch_data", return_value={"keys": [jwk]}):
        yield client, state, config, app


def sign_in(client, state):
    login = client.get("/api/auth/oidc/login")
    assert login.status_code == 303
    query = parse_qs(urlparse(login.headers["location"]).query)
    assert query["code_challenge_method"] == ["S256"]
    assert query["redirect_uri"] == ["https://dash.example/api/auth/oidc/callback"]
    callback = client.get("/api/auth/oidc/callback", params={"code": "c1", "state": query["state"][0]})
    return query, callback


def test_login_exchanges_code_with_pkce_and_signs_in(env):
    client, state, *_ = env
    assert client.get("/api/whoami").status_code == 401
    query, callback = sign_in(client, state)
    assert callback.status_code == 303
    url, data, auth = state["posts"][0]
    assert url == ISSUER + "/token" and auth == ("dash", "shh") and data["code"] == "c1"
    digest = hashlib.sha256(data["code_verifier"].encode()).digest()
    assert base64.urlsafe_b64encode(digest).rstrip(b"=").decode() == query["code_challenge"][0]
    me = client.get("/api/whoami").json()
    assert (me["username"], me["role"], me["source"]) == ("dana", "viewer", "external")
    assert client.get("/api/auth/options").json()["oidc_login_url"]


def test_callback_rejects_wrong_state_and_missing_role(env):
    client, state, *_ = env
    client.get("/api/auth/oidc/login")
    assert client.get("/api/auth/oidc/callback", params={"code": "c", "state": "forged"}).status_code == 400
    assert not state["posts"]
    state["roles"] = []
    _, callback = sign_in(client, state)
    assert callback.status_code == 403
    assert client.get("/api/whoami").status_code == 401


def test_role_is_refreshed_when_due_and_removal_ends_session(env):
    client, state, config, _ = env
    sign_in(client, state)
    state["roles"] = ["Ops.Read", "Ops.Admin"]
    config.oidc_role_refresh_seconds = 1
    assert client.get("/api/whoami").json()["role"] == "viewer"  # not yet due
    time.sleep(1.1)
    assert client.get("/api/whoami").json()["role"] == "admin"
    assert state["posts"][-1][1]["grant_type"] == "refresh_token" and state["posts"][-1][1]["refresh_token"] == "r-1"
    state["roles"] = []
    time.sleep(1.1)
    assert client.get("/api/whoami").status_code == 401
    state["roles"] = ["Ops.Read"]
    assert client.get("/api/whoami").status_code == 401  # revoked for good


def test_failed_refresh_ends_session_and_logout_revokes(env):
    client, state, config, _ = env
    sign_in(client, state)
    config.oidc_role_refresh_seconds = 1
    state["refresh_ok"] = False
    time.sleep(1.1)
    assert client.get("/api/whoami").status_code == 401
    state["refresh_ok"] = True
    config.oidc_role_refresh_seconds = 900
    sign_in(client, state)
    cookie = client.cookies.get("cm_session")
    assert client.get("/api/whoami").status_code == 200
    client.post("/api/auth/logout")
    client.cookies.set("cm_session", cookie)
    assert client.get("/api/whoami").status_code == 401


def test_bridge_reports_renewal_point_and_options_expose_mode():
    config = CeleryManagerConfig(celery_app=Celery("m"), db_url="sqlite:///:memory:", secret_key="s", auth_mode="bearer")
    app, _ = create_app(config)
    assert TestClient(app).get("/api/auth/options").json()["auth_mode"] == "bearer"
    with pytest.raises(ValueError):
        CeleryManagerConfig(celery_app=Celery("m"), auth_mode="jar")
    with pytest.raises(ValueError):
        CeleryManagerConfig(celery_app=Celery("m"), oidc_client_id="x")


def test_options_return_trusted_origins_in_bearer_mode_only():
    origins = ("https://host.example.test/", "https://ops.example.test")
    bearer = CeleryManagerConfig(celery_app=Celery("m"), db_url="sqlite:///:memory:", secret_key="s",
                                 auth_mode="bearer", trusted_origins=origins, bridge_max_age_seconds=300)
    app, _ = create_app(bearer)
    options = TestClient(app).get("/api/auth/options").json()
    assert options["trusted_origins"] == ["https://host.example.test", "https://ops.example.test"]
    assert options["renew_after"] == 240
    cookie = CeleryManagerConfig(celery_app=Celery("m"), db_url="sqlite:///:memory:", secret_key="s",
                                 trusted_origins=origins)
    app, _ = create_app(cookie)
    options = TestClient(app).get("/api/auth/options").json()
    assert options["trusted_origins"] == [] and options["renew_after"] is None
    # The list is the one SecurityMiddleware validated: a path is refused at start-up.
    bad = CeleryManagerConfig(celery_app=Celery("m"), db_url="sqlite:///:memory:", secret_key="s",
                              auth_mode="bearer", trusted_origins=("https://host.example.test/app",))
    with pytest.raises(ValueError):
        app, _ = create_app(bad)
        TestClient(app).get("/api/auth/options")


class StubProvider:
    """Stands in for OIDCBearerProvider: a token endpoint that counts calls."""

    def __init__(self):
        self.mode, self.role, self.delay, self.calls, self.seen = "ok", "viewer", 0.0, 0, []
        self._lock = threading.Lock()

    def discovery(self):
        return {"issuer": ISSUER, "authorization_endpoint": ISSUER + "/authorize", "token_endpoint": ISSUER + "/token"}

    def post_form(self, url, data, auth=None):
        with self._lock:
            self.calls += 1
            number = self.calls
            self.seen.append(data.get("refresh_token"))
        time.sleep(self.delay)
        if self.mode == "refused":
            raise HTTPError(url, 400, "Bad Request", {}, None)
        if self.mode == "down":
            raise URLError("timed out")
        return {"access_token": "access", "refresh_token": f"rotated-{number}"}

    def validate(self, token):
        return ExternalUser("dana", self.role, "person-1")


@pytest.fixture
def store(tmp_path):
    provider = StubProvider()
    config = CeleryManagerConfig(celery_app=None, db_url=f"sqlite:///{tmp_path / 'sessions.db'}", secret_key="k1",
                                 principal_providers=(provider,), oidc_client_id="dash",
                                 dashboard_url="https://dash.example", oidc_role_refresh_seconds=900)
    engine = init_db(config)
    yield config, get_session_factory(engine), provider
    engine.dispose()


def make_session(config, factory, *, refresh="first", checked_ago=901):
    with factory() as db:
        sid = create_session(db, config, "dana", "external", "person-1")
        row = db.get(BrowserSession, session_hash(sid))
        row.refresh_token = oidc_flow.stored_refresh_token(config, refresh, row.session_id)
        row.role, row.roles_checked_at = "viewer", now() - timedelta(seconds=checked_ago)
        db.commit()
    return sid


def role_of(config, factory, sid):
    with factory() as db:
        return oidc_flow.session_role(config, db, sid, "dana", "person-1")


def stored(factory, sid):
    with factory() as db:
        return db.get(BrowserSession, session_hash(sid))


def test_parallel_requests_refresh_once(store):
    config, factory, provider = store
    sid = make_session(config, factory)
    provider.delay = 0.3
    gate = threading.Barrier(10)
    roles = []

    def request():
        gate.wait()
        roles.append(role_of(config, factory, sid))

    threads = [threading.Thread(target=request) for _ in range(10)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert roles == ["viewer"] * 10
    assert provider.calls == 1 and provider.seen == ["first"]
    assert stored(factory, sid).revoked_at is None


def test_transport_error_keeps_the_session_within_grace(store):
    config, factory, provider = store
    provider.mode = "down"
    sid = make_session(config, factory, checked_ago=900 + 60)
    assert role_of(config, factory, sid) == "viewer"
    assert stored(factory, sid).revoked_at is None
    provider.mode = "ok"
    assert role_of(config, factory, sid) == "viewer"
    assert provider.calls == 2
    # Past the grace an unreachable provider refuses the request, but does
    # not end the session: it works again once the provider answers.
    provider.mode = "down"
    late = make_session(config, factory, checked_ago=900 + 301)
    assert role_of(config, factory, late) is None
    assert stored(factory, late).revoked_at is None
    provider.mode = "ok"
    assert role_of(config, factory, late) == "viewer"


def test_invalid_grant_revokes_the_session(store):
    config, factory, provider = store
    provider.mode = "refused"
    sid = make_session(config, factory)
    assert role_of(config, factory, sid) is None
    row = stored(factory, sid)
    assert row.revoked_at is not None and row.refresh_token is None
    provider.mode = "ok"
    assert role_of(config, factory, sid) is None
    assert provider.calls == 1
    provider.role = None  # a role taken away also ends the session
    other = make_session(config, factory)
    assert role_of(config, factory, other) is None and stored(factory, other).revoked_at is not None


def test_refresh_token_is_not_stored_in_clear(store):
    config, factory, _ = store
    sid = make_session(config, factory, refresh="first-token-value")
    value = stored(factory, sid).refresh_token
    assert value and "first-token-value" not in value
    assert oidc_flow.unseal(config, value, session_hash(sid)) == "first-token-value"
    assert oidc_flow.unseal(config, value, "another-row") is None
    assert role_of(config, factory, sid) == "viewer"
    rotated = stored(factory, sid).refresh_token
    assert "rotated-1" not in rotated and oidc_flow.unseal(config, rotated, session_hash(sid)) == "rotated-1"
    config.oidc_store_refresh_token = False
    bare = make_session(config, factory, checked_ago=0)
    assert stored(factory, bare).refresh_token is None


def test_rotated_secret_key_ends_the_session_at_refresh(store):
    config, factory, provider = store
    sid = make_session(config, factory)
    config.secret_key = "k2"
    assert role_of(config, factory, sid) is None
    assert provider.calls == 0
    assert stored(factory, sid).revoked_at is not None


def test_sign_in_stores_a_sealed_refresh_token(env):
    client, state, config, app = env
    sign_in(client, state)
    with app.state.cm_session_factory() as db:
        row = db.query(BrowserSession).one()
        assert row.refresh_token.startswith("v1.") and "r-1" not in row.refresh_token
        assert oidc_flow.unseal(config, row.refresh_token, row.session_id) == "r-1"


def test_missing_dashboard_url_warns(caplog):
    provider = StubProvider()
    with caplog.at_level(logging.WARNING, logger="celery_manager.config"):
        CeleryManagerConfig(celery_app=None, principal_providers=(provider,), oidc_client_id="dash")
    assert any("dashboard_url" in r.getMessage() for r in caplog.records)
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="celery_manager.config"):
        CeleryManagerConfig(celery_app=None, principal_providers=(provider,), oidc_client_id="dash",
                            dashboard_url="https://dash.example")
    assert not caplog.records
    with pytest.raises(ValueError):
        CeleryManagerConfig(celery_app=None, oidc_refresh_grace_seconds=-1)
