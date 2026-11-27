"""Two ways for people to reach the dashboard through an identity provider.

    signin_config   the dashboard signs people in itself (OIDC authorization
                    code + PKCE) and keeps a session cookie.
    embed_config    the host page already holds an access token and hands it
                    to a framed dashboard (bearer mode); no cookies.

    python demo.py      # build both apps and print what the login screen reads

Nothing here contacts the provider: discovery and the JWKS are fetched on the
first sign-in. Bearer validation needs PyJWT (the `oidc` extra).
"""
import logging
import os
import sys

from celery import Celery

from celery_manager import CeleryManagerConfig
from celery_manager.auth.providers import OIDCBearerProvider

logging.basicConfig(stream=sys.stdout, level=logging.WARNING, format="%(levelname)s %(name)s: %(message)s")

DB_URL = os.environ.get("CM_EXAMPLE_DB_URL", "sqlite:///oidc_bearer.db")
SECRET = os.environ.get("CM_EXAMPLE_SECRET", "local-example-secret-change-me-0123456789")

app = Celery("shop", broker="memory://")

provider = OIDCBearerProvider(
    issuer="https://login.example.test/realms/shop",
    audience="celery-manager",
    role_claim="roles",
    # Provider role -> celery-manager role. No role is granted implicitly.
    role_map={"ops-admins": "admin", "ops": "operator", "support": "viewer"},
)

signin_config = CeleryManagerConfig(
    celery_app=app,
    db_url=DB_URL,
    secret_key=SECRET,
    principal_providers=(provider,),
    oidc_client_id="celery-manager-dashboard",
    oidc_client_secret=os.environ.get("CM_EXAMPLE_OIDC_SECRET"),  # None for a public client
    # The public address: the redirect URI is built from it, never from Host.
    dashboard_url="https://ops.example.test/celery/",
    # Keep the provider's refresh token (sealed with secret_key) so the role is
    # re-read every oidc_role_refresh_seconds without a new sign-in. False keeps
    # none: the session then ends at the first role refresh.
    oidc_store_refresh_token=True,
    oidc_role_refresh_seconds=900,
    oidc_refresh_grace_seconds=300,
    local_login_enabled=False,  # the provider is the only way in
)

embed_config = CeleryManagerConfig(
    celery_app=app,
    db_url=DB_URL,
    secret_key=SECRET,
    principal_providers=(provider,),
    auth_mode="bearer",
    # The pages allowed to frame the dashboard, and to post it a token.
    frame_ancestors=("https://portal.example.test",),
    trusted_origins=("https://portal.example.test",),
    # The dashboard asks the host for a fresh token at 80% of this.
    bridge_max_age_seconds=300,
    local_login_enabled=False,
)

# `celery-manager serve --config demo:config` serves the sign-in variant.
config = signin_config


def main():
    from fastapi.testclient import TestClient

    from celery_manager.api.app import create_app

    for name, cfg in (("signin_config", signin_config), ("embed_config", embed_config)):
        api, _ = create_app(cfg)
        options = TestClient(api, base_url="https://ops.example.test").get("/api/auth/options").json()
        keep = ("auth_mode", "local_login", "external", "oidc_login_url", "trusted_origins", "renew_after")
        print(name, {key: options[key] for key in keep})

    print("\nWithout dashboard_url the config logs a warning (an error in the next release):")
    CeleryManagerConfig(celery_app=app, db_url=DB_URL, principal_providers=(provider,), oidc_client_id="x")


if __name__ == "__main__":
    main()
