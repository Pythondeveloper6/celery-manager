"""The dashboard and API on their own, next to an existing Celery deployment.

    celery-manager migrate --db-url sqlite:///standalone.db
    celery-manager create-user admin --role admin --db-url sqlite:///standalone.db
    celery-manager serve --config cm:config --port 8000

`serve` builds the app from this config and runs it with uvicorn (the
`standalone` extra). Run `celery-manager events --config cm:config` beside it
to record task history.
"""
import os

from celery import Celery

from celery_manager import CeleryManagerConfig

DB_URL = os.environ.get("CM_EXAMPLE_DB_URL", "sqlite:///standalone.db")
BROKER_URL = os.environ.get("CM_EXAMPLE_BROKER_URL", "memory://")

# In a real deployment, import your project's Celery app instead:
#   from shop.celery import app
app = Celery("shop", broker=BROKER_URL)

config = CeleryManagerConfig(
    celery_app=app,
    db_url=DB_URL,
    # Private and random outside local use: it signs the session cookies.
    secret_key=os.environ.get("CM_EXAMPLE_SECRET", "local-example-secret-change-me-0123456789"),
    # Plain HTTP on localhost only; keep the default (True) behind HTTPS.
    cookie_secure=os.environ.get("CM_EXAMPLE_COOKIE_SECURE", "0") == "1",
    auto_migrate=False,  # migrations are a deploy step: `celery-manager migrate`
)
