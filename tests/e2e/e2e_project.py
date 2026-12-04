"""Test-only task and listener settings for the real-process stack."""
import time

from project import app, config

from celery_manager import raise_if_cancelled
from celery_manager.task import TrackedTask

config.listener_lease_seconds = 10


@app.task(name="demo.untracked_echo")
def untracked_echo(value):
    return value


@app.task(name="demo.cancel_with_autoretry", base=TrackedTask, autoretry_for=(Exception,), max_retries=5)
def cancel_with_autoretry():
    for _ in range(120):
        raise_if_cancelled()
        time.sleep(1)
