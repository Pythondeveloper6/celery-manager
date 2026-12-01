"""Test-only task and listener settings for the real-process stack."""
from dataclasses import replace

from project import app, config

config.listener_lease_seconds = 10
recovery_config = replace(config, reconcile_interval_seconds=2, reconcile_after_seconds=2)


@app.task(name="demo.untracked_echo")
def untracked_echo(value):
    return value
