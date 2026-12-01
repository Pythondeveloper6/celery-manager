"""Test-only task and listener settings for the real-process stack."""
from project import app, config

config.listener_lease_seconds = 10


@app.task(name="demo.untracked_echo")
def untracked_echo(value):
    return value
