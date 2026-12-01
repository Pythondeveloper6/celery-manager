"""ASGI factory for the e2e dashboard: the shipped example's dashboard, with the
extra e2e tasks registered so the API accepts them in `/api/tasks/start`."""
import e2e_project  # noqa: F401  (registers the untracked task)
import e2e_tasks  # noqa: F401  (registers the e2e.* tasks on the example's app)
from project import make_dashboard  # noqa: F401
