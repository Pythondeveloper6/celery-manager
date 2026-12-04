"""Standalone dashboard config with the extra end-to-end tasks registered."""
import e2e_tasks  # noqa: F401  (registers the e2e.* tasks on the example's app)
from e2e_project import config  # noqa: F401  (CLI config import target)
