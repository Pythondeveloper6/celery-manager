"""Build the "Tested combinations" table of docs/stability.md from the CI file.

    python scripts/build_matrix_table.py          # rewrite the table in place
    python scripts/build_matrix_table.py --check  # exit 1 if the page is out of date

The table sits between `<!-- matrix:start -->` and `<!-- matrix:end -->` in
docs/stability.md. It is read from `.github/workflows/ci.yml` (jobs `e2e`,
`e2e-database` and `lowest-versions`) with a small indentation-aware reader,
so the script needs nothing beyond the standard library.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CI = ROOT / ".github" / "workflows" / "ci.yml"
PAGE = ROOT / "docs" / "stability.md"
START, END = "<!-- matrix:start -->", "<!-- matrix:end -->"
POOLS = {"prefork": "prefork", "threads": "threads", "solo": "solo", "gevent": "gevent"}


def job_block(text: str, job: str) -> list[str]:
    """The lines of one top-level job under `jobs:`."""
    lines = text.splitlines()
    out, inside = [], False
    for line in lines:
        if re.match(rf"^  {re.escape(job)}:\s*$", line):
            inside = True
            continue
        if inside and re.match(r"^  \S", line):
            break
        if inside:
            out.append(line)
    if not out:
        raise SystemExit(f"job {job!r} not found in {CI}")
    return out


def scalar(block: list[str], key: str, indent: int) -> str | None:
    for line in block:
        match = re.match(rf"^ {{{indent}}}{re.escape(key)}:\s*(.+?)\s*$", line)
        if match:
            return match.group(1).strip("\"'")
    return None


def flow_list(block: list[str], key: str) -> list[str]:
    for line in block:
        match = re.match(rf"^\s+{re.escape(key)}:\s*\[(.*)\]\s*$", line)
        if match:
            return [item.strip().strip("\"'") for item in match.group(1).split(",") if item.strip()]
    return []


def include_names(block: list[str]) -> list[str]:
    """The `name:` of each `include:` entry of the job's matrix."""
    names, inside = [], False
    for line in block:
        if re.match(r"^ {8}include:\s*$", line):
            inside = True
            continue
        if inside and re.match(r"^ {8}\S", line):
            break
        if inside:
            match = re.match(r"^ {12}(?:- )?\s*name:\s*(.+?)\s*$", line)
            if match:
                names.append(match.group(1).strip("\"'"))
    return names


def python_version(block: list[str]) -> str:
    for line in block:
        match = re.match(r'^\s+python-version:\s*"?([\d.]+)"?\s*$', line)
        if match:
            return match.group(1)
    raise SystemExit("python-version not found")


def build_table(text: str) -> str:
    e2e = job_block(text, "e2e")
    db_job = job_block(text, "e2e-database")
    lowest = job_block(text, "lowest-versions")
    pools = flow_list(e2e, "pool")
    gevent_allowed = "continue-on-error" in "\n".join(e2e) and "gevent" in "\n".join(
        line for line in e2e if "continue-on-error" in line)
    stable = [p for p in pools if not (p == "gevent" and gevent_allowed)]
    rows = [
        (", ".join(stable), python_version(e2e), "newest 5.x", "Redis 7", "SQLite"),
    ]
    if gevent_allowed:
        rows.append(("gevent (allowed to fail)", python_version(e2e), "newest 5.x", "Redis 7", "SQLite"))
    for name in include_names(db_job):
        rows.append((scalar(db_job, "CM_E2E_POOL", 6) or "prefork", python_version(db_job), "newest 5.x",
                     "Redis 7", name))
    rows.append((scalar(lowest, "CM_E2E_POOL", 6) or "prefork", python_version(lowest), "lowest allowed (5.3)",
                 "Redis 7", "SQLite"))
    lines = ["| Pool | Python | Celery | Broker | Database |", "|---|---|---|---|---|"]
    lines += [f"| {' | '.join(row)} |" for row in rows]
    return "\n".join(lines)


def render(page: str, table: str) -> str:
    if START not in page or END not in page:
        raise SystemExit(f"{PAGE} has no {START} ... {END} markers")
    head, rest = page.split(START, 1)
    _, tail = rest.split(END, 1)
    return f"{head}{START}\n{table}\n{END}{tail}"


def main(argv: list[str]) -> int:
    page = PAGE.read_text(encoding="utf-8")
    new = render(page, build_table(CI.read_text(encoding="utf-8")))
    if "--check" in argv:
        if new != page:
            print("docs/stability.md is out of date: run python scripts/build_matrix_table.py")
            return 1
        return 0
    PAGE.write_text(new, encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
