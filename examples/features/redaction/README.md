# Per-task redaction

`demo.py` configures redaction rules that every celery-manager process sees,
runs three tracked tasks in-process and prints what was stored. No broker is
needed: the tasks run with `.apply()` against a SQLite file.

| Setting | In this example |
|---|---|
| `redact_tasks` | `billing.*` hides `card` and `customer.email` and the result; `reports.export` stores no arguments; `shop.add_to_cart` has an empty rule, so it stays readable |
| `redact_unknown_tasks="all"` | a task name with no rule gets placeholders for every value |
| `result_view_role` / `exception_view_role` | `operator`: viewers get `null` and a `*_restricted` flag |
| `log_scrub=True` | captured log lines lose `token=...`, `Bearer ...` and signed-URL parameters |

## Run it

From this directory, with celery-manager installed:

```shell
python demo.py
celery-manager redact-history --config demo:config --dry-run --restart
```

`demo.py` writes `redaction.db` here; delete it to start again.

## What to look at

- **Stored rows.** `billing.charge` keeps `tier` but not `card` or the email;
  its result is `[redacted]`. `reports.export` is stored as `[]` / `{}` with
  `args_redacted=True` (a retry then needs the arguments in the request).
  The argument values are also removed from the stored result text.
- **The log line.** `token=sk-live-123` is scrubbed. The email in the same
  line is not: log scrubbing applies the credential patterns, not the
  per-task key paths. Keep personal data out of log messages.
- **Unknown names.** `legacy.sync` has no rule, so with
  `redact_unknown_tasks="all"` every value is a placeholder; keyword names stay.
- **View roles.** A viewer gets `result: None` and `result_restricted: True`.
- **redact-history.** A row written before the rules (`billing.refund`) is
  rewritten in place. The command is resumable: the last id is kept in
  `app_settings`, so a second run reports 0 checked rows unless you pass
  `--restart`.

See [Redacting arguments, results and errors](../../../docs/production.md#redacting-arguments-results-and-errors)
for every rule and its limits.
