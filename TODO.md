# celery-manager TODO & Future Roadmap

Items prioritized for upcoming releases after `0.3.0b4`.

## 0.4.0 Candidates (High ROI)

- [ ] **APM trace deep-links (`traceparent` / `sentry-trace`)**: Auto-extract W3C `traceparent` / `sentry-trace` headers from Celery messages and render clickable deep-links via `trace_url_template` on the Task Detail page.
- [ ] **1-click "Compare with last succeeded run"**: Read-only diff view comparing `args`, `kwargs`, worker, queue, duration, and logs of a failed run against the most recent succeeded run of the same task.
- [ ] **GitOps declarative config (`celery-manager apply -f ...`)**: Idempotent YAML/JSON sync for alert rules, channels, retention policies, and maintenance windows so production alerting is version-controlled rather than click-ops only.
- [ ] **Deploy-time breaking-change check (`celery-manager check-deploy`)**: CI gate comparing the new codebase's registered task names and signatures against live beat schedules and queued/ETA tasks to catch breaking signature changes before deploy.
- [ ] **Official Helm chart**: Versioned chart separating the `dashboard` deployment from leased `events`/`alerts` workers, wired to `/livez`, `/readyz`, `--health-port`, and a Prometheus `ServiceMonitor`.
- [ ] **Canary / auto-halting bulk replay**: Extend throttled bulk replay (`rate_per_minute`) to dispatch 1–5 canary runs first, wait for completion, and automatically abort the remaining batch if failure rate exceeds a threshold.
- [ ] **Per-run memory & CPU attribution (OOM hunter)**: Capture per-task RSS delta (designed carefully for prefork workers rather than process-wide `ru_maxrss`) and surface a "Top memory hogs" breakdown on Insights.

## Backlog (Demand-Driven / 0.5+)

- [ ] **Observed task dependency / blast-radius graph**: Live graph of `Task A -> Task B / C` derived from observed `root_id`/`parent_id` lineage to highlight impacted downstream workflows when a queue backs up.
- [ ] **Team ownership (`CODEOWNERS`-style routing)**: Tag tasks/queues/schedules with an owner (`team-billing`, `team-growth`) for "My Team's Failures" inbox views and automatic alert channel routing.
- [ ] **Two-person (four-eyes) approval workflow**: Optional approval gate for high-blast-radius actions (`purge_queue`, `worker.shutdown`, large `requeue_dlq` / `retry-bulk`).
- [ ] **SIEM audit log streaming & secret-leak detector**: Stream `AuditLog` entries as JSONL (stdout/webhook/S3) and run a `doctor` / periodic scan flagging unredacted secret patterns (JWTs, API keys, PII) in stored runs.
