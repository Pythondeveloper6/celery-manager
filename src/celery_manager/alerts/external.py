"""Alert on outbound calls per target: error rate and p95 latency over a window.

The rule's target is a glob over call targets (`https://api.example.test`,
`https://*.example.test`, or `*`). A target with fewer than `min_calls` calls
in the window is unknown, not healthy."""
from datetime import timedelta

PARAMS = {
    "external_error_rate": {"window_minutes": (int, 15, 1, 10080), "threshold": (float, 0.1, 0.0001, 1.0),
                            "min_calls": (int, 20, 1, 1_000_000)},
    "external_latency": {"window_minutes": (int, 15, 1, 10080), "p95_ms": (float, 2000.0, 1.0, 3_600_000.0),
                         "min_calls": (int, 20, 1, 1_000_000)},
}


def check(rule, params, probe):
    from celery_manager.alerts.evaluator import CheckUnavailable, Observation, _matches
    from celery_manager.control.external import target_stats
    since = probe.now - timedelta(minutes=params["window_minutes"])
    stats = [s for s in target_stats(probe.session, since, probe.now) if _matches(rule.target, s["target"])]
    if not stats:
        raise CheckUnavailable("No outbound calls recorded for this target in the window")
    observation = Observation()
    for row in stats:
        target = row["target"]
        if rule.kind == "external_error_rate":
            if row["calls"] < params["min_calls"]:
                observation.unknown.add(target)
            elif row["error_rate"] is not None and row["error_rate"] > params["threshold"]:
                observation.firing[target] = {"target": target, "calls": row["calls"], "errors": row["errors"],
                                              "error_rate": row["error_rate"], "status_429": row["status_429"],
                                              "threshold": params["threshold"],
                                              "window_minutes": params["window_minutes"]}
        else:
            if row["sampled_calls"] < params["min_calls"] or row["p95_ms"] is None:
                observation.unknown.add(target)
            elif row["p95_ms"] > params["p95_ms"]:
                observation.firing[target] = {"target": target, "calls": row["calls"], "p95_ms": row["p95_ms"],
                                              "threshold": params["p95_ms"],
                                              "window_minutes": params["window_minutes"]}
    return observation
