"""Nightly refresh telemetry, independent of long-lived MCP calls."""

import os
from contextlib import suppress

from . import telemetry


def deliver(obs, window, url, client, push):
    enabled = telemetry.setup()
    headers = {}
    if workspace := os.environ.get("VALXEL_WORKSPACE"):
        headers["X-Valxel-Workspace"] = workspace
    if not enabled:
        return send(obs, window, url, client, push, headers)
    from opentelemetry import metrics, trace
    from opentelemetry.propagate import inject

    tracer = trace.get_tracer(__name__)
    meter = metrics.get_meter(__name__)
    outcome = "error"
    try:
        with tracer.start_as_current_span(
            "valxel_obs.refresh", record_exception=False, set_status_on_exception=False
        ) as s:
            try:
                inject(headers)
                payload, result = send(obs, window, url, client, push, headers)
                caps = sum(any(f["rate_basis"] == "capped" for f in src["facts"]) for src in payload["sources"])
                outcome = "complete" if all(src["complete"] for src in payload["sources"]) else "partial"
                s.set_attributes(
                    {
                        "outcome": outcome,
                        "cap_hits": caps,
                        "facts": sum(len(src["facts"]) for src in payload["sources"]),
                    }
                )
                meter.create_counter("valxel_obs.refresh.cap_hits").add(caps)
                return payload, result
            except Exception as exc:
                s.set_status(trace.Status(trace.StatusCode.ERROR, type(exc).__name__))
                raise
    finally:
        with suppress(Exception):
            meter.create_counter("valxel_obs.refresh.runs").add(1, {"outcome": outcome})
        for provider in (trace.get_tracer_provider(), metrics.get_meter_provider()):
            with suppress(Exception):
                provider.force_flush(timeout_millis=2000)


def send(obs, window, url, client, push, headers):
    payload = obs.snapshot(window)
    if not payload["sources"]:
        raise ValueError("no runtime sources")
    return payload, push(url, payload, client, headers)
