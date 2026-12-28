"""Traces, metrics and logs of the MCP tools (OpenTelemetry), structure only.

Each tool call is one span, `valxel_obs.tool <name>`, with the tool, the domain, its outcome and
how many items it returned; metrics count calls by tool and outcome and time them. Never a tool's
arguments' values or its results: they describe the customer's traffic and data. A failure is marked
by its error's type, not its message.

Off unless OTEL_EXPORTER_OTLP_ENDPOINT is set and the `telemetry` extra is installed; the standard
OTEL_* variables configure the exporters. Logs are one JSON object per line on stderr (stdout carries
MCP), with the trace id when there is a span.
"""

from __future__ import annotations

import json
import logging
import os
import traceback
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from typing import Any

log = logging.getLogger(__name__)

_tracer: Any = None
_instruments: dict[str, Any] = {}


def setup(service: str = "valxel-observability") -> bool:
    """Start exporting, if an endpoint is set and the SDK is installed. Safe to call twice."""
    if _tracer is not None:
        return True
    if not os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT"):
        return False
    try:
        from opentelemetry import metrics, trace
        from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
        from opentelemetry.sdk.metrics import MeterProvider
        from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor
    except ImportError:
        log.warning("OTEL_EXPORTER_OTLP_ENDPOINT is set but the telemetry extra isn't installed: nothing is exported")
        return False
    resource = Resource.create({"service.name": os.environ.get("OTEL_SERVICE_NAME", service)})
    provider = TracerProvider(resource=resource)
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    trace.set_tracer_provider(provider)
    metrics.set_meter_provider(
        MeterProvider(resource=resource, metric_readers=[PeriodicExportingMetricReader(OTLPMetricExporter())])
    )
    use(trace.get_tracer("valxel_obs"), metrics.get_meter("valxel_obs"))
    return True


def use(tracer: Any, meter: Any) -> None:
    """Record with this tracer and meter (setup's, or a test's)."""
    global _tracer
    _tracer = tracer
    _instruments.clear()
    _instruments["calls"] = meter.create_counter("valxel_obs.tool.calls", description="Tool calls, by tool and outcome")
    _instruments["duration"] = meter.create_histogram("valxel_obs.tool.duration", unit="s")


@contextmanager
def tool_span(tool: str, **attrs: Any) -> Iterator[dict[str, Any]]:
    """Around one tool call. The caller puts `outcome` and `items` in the dict it gets."""
    import time

    out: dict[str, Any] = {"outcome": "ok"}
    started = time.monotonic()
    if _tracer is None:
        yield out
        return
    from opentelemetry.trace import Status, StatusCode

    with _tracer.start_as_current_span(
        f"valxel_obs.tool {tool}",
        attributes=_clean({"tool": tool, **attrs}),
        record_exception=False,
        set_status_on_exception=False,
    ) as s:
        try:
            yield out
        except BaseException as exc:
            out["outcome"] = "error"
            s.set_status(Status(StatusCode.ERROR, type(exc).__name__))
            raise
        finally:
            s.set_attributes(_clean(out))
            if out["outcome"] != "ok" and "error_type" in out:
                s.set_status(Status(StatusCode.ERROR, out["error_type"]))
            labels = {"tool": tool, "outcome": out["outcome"]}
            _instruments["calls"].add(1, labels)
            _instruments["duration"].record(time.monotonic() - started, labels)


def _clean(attrs: Mapping[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in attrs.items() if isinstance(v, (str, bool, int, float))}


def _trace_id() -> str:
    if _tracer is None:
        return ""
    from opentelemetry import trace

    ctx = trace.get_current_span().get_span_context()
    return format(ctx.trace_id, "032x") if ctx.is_valid else ""


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        out = {
            "time": self.formatTime(record, "%Y-%m-%dT%H:%M:%S%z"),
            "level": record.levelname,
            "logger": record.name,
            "message": "exception" if record.exc_info else record.getMessage(),
        }
        if tid := _trace_id():
            out["trace_id"] = tid
        if record.exc_info:
            kind, _, tb = record.exc_info
            # Never format exceptions or source lines. Messages, arguments and paths may contain customer data.
            out["exception"] = {
                "type": kind.__name__ if kind else "Unknown",
                "frames": [{"function": frame.f_code.co_name, "line": line} for frame, line in traceback.walk_tb(tb)],
            }
        return json.dumps(out)


def json_logs(level: int = logging.INFO) -> None:
    handler = logging.StreamHandler()  # stderr: stdout is MCP's
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=level, handlers=[handler], force=True)
