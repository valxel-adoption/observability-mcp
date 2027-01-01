import asyncio
import json
import logging
from types import SimpleNamespace

import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from valxel_obs import telemetry
from valxel_obs.server import build_server


def test_exception_frames_exclude_message_source_and_paths():
    import sys

    try:
        raise ValueError("SYNTHETIC_782")
    except ValueError as exc:
        record = logging.LogRecord("test", logging.ERROR, __file__, 1, "failed %s", (exc,), sys.exc_info())
        line = telemetry.JsonFormatter().format(record)
    assert "SYNTHETIC_782" not in line and __file__ not in line
    error = json.loads(line)["exception"]
    assert error["type"] == "ValueError"
    assert error["frames"][-1]["function"] == "test_exception_frames_exclude_message_source_and_paths"
    assert error["frames"][-1]["line"] > 0


@pytest.mark.parametrize("case", ["lookup", "dump", "encode"])
def test_call_and_response_share_one_failure(case):
    def fail(**kw):
        raise ValueError("SYNTHETIC_782")

    def facts(window):
        if case == "lookup":
            fail()
        return [SimpleNamespace(model_dump=fail)] if case == "dump" else [object()]

    server = build_server(SimpleNamespace(config=SimpleNamespace(domain="d", min_cell=11), runtime_facts=facts))
    spans, reader, provider = InMemorySpanExporter(), InMemoryMetricReader(), TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(spans))
    telemetry.use(provider.get_tracer("t"), MeterProvider(metric_readers=[reader]).get_meter("t"))
    try:
        result = asyncio.run(server.call_tool("runtime_edges", {}))
    finally:
        telemetry._tracer = None
        telemetry._instruments.clear()
    assert result.is_error and "SYNTHETIC_782" not in result.model_dump_json()
    assert json.loads(result.content[0].text)["error"]["type"] == ("TypeError" if case == "encode" else "ValueError")
    (span,) = spans.get_finished_spans()
    assert span.attributes["outcome"] == "error" and span.status.status_code.name == "ERROR"
    assert "SYNTHETIC_782" not in span.to_json()
    (rm,) = reader.get_metrics_data().resource_metrics
    (sm,) = rm.scope_metrics
    assert {m.name for m in sm.metrics} == {"valxel_obs.tool.calls", "valxel_obs.tool.duration"}
    for metric in sm.metrics:
        (point,) = metric.data.data_points
        assert point.attributes["outcome"] == "error"
        assert (point.value if metric.name.endswith("calls") else point.count) == 1


@pytest.mark.parametrize(
    ("tool", "field", "kind", "hint"),
    [
        ("data_profile", "database", "KeyError", "Use a database identifier configured for this domain."),
        (
            "runtime_edges",
            "window",
            "ValidationError",
            "Use a positive integer followed by m, h or d (for example 24h).",
        ),
    ],
)
def test_public_input_guidance(tool, field, kind, hint):
    from valxel_obs.config import Config, Observability

    obs = Observability(Config(domain="shop"), databases={"PRIVATE_DB": SimpleNamespace()})
    result = asyncio.run(build_server(obs).call_tool(tool, {field: "SYNTHETIC_782"}))
    assert result.is_error
    assert json.loads(result.content[0].text) == {"error": {"type": kind, "hint": hint}}
    assert all(marker not in result.model_dump_json() for marker in ("PRIVATE_DB", "SYNTHETIC_782"))


def test_internal_lookup_error_gets_no_input_guidance():
    def fail(database):
        raise KeyError("PRIVATE_DB")

    server = build_server(SimpleNamespace(config=SimpleNamespace(domain="d", min_cell=11), data=fail))
    result = asyncio.run(server.call_tool("data_profile", {"database": "x"}))
    assert json.loads(result.content[0].text) == {"error": {"type": "KeyError"}}
