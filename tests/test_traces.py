from __future__ import annotations

import json

import httpx

from valxel_obs import analysis
from valxel_obs.models import EdgeKind, SpanKind, Window
from valxel_obs.sources.metrics import PrometheusServiceGraph
from valxel_obs.sources.traces import JaegerSource, OtlpFileSource

W = Window(text="1h")


def edges(facts):
    return {(f.source, f.target, f.kind.value, f.detail) for f in facts}


def test_otlp_files_keep_only_allowed_attributes(shop_traces):
    spans = OtlpFileSource(shop_traces).spans(W.seconds)
    assert len(spans) == 30 * 10 + 12 * 3
    dumped = json.dumps([s.model_dump() for s in spans])
    for leaked in ("url.full", "authorization", "Bearer", "db.statement", "alice@example.com", "user="):
        assert leaked not in dumped
    assert {s.kind for s in spans} == set(SpanKind) - {SpanKind.INTERNAL}


def test_runtime_edges_from_traces(shop_traces):
    facts = analysis.runtime_edges(OtlpFileSource(shop_traces).spans(W.seconds), W)
    assert edges(facts) == {
        ("frontend", "cartservice", "grpc", "hipstershop.CartService"),
        ("frontend", "orders", "http", "POST /orders"),
        ("frontend", "orders", "http", "GET /orders/{id}"),
        ("orders", "ledger", "http", "POST"),  # no spans of its own: named by peer.service
        ("orders", "billing", "topic", "orders.created"),
        # leaving the estate: a third party and a database, named the way Estate Mapper names them
        ("orders", "external:http:api.stripe.com", "http", "api.stripe.com"),
        ("orders", "external:database:oracle@ora-prod.corp.example.com/orders", "database", "oracle"),
        # arriving from outside: entry spans with no parent
        ("external:inbound", "frontend", "http", "POST /checkout"),
        ("external:inbound", "frontend", "http", "GET /product/{id}"),
    }
    by = {(f.source, f.target, f.detail): f for f in facts}
    assert by[("frontend", "cartservice", "hipstershop.CartService")].calls_per_min == 0.5  # 30 calls / 60 min
    assert all(f.window == "1h" for f in facts)


def test_sampled_rates_are_scaled(shop_traces):
    facts = analysis.runtime_edges(OtlpFileSource(shop_traces).spans(W.seconds), W, sample_ratio=0.1)
    assert {f.calls_per_min for f in facts if f.kind == EdgeKind.GRPC} == {5.0}


def test_traffic_profile_suppresses_small_cells(shop_traces):
    spans = OtlpFileSource(shop_traces).spans(W.seconds)
    orders = analysis.traffic(spans, "orders", W)
    ops = {o.operation: o for o in orders.operations}
    assert set(ops) == {"POST /orders", "GET /orders/{id}"}
    assert ops["POST /orders"].count == 30 and ops["POST /orders"].error_rate == 0.1
    assert ops["POST /orders"].request_bytes_p50 == 414.0
    assert ops["GET /orders/{id}"].request_bytes_p50 is None  # no sizes recorded
    assert ops["POST /orders"].duration_ms_p95 == 58.0
    strict = analysis.traffic(spans, "orders", W, min_cell=20)
    assert [o.operation for o in strict.operations] == ["POST /orders"] and strict.suppressed_operations == 1


def test_journeys(shop_traces):
    spans = OtlpFileSource(shop_traces).spans(W.seconds)
    found = analysis.journeys(spans)
    assert found[0].steps == [
        "frontend: POST /checkout",
        "cartservice: hipstershop.CartService/GetCart",
        "orders: POST /orders",
        "billing: consume orders.created",
    ]
    assert found[0].count == 30 and found[1].count == 12
    assert [j.count for j in analysis.journeys(spans, min_cell=13)] == [30]


def test_jaeger_source(shop_traces):
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path == "/api/services":
            return httpx.Response(200, json={"data": ["frontend", "orders", "jaeger-query"]})
        service = request.url.params["service"]
        trace = {
            "traceID": "t1",
            "processes": {"p1": {"serviceName": "frontend"}, "p2": {"serviceName": "orders"}},
            "spans": [
                {
                    "traceID": "t1",
                    "spanID": "a",
                    "processID": "p1",
                    "startTime": 1,
                    "duration": 10,
                    "tags": [
                        {"key": "span.kind", "value": "client"},
                        {"key": "http.request.method", "value": "GET"},
                        {"key": "http.url", "value": "http://orders/orders/42?token=x"},
                    ],
                },
                {
                    "traceID": "t1",
                    "spanID": "b",
                    "processID": "p2",
                    "startTime": 2,
                    "duration": 5,
                    "references": [{"refType": "CHILD_OF", "spanID": "a"}],
                    "tags": [
                        {"key": "span.kind", "value": "server"},
                        {"key": "http.route", "value": "/orders/{id}"},
                        {"key": "error", "value": True},
                    ],
                },
            ],
        }
        return httpx.Response(200, json={"data": [trace] if service == "frontend" else [trace]})

    src = JaegerSource("http://jaeger", client=httpx.Client(transport=httpx.MockTransport(handler)))
    spans = src.spans(3600)
    assert len(spans) == 2  # the same trace from two service queries counts once
    assert calls.count("/api/traces") == 2
    assert all("http.url" not in s.attrs for s in spans)
    assert next(s for s in spans if s.span_id == "b").error is True
    assert edges(analysis.runtime_edges(spans, W)) == {("frontend", "orders", "http", "GET /orders/{id}")}


def test_prometheus_service_graph():
    def handler(request: httpx.Request) -> httpx.Response:
        assert "increase(traces_service_graph_request_total[7d])" in request.url.params["query"]
        rows = [
            {"metric": {"client": "frontend", "server": "orders", "connection_type": ""}, "value": [0, "100800"]},
            {
                "metric": {"client": "orders", "server": "billing", "connection_type": "messaging_system"},
                "value": [0, "10080"],
            },
            {"metric": {"client": "orders", "server": "postgres", "connection_type": "database"}, "value": [0, "5"]},
            {"metric": {"client": "orders", "server": "orders"}, "value": [0, "5"]},
            {"metric": {"client": "a", "server": "b"}, "value": [0, "0"]},
        ]
        return httpx.Response(200, json={"data": {"result": rows}})

    graph = PrometheusServiceGraph("http://prom", client=httpx.Client(transport=httpx.MockTransport(handler)))
    facts = graph.facts(Window(text="7d"))
    assert {(f.source, f.target, f.kind.value, f.calls_per_min) for f in facts} == {
        ("frontend", "orders", "http", 10.0),
        ("orders", "billing", "topic", 1.0),
    }
