from __future__ import annotations

import asyncio
import json

import httpx
import pytest
import yaml

from valxel_obs import cli
from valxel_obs.config import Config, Observability, load_config, load_contracts
from valxel_obs.privacy import classify
from valxel_obs.sources import postgres
from valxel_obs.sources.postgres import PostgresStats
from valxel_obs.sources.traces import OtlpFileSource


def test_catalog_queries_never_select_values():
    for sql in (postgres.TABLES, postgres.COLUMNS, postgres.FOREIGN_KEYS):
        for column in ("most_common_vals", "most_common_freqs", "histogram_bounds", "most_common_elems"):
            assert column not in sql


def test_columns_fail_closed():
    contracts = {"orders.total": "financial", "customers.tier": "general", "products.name": "general"}
    assert classify("orders", "total", contracts) == "financial"
    assert classify("customers", "tier", contracts) is None
    assert classify("customers", "email", contracts) == "pii"
    assert classify("customers", "name", contracts) == "pii"
    assert classify("products", "name", contracts) is None  # a contract says it's not personal
    assert classify("orders", "status", contracts) is None
    assert classify("patients", "mrn", {}) == "pii"


def test_data_profile_from_postgres_statistics(shop_db, tmp_path):
    contracts = tmp_path / "contracts.yaml"
    contracts.write_text(
        yaml.safe_dump(
            {
                "tables": {
                    "orders": {"columns": {"total": {"classification": "financial"}}},
                    "customers": {"columns": {"tier": "general"}},
                }
            }
        )
    )
    cfg = Config(domain="shop", data_contracts=[str(contracts)])
    obs = Observability(cfg, traces=None, databases={"shop": PostgresStats(shop_db, "shop")})
    profile = obs.data("shop")
    tables = {t.name: t for t in profile.tables}
    assert tables["customers"].rows == 200 and tables["orders"].rows == 600
    assert tables["flags"].rows is None  # 3 rows: below the minimum cell size
    cols = {c.name: c for c in tables["customers"].columns}
    assert cols["email"].model_dump(exclude_none=True) == {"name": "email", "classification": "pii"}
    assert cols["name"].classification == "pii"
    assert cols["tier"].distinct == 3 and cols["tier"].null_rate == 0
    orders = {c.name: c for c in tables["orders"].columns}
    assert orders["total"].model_dump(exclude_none=True) == {"name": "total", "classification": "financial"}
    assert orders["status"].distinct == 4 and orders["note"].null_rate == pytest.approx(0.2, abs=0.01)
    assert orders["customer_id"].distinct == 200
    assert [r.model_dump() for r in profile.relationships] == [
        {"child": "orders.customer_id", "parent": "customers.id", "children_per_parent": 3.0}
    ]
    dumped = profile.model_dump_json()
    for value in ("@example.com", "Person ", "gold", "silver", "paid", "shipped"):
        assert value not in dumped


def test_unknown_data_classes_are_refused(tmp_path):
    contracts = tmp_path / "c.yaml"
    contracts.write_text(yaml.safe_dump({"tables": {"t": {"columns": {"c": "confidential-ish"}}}}))
    with pytest.raises(ValueError, match="unknown data classes"):
        Observability(Config(domain="x", data_contracts=[str(contracts)]), traces=None, databases={})
    assert load_contracts([str(contracts)]) == {"t.c": "confidential-ish"}


def test_config_keeps_secrets_out_and_resolves_paths(tmp_path, monkeypatch):
    (tmp_path / "obs.yaml").write_text(
        yaml.safe_dump(
            {
                "domain": "shop",
                "window": "24h",
                "traces": {"kind": "otlp_file", "path": "traces"},
                "databases": [{"name": "shop", "dsn_env": "SHOP_RO_DSN", "schema": "shop"}],
            }
        )
    )
    cfg = load_config(tmp_path / "obs.yaml")
    assert cfg.traces.path == str((tmp_path / "traces").resolve())
    assert cfg.databases[0].schema_name == "shop"
    with pytest.raises(RuntimeError, match="SHOP_RO_DSN is not set"):
        Observability(cfg)
    monkeypatch.setenv("SHOP_RO_DSN", "postgresql://ro@db/shop")
    assert Observability(cfg).databases["shop"].dsn == "postgresql://ro@db/shop"

    bad = tmp_path / "bad.yaml"
    bad.write_text(yaml.safe_dump({"domain": "x", "databases": [{"name": "d", "dsn": "postgresql://user:pw@db"}]}))
    with pytest.raises(ValueError, match="dsn_env"):
        load_config(bad)
    low = tmp_path / "low.yaml"
    low.write_text(yaml.safe_dump({"domain": "x", "min_cell": 5}))
    with pytest.raises(ValueError, match="min_cell"):
        load_config(low)


def shop_obs(shop_traces, shop_db=None, services=None):
    cfg = Config(domain="shop", window="1h", services=services)
    dbs = {"shop": PostgresStats(shop_db, "shop")} if shop_db else {}
    return Observability(cfg, traces=OtlpFileSource(shop_traces), databases=dbs)


def test_scoping_to_the_domains_services(shop_traces):
    obs = shop_obs(shop_traces, services=["billing"])
    assert {(f.source, f.target) for f in obs.runtime_facts()} == {("orders", "billing")}
    assert [j.count for j in obs.journeys()] == [30]


def test_profile_and_cli(shop_traces, shop_db, tmp_path, capsys):
    obs = shop_obs(shop_traces, shop_db)
    out = tmp_path / "testdata" / "profile.yaml"
    assert cli.main(["profile", "--config", "unused", "--out", str(out)], obs=obs) == 0
    profile = yaml.safe_load(out.read_text())
    assert profile["domain"] == "shop" and profile["privacy"]["min_cell"] == 11
    assert [t["service"] for t in profile["traffic"]] == ["billing", "cartservice", "frontend", "orders"]
    assert profile["data"][0]["database"] == "shop" and len(profile["journeys"]) == 2

    assert cli.main(["runtime", "--config", "unused"], obs=obs) == 0
    assert len(json.loads(capsys.readouterr().out)) == 9

    seen = {}

    def mapper(request: httpx.Request) -> httpx.Response:
        seen["auth"] = request.headers["authorization"]
        payload = json.loads(request.content)
        assert payload["version"] == 2 and payload["domain"] == "shop"
        seen["facts"] = payload["sources"][0]["facts"]
        return httpx.Response(200, json={"facts": len(seen["facts"]), "edges": 9})

    client = httpx.Client(transport=httpx.MockTransport(mapper))
    assert cli.main(["runtime", "--config", "x", "--push", "http://estate-mapper/"], obs=obs, client=client) == 1
    assert "VALXEL_ESTATE_MAPPER_API_KEY" in capsys.readouterr().err


def test_push_sends_facts_to_the_estate_mapper(shop_traces, monkeypatch, capsys):
    monkeypatch.setenv("VALXEL_ESTATE_MAPPER_API_KEY", "k")
    seen = {}

    def mapper(request: httpx.Request) -> httpx.Response:
        seen["url"] = str(request.url)
        seen["auth"] = request.headers["authorization"]
        payload = json.loads(request.content)
        assert payload["version"] == 2 and payload["domain"] == "shop"
        seen["facts"] = payload["sources"][0]["facts"]
        return httpx.Response(200, json={"facts": len(seen["facts"]), "edges": 9})

    client = httpx.Client(transport=httpx.MockTransport(mapper))
    assert (
        cli.main(
            ["runtime", "--config", "x", "--push", "http://estate-mapper/"], obs=shop_obs(shop_traces), client=client
        )
        == 0
    )
    assert seen["url"] == "http://estate-mapper/v1/estate/runtime" and seen["auth"] == "Bearer k"
    assert {f["kind"] for f in seen["facts"]} == {"http", "grpc", "topic", "database"}
    assert json.loads(capsys.readouterr().out)["pushed"] == 9


def test_mcp_tools(shop_traces, shop_db):
    from valxel_obs.server import build_server

    server = build_server(shop_obs(shop_traces, shop_db))
    tools = {t.name: t for t in asyncio.run(server.list_tools())}
    assert set(tools) == {"runtime_edges", "traffic_profile", "journeys", "data_profile", "testdata_profile"}
    assert all(t.annotations.read_only_hint for t in tools.values())

    def call(name, **args):
        return json.loads(asyncio.run(server.call_tool(name, args)).content[0].text)

    assert len(call("runtime_edges")) == 9
    assert call("traffic_profile", service="orders")["operations"][0]["operation"] == "POST /orders"
    assert call("journeys", limit=1)[0]["count"] == 30
    assert call("data_profile", database="nope") == {"error": "no database 'nope'; configured: shop"}
    assert call("testdata_profile")["domain"] == "shop"
    assert call("runtime_edges", window="bogus")["error"]


def test_each_tool_call_is_a_span_with_its_outcome_and_never_its_values(shop_traces):
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

    from valxel_obs import telemetry
    from valxel_obs.server import build_server

    spans, reader, provider = InMemorySpanExporter(), InMemoryMetricReader(), TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(spans))
    telemetry.use(provider.get_tracer("t"), MeterProvider(metric_readers=[reader]).get_meter("t"))
    try:
        server = build_server(shop_obs(shop_traces))
        asyncio.run(server.call_tool("runtime_edges", {}))
        asyncio.run(server.call_tool("data_profile", {"database": "nope"}))
    finally:
        telemetry._tracer = None
        telemetry._instruments.clear()

    ok, bad = spans.get_finished_spans()
    assert (
        ok.name == "valxel_obs.tool runtime_edges" and ok.attributes["outcome"] == "ok" and ok.attributes["items"] == 9
    )
    assert bad.attributes["outcome"] == "error" and bad.status.description == "KeyError"
    assert ok.attributes["domain"] == "shop"
    for s in (ok, bad):  # the tool and how it went: never the database asked for or what came back
        assert "nope" not in json.dumps(dict(s.attributes)) and "orders" not in json.dumps(dict(s.attributes))
    points = [
        (dict(p.attributes), p.value)
        for rm in reader.get_metrics_data().resource_metrics
        for sm in rm.scope_metrics
        for m in sm.metrics
        if m.name == "valxel_obs.tool.calls"
        for p in m.data.data_points
    ]
    assert sorted(points, key=str) == sorted(
        [({"tool": "runtime_edges", "outcome": "ok"}, 1), ({"tool": "data_profile", "outcome": "error"}, 1)], key=str
    )
