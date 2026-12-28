from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock

import pytest

from valxel_obs.config import Config, Observability
from valxel_obs.models import RuntimeFact
from valxel_obs.sources.traces import JaegerSource, OtlpFileSource


def source(total=5000, limit=500):
    src = JaegerSource("http://fake", services=["a"], limit=limit, client=Mock())

    def query(path, **params):
        return {
            "data": [
                dict(
                    processes={"p": {"serviceName": "a"}},
                    spans=[
                        dict(
                            traceID=str(i),
                            spanID="1",
                            processID="p",
                            startTime=params["end"] - i * 100000,
                            tags=[dict(key="span.kind", value="client"), dict(key="peer.service", value="b")],
                        )
                    ],
                )
                for i in range(min(total, params["limit"]))
            ]
        }

    src._get = Mock(side_effect=query)
    return src


@pytest.mark.parametrize(
    "total,limit,policy,ratio,rate,complete",
    [
        (5000, 500, "uniform", 1, None, False),
        (500, 500, "uniform", 0.1, None, False),
        (5000, 5001, "uniform", 1, 500, True),
        (500, 501, "uniform", 0.1, 500, True),
        (500, 501, "tail", 0.1, None, True),
        (500, 501, "unknown", 1, None, True),
    ],
)
def test_rates(total, limit, policy, ratio, rate, complete):
    obs = Observability(Config(domain="d", sampling=policy, sample_ratio=ratio), traces=source(total, limit))
    (batch,) = obs.snapshot("10m")["sources"]
    assert batch["complete"] is complete
    assert batch["facts"][0]["calls_per_min"] == rate


def test_cache_is_bounded_expires_and_coalesces(monkeypatch):
    now = [0]
    monkeypatch.setattr("valxel_obs.config.monotonic", lambda: now[0])
    src = source(1)
    obs = Observability(Config(domain="d"), traces=src)
    with ThreadPoolExecutor(4) as pool:
        list(pool.map(obs.runtime_facts, ["7d"] * 8))
    assert src._get.call_count == 1
    now[0] = 61
    src._get.side_effect = lambda *a, **kw: {"data": []}
    assert obs.runtime_facts("7d") == []
    for i in range(1, 14):
        obs.runtime_facts(f"{i}m")
    assert len(obs._spans) <= 8


def test_file_keeps_observation_time_and_graph_wins(shop_traces):
    obs = Observability(Config(domain="shop"), traces=OtlpFileSource(shop_traces))
    snap = obs.snapshot()["sources"][0]
    assert snap["observed_at"].startswith("2025-") and snap["source"] == "otlp_file"
    graph = Mock()
    graph.facts.return_value = [
        RuntimeFact(source="a", target="b", kind="http", detail="service graph", calls_per_min=999, window="10m")
    ]
    obs = Observability(Config(domain="d"), traces=source(), service_graph=graph)
    result = obs.runtime_facts("10m")
    assert [r.calls_per_min for r in result if r.calls_per_min is not None] == [999]
    assert any(r.detail == "ANY" for r in result)


def test_failed_source_does_not_push_empty_or_log_payload(monkeypatch, capsys):
    from valxel_obs import cli

    monkeypatch.setenv("VALXEL_ESTATE_MAPPER_API_KEY", "test")
    src = source()
    src._get.side_effect = RuntimeError("SYNTHETIC_782")
    client = Mock()
    obs = Observability(Config(domain="shop"), traces=src)
    assert cli.main(["runtime", "--config", "unused", "--push", "http://mapper"], obs, client) == 1
    assert not client.post.called
    assert "SYNTHETIC_782" not in capsys.readouterr().err


def test_empty_offline_file_has_no_clock_and_cannot_poison_graph(tmp_path):
    path = tmp_path / "spans.json"
    path.write_text('{"resourceSpans":[]}')
    obs = Observability(Config(domain="shop"), traces=OtlpFileSource(path))
    assert obs.snapshot()["sources"] == []
    assert obs.profile()["observed_at"] is None
    graph = Mock()
    graph.facts.return_value = [
        RuntimeFact(source="a", target="b", kind="http", detail="service graph", calls_per_min=42, window="7d")
    ]
    obs.service_graph = graph
    (batch,) = obs.snapshot()["sources"]
    assert batch["source"] == "service_graph" and batch["facts"][0]["calls_per_min"] == 42


def test_service_graph_omits_nonfinite_samples():
    import json

    from valxel_obs.sources.metrics import PrometheusServiceGraph

    client = Mock()
    rows = [
        {"metric": {"client": "a", "server": str(i)}, "value": [0, value]}
        for i, value in enumerate(["NaN", "+Inf", "-Inf", "420"])
    ]
    client.get.return_value.json.return_value = {"data": {"result": rows}}
    obs = Observability(Config(domain="shop"), service_graph=PrometheusServiceGraph("http://fake", client=client))
    payload = obs.snapshot("10m")
    json.dumps(payload, allow_nan=False)
    (fact,) = payload["sources"][0]["facts"]
    assert fact["calls_per_min"] == 42
