"""Service-graph metrics from Prometheus: the `traces_service_graph_request_total` counter that the
OpenTelemetry collector's servicegraph connector and Grafana Tempo's metrics generator both emit.
Cheaper than traces and unsampled, but it doesn't say which operation was called, so its edges
carry the protocol only."""

from __future__ import annotations

import math

import httpx

from ..models import EdgeKind, RuntimeFact, Window

QUERY = "sum by (client, server, connection_type) (increase(traces_service_graph_request_total[{window}]))"


class PrometheusServiceGraph:
    def __init__(
        self,
        url: str,
        default_kind: EdgeKind = EdgeKind.HTTP,
        client: httpx.Client | None = None,
        token: str | None = None,
    ):
        self.url = url.rstrip("/")
        self.default_kind = default_kind
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        self.client = client or httpx.Client(timeout=30, headers=headers)

    def facts(self, window: Window) -> list[RuntimeFact]:
        resp = self.client.get(f"{self.url}/api/v1/query", params={"query": QUERY.format(window=window.text)})
        resp.raise_for_status()
        out = []
        result = resp.json()
        if (
            result.get("status") == "error"
            or result.get("warnings")
            or not isinstance(result.get("data", {}).get("result"), list)
        ):
            raise RuntimeError("incomplete service graph response")
        for r in result["data"]["result"]:
            labels = r.get("metric", {})
            client, server = labels.get("client"), labels.get("server")
            ctype = labels.get("connection_type", "")
            if not client or not server or client == server or ctype == "database":
                continue
            calls = float(r.get("value", [0, "0"])[1])
            if not math.isfinite(calls) or calls <= 0:
                continue
            kind = EdgeKind.TOPIC if ctype == "messaging_system" else self.default_kind
            out.append(
                RuntimeFact(
                    source=client,
                    target=server,
                    kind=kind,
                    detail="service graph",
                    calls_per_min=round(calls / window.minutes, 3),
                    window=window.text,
                )
            )
        return out
