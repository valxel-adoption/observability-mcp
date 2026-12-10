"""Configuration for one domain's observability, and the facade the CLI and MCP tools share.

Secrets never sit in the file: database DSNs and API tokens are read from the environment
variables the file names (`dsn_env`, `token_env`), so the file can live in the domain's governance
repo. Every credential should be read-only: a replica or a role with SELECT on the catalogs, a
query-only token for the tracing backend and Prometheus."""

from __future__ import annotations

import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field

from . import analysis
from .models import EdgeKind, RuntimeFact, Span, Window
from .privacy import CLASSIFIED, MIN_CELL
from .sources.metrics import PrometheusServiceGraph
from .sources.postgres import PostgresStats
from .sources.traces import JaegerSource, OtlpFileSource, TraceSource

UNCLASSIFIED = {"general", "internal", "public"}  # classes that may be profiled


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class TracesConfig(_Strict):
    kind: Literal["otlp_file", "jaeger"]
    path: str | None = None  # otlp_file
    url: str | None = None  # jaeger
    token_env: str | None = None
    services: list[str] | None = None
    limit: int = 500


class ServiceGraphConfig(_Strict):
    kind: Literal["prometheus"] = "prometheus"
    url: str
    token_env: str | None = None
    default_kind: EdgeKind = EdgeKind.HTTP


class DatabaseConfig(_Strict):
    name: str
    dsn_env: str  # never the DSN itself
    schema_name: str = Field("public", alias="schema")


class Config(_Strict):
    domain: str
    window: str = "7d"
    min_cell: int = Field(MIN_CELL, ge=MIN_CELL)  # can be raised, never lowered
    sample_ratio: float = Field(1.0, gt=0, le=1)  # the tracing sample rate, to scale call rates
    services: list[str] | None = None  # the domain's services; default: every service with traffic
    traces: TracesConfig | None = None
    service_graph: ServiceGraphConfig | None = None
    databases: list[DatabaseConfig] = []
    data_contracts: list[str] = []  # YAML files: tables.<table>.columns.<column>: <class>


def load_config(path: str | Path) -> Config:
    p = Path(path)
    cfg = Config.model_validate(yaml.safe_load(p.read_text()) or {})
    cfg.data_contracts = [str((p.parent / c).resolve()) for c in cfg.data_contracts]
    if cfg.traces and cfg.traces.path:
        cfg.traces.path = str((p.parent / cfg.traces.path).resolve())
    return cfg


def load_contracts(paths: list[str]) -> dict[str, str]:
    """`{"orders.email": "pii", ...}` from data contracts. A column may be a class name or a mapping
    with `classification`."""
    out: dict[str, str] = {}
    for path in paths:
        doc = yaml.safe_load(Path(path).read_text()) or {}
        for table, spec in (doc.get("tables") or {}).items():
            for column, value in ((spec or {}).get("columns") or {}).items():
                cls = value.get("classification") if isinstance(value, dict) else value
                if cls:
                    out[f"{table}.{column}"] = str(cls).lower()
    return out


def _env(name: str | None) -> str | None:
    if not name:
        return None
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"environment variable {name} is not set")
    return value


class Observability:
    """What the CLI and the MCP tools ask of one domain's observability."""

    def __init__(
        self,
        config: Config,
        traces: TraceSource | None = None,
        service_graph: PrometheusServiceGraph | None = None,
        databases: dict[str, PostgresStats] | None = None,
    ):
        self.config = config
        self.traces = traces if traces is not None else self._traces()
        self.service_graph = service_graph if service_graph is not None else self._service_graph()
        self.databases = databases if databases is not None else self._databases()
        self.contracts = load_contracts(config.data_contracts)
        unknown = sorted(
            {c for c in self.contracts.values() if c not in CLASSIFIED | {"general", "internal", "public"}}
        )
        if unknown:
            raise ValueError(f"unknown data classes in contracts: {', '.join(unknown)}")
        self._spans: dict[str, list[Span]] = {}

    def _traces(self) -> TraceSource | None:
        t = self.config.traces
        if t is None:
            return None
        if t.kind == "otlp_file":
            if not t.path:
                raise ValueError("traces.path is required for otlp_file")
            return OtlpFileSource(t.path)
        if not t.url:
            raise ValueError("traces.url is required for jaeger")
        return JaegerSource(t.url, services=t.services, limit=t.limit, token=_env(t.token_env))

    def _service_graph(self) -> PrometheusServiceGraph | None:
        g = self.config.service_graph
        if g is None:
            return None
        return PrometheusServiceGraph(g.url, default_kind=g.default_kind, token=_env(g.token_env))

    def _databases(self) -> dict[str, PostgresStats]:
        return {d.name: PostgresStats(_env(d.dsn_env) or "", d.schema_name) for d in self.config.databases}

    def window(self, text: str | None = None) -> Window:
        return Window(text=text or self.config.window)

    def spans(self, window: Window) -> list[Span]:
        if self.traces is None:
            return []
        if window.text not in self._spans:
            self._spans[window.text] = list(self.traces.spans(window.seconds))
        return self._spans[window.text]

    def services(self, window: Window) -> list[str]:
        if self.config.services:
            return list(self.config.services)
        return sorted({s.service for s in self.spans(window) if analysis._entry(s)})

    def runtime_facts(self, window: str | None = None) -> list[RuntimeFact]:
        """Edges from traces, plus service-graph edges between services the traces didn't connect."""
        w = self.window(window)
        facts = analysis.runtime_edges(self.spans(w), w, self.config.sample_ratio)
        seen = {(f.source, f.target) for f in facts}
        if self.service_graph is not None:
            facts += [f for f in self.service_graph.facts(w) if (f.source, f.target) not in seen]
        if self.config.services:
            mine = set(self.config.services)
            facts = [f for f in facts if f.source in mine or f.target in mine]
        return facts

    def traffic(self, service: str, window: str | None = None) -> analysis.TrafficProfile:
        w = self.window(window)
        return analysis.traffic(self.spans(w), service, w, self.config.min_cell)

    def journeys(self, window: str | None = None, limit: int = 20) -> list[analysis.Journey]:
        w = self.window(window)
        spans = self.spans(w)
        if self.config.services:
            mine = set(self.config.services)
            traces = {s.trace_id for s in spans if s.service in mine}
            spans = [s for s in spans if s.trace_id in traces]
        return analysis.journeys(spans, limit, self.config.min_cell)

    def data(self, database: str) -> analysis.DataProfile:
        if database not in self.databases:
            raise KeyError(f"no database {database!r}; configured: {', '.join(sorted(self.databases)) or 'none'}")
        return analysis.data_profile(self.databases[database], database, self.contracts, self.config.min_cell)

    def profile(self, window: str | None = None) -> dict[str, Any]:
        """The domain's test-data profile, for testdata/profile.yaml in its governance repo."""
        w = self.window(window)
        return {
            "domain": self.config.domain,
            "generated_at": datetime.now(UTC).replace(microsecond=0).isoformat(),
            "window": w.text,
            "privacy": {
                "aggregates_only": True,
                "min_cell": self.config.min_cell,
                "classified_columns": "name and class only",
                "sample_ratio": self.config.sample_ratio,
            },
            "traffic": [self.traffic(s, w.text).model_dump(exclude={"window"}) for s in self.services(w)],
            "journeys": [j.model_dump() for j in self.journeys(w.text)],
            "data": [self.data(d).model_dump() for d in sorted(self.databases)],
        }
