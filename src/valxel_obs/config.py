"""Configuration for one domain's observability, and the facade the CLI and MCP tools share.

Secrets never sit in the file: database DSNs and API tokens are read from the environment
variables the file names (`dsn_env`, `token_env`), so the file can live in the domain's governance
repo. Every credential should be read-only: a replica or a role with SELECT on the catalogs, a
query-only token for the tracing backend and Prometheus."""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from threading import RLock
from time import monotonic
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError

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
    limit: int = Field(500, ge=1)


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
    sampling: Literal["uniform", "tail", "per_service", "unknown"] = "unknown"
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


@dataclass(frozen=True)
class TraceRead:
    spans: list[Span]
    observed_at: datetime | None
    fetched_at: datetime
    expires: float
    capped: bool


class UnknownDatabase(KeyError):
    """The requested database is not configured."""


class InvalidWindow(ValueError):
    """The supplied time window is invalid."""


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
        self._spans: dict[str, TraceRead] = {}
        self._lock = RLock()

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
        try:
            return Window(text=text or self.config.window)
        except ValidationError:
            if not text:
                raise  # a broken server default is not a client input error
            raise InvalidWindow("Use a positive integer followed by m, h or d.") from None

    def _read(self, window: Window) -> TraceRead:
        # One in-flight fetch per instance. A failed fetch never extends the previous TTL.
        with self._lock:
            cached = self._spans.get(window.text)
            if cached and monotonic() < cached.expires:
                return cached
            observed = datetime.now(UTC)
            spans = list(self.traces.spans(window.seconds)) if self.traces else []
            if isinstance(self.traces, OtlpFileSource):
                latest = max((s.start_ns for s in spans), default=0)
                observed = datetime.fromtimestamp(latest / 1e9, UTC) if latest > 0 else None
            capped = isinstance(self.traces, JaegerSource) and self.traces.capped
            read = TraceRead(spans, observed, datetime.now(UTC), monotonic() + 60, capped)
            self._spans.pop(window.text, None)
            if len(self._spans) >= 8:
                self._spans.pop(next(iter(self._spans)))
            self._spans[window.text] = read
            return read

    def spans(self, window: Window) -> list[Span]:
        return self._read(window).spans

    def services(self, window: Window) -> list[str]:
        if self.config.services:
            return list(self.config.services)
        return sorted({s.service for s in self.spans(window) if analysis._entry(s)})

    def snapshot(self, window: str | None = None) -> dict:
        """One domain refresh. Missing rates mean unknown. Never scale capped or biased samples."""
        w = self.window(window)
        sources = []
        mine = set(self.config.services or [])

        def add(name, observed, fetched, complete, facts):
            # Never fabricate a watermark for an undated offline source. Other feeds can still advance.
            if observed is None:
                return
            sources.append(
                dict(
                    source=name,
                    window=w.text,
                    observed_at=observed.isoformat(),
                    fetched_at=fetched.isoformat(),
                    complete=complete,
                    facts=[
                        f.model_dump(mode="json") for f in facts if not mine or f.source in mine or f.target in mine
                    ],
                )
            )

        if self.traces is not None:
            read = self._read(w)
            offline = isinstance(self.traces, OtlpFileSource)
            basis = "capped" if read.capped else self.config.sampling
            facts = analysis.runtime_edges(read.spans, w, self.config.sample_ratio if basis == "uniform" else 1)
            for f in facts:
                f.rate_basis = basis
                if basis != "uniform":
                    f.calls_per_min = None
            add(
                "otlp_file" if offline else "jaeger",
                read.observed_at,
                read.fetched_at,
                not read.capped and (not offline or bool(read.spans)),
                facts,
            )
        if self.service_graph is not None:
            start = datetime.now(UTC)
            pairs = self.service_graph.facts(w)
            for f in pairs:
                f.rate_basis = "service_graph"
            add("service_graph", start, datetime.now(UTC), True, pairs)
        return dict(version=2, domain=self.config.domain, sources=sources)

    def runtime_facts(self, window: str | None = None) -> list[RuntimeFact]:
        facts = [
            RuntimeFact.model_validate(row) for batch in self.snapshot(window)["sources"] for row in batch["facts"]
        ]
        pairs = {(f.source, f.target, f.kind) for f in facts if f.rate_basis == "service_graph"}
        for f in facts:
            if f.rate_basis != "service_graph" and (f.source, f.target, f.kind) in pairs:
                f.calls_per_min, f.rate_basis = None, "detail_only"
        return facts

    def traffic(self, service: str, window: str | None = None) -> analysis.TrafficProfile:
        w = self.window(window)
        return analysis.traffic(self.spans(w), service, w, self.config.min_cell)

    def journeys(self, window: str | None = None, limit: int = 20) -> list[analysis.Journey]:
        w = self.window(window)
        return self._journeys(self.spans(w), limit)

    def _journeys(self, spans, limit):
        if self.config.services:
            mine = set(self.config.services)
            traces = {s.trace_id for s in spans if s.service in mine}
            spans = [s for s in spans if s.trace_id in traces]
        return analysis.journeys(spans, limit, self.config.min_cell)

    def data(self, database: str) -> analysis.DataProfile:
        if database not in self.databases:
            raise UnknownDatabase("Use a configured database identifier.")
        return analysis.data_profile(self.databases[database], database, self.contracts, self.config.min_cell)

    def profile(self, window: str | None = None) -> dict[str, Any]:
        """The domain's test-data profile, for testdata/profile.yaml in its governance repo."""
        w = self.window(window)
        read = self._read(w)
        services = self.config.services or sorted({s.service for s in read.spans if analysis._entry(s)})
        return {
            "observed_at": read.observed_at.isoformat() if read.observed_at else None,
            "capped": read.capped,
            "sampling": self.config.sampling,
            "domain": self.config.domain,
            "generated_at": datetime.now(UTC).replace(microsecond=0).isoformat(),
            "window": w.text,
            "privacy": {
                "aggregates_only": True,
                "min_cell": self.config.min_cell,
                "classified_columns": "name and class only",
                "sample_ratio": self.config.sample_ratio,
            },
            "traffic": [
                analysis.traffic(read.spans, s, w, self.config.min_cell).model_dump(exclude={"window"})
                for s in services
            ],
            "journeys": [j.model_dump() for j in self._journeys(read.spans, 20)],
            "data": [self.data(d).model_dump() for d in sorted(self.databases)],
        }
