"""Where spans come from: OTLP JSON exports (files written by an OpenTelemetry collector's file
exporter) or Jaeger's query API. Each source copies only allow-listed attributes."""

from __future__ import annotations

import json
import time
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import Protocol

import httpx

from ..models import Span, SpanKind
from ..privacy import keep_attrs

_OTLP_KINDS = {
    1: SpanKind.INTERNAL,
    2: SpanKind.SERVER,
    3: SpanKind.CLIENT,
    4: SpanKind.PRODUCER,
    5: SpanKind.CONSUMER,
    "SPAN_KIND_INTERNAL": SpanKind.INTERNAL,
    "SPAN_KIND_SERVER": SpanKind.SERVER,
    "SPAN_KIND_CLIENT": SpanKind.CLIENT,
    "SPAN_KIND_PRODUCER": SpanKind.PRODUCER,
    "SPAN_KIND_CONSUMER": SpanKind.CONSUMER,
}


class TraceSource(Protocol):
    def spans(self, window_s: int) -> Iterable[Span]: ...


def _otlp_value(v: dict) -> str | int | float | None:
    for key in ("stringValue", "intValue", "doubleValue", "boolValue"):
        if key in v:
            raw = v[key]
            if key == "intValue":
                return int(raw)
            if key == "boolValue":
                return str(raw).lower()
            return raw
    return None  # arrays and maps are never needed


def _otlp_attrs(items: list[dict] | None) -> dict:
    return {a["key"]: _otlp_value(a.get("value", {})) for a in items or [] if "key" in a}


class OtlpFileSource:
    """OTLP/JSON: one ExportTraceServiceRequest per line (the collector's file exporter), or one
    document per file. Reads every *.json and *.jsonl file under `path`; spans older than the window
    (measured back from the newest span) are skipped."""

    def __init__(self, path: str | Path):
        self.path = Path(path)

    def _documents(self) -> Iterator[dict]:
        files = [self.path] if self.path.is_file() else sorted(self.path.rglob("*.json*"))
        for f in files:
            text = f.read_text()
            try:
                yield json.loads(text)
            except json.JSONDecodeError:
                for line in text.splitlines():
                    if line.strip():
                        yield json.loads(line)

    def spans(self, window_s: int) -> list[Span]:
        out: list[Span] = []
        for doc in self._documents():
            for rs in doc.get("resourceSpans", []):
                service = str(_otlp_attrs(rs.get("resource", {}).get("attributes")).get("service.name", "unknown"))
                for ss in rs.get("scopeSpans", rs.get("instrumentationLibrarySpans", [])):
                    for s in ss.get("spans", []):
                        start = int(s.get("startTimeUnixNano", 0))
                        end = int(s.get("endTimeUnixNano", start))
                        out.append(
                            Span(
                                trace_id=s["traceId"],
                                span_id=s["spanId"],
                                parent_id=s.get("parentSpanId") or None,
                                service=service,
                                kind=_OTLP_KINDS.get(s.get("kind", 1), SpanKind.INTERNAL),
                                start_ns=start,
                                duration_ns=max(0, end - start),
                                error=s.get("status", {}).get("code") in (2, "STATUS_CODE_ERROR"),
                                attrs=keep_attrs(_otlp_attrs(s.get("attributes"))),
                            )
                        )
        if not out:
            return out
        newest = max(s.start_ns for s in out)
        return [s for s in out if s.start_ns >= newest - window_s * 1_000_000_000]


class JaegerSource:
    """Jaeger's query API (`/api/services`, `/api/traces`). Samples up to `limit` traces per service
    over the window; rates are scaled by `sample_ratio` downstream, not here."""

    def __init__(
        self,
        url: str,
        services: list[str] | None = None,
        limit: int = 500,
        client: httpx.Client | None = None,
        token: str | None = None,
    ):
        self.url = url.rstrip("/")
        self.services = services
        self.limit = limit
        self.capped = False
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        self.client = client or httpx.Client(timeout=30, headers=headers)

    def _get(self, path: str, **params) -> dict:
        resp = self.client.get(f"{self.url}{path}", params=params)
        resp.raise_for_status()
        result = resp.json()
        if result.get("errors") or not isinstance(result.get("data"), list):
            raise RuntimeError("incomplete Jaeger response")
        return result

    def spans(self, window_s: int) -> list[Span]:
        self.capped = False
        services = self.services or [s for s in self._get("/api/services").get("data") or [] if s != "jaeger-query"]
        end_us = int(time.time() * 1_000_000)
        start_us = end_us - window_s * 1_000_000
        seen: dict[tuple[str, str], Span] = {}
        for service in services:
            data = self._get("/api/traces", service=service, start=start_us, end=end_us, limit=self.limit)
            if data.get("errors") or not isinstance(data.get("data"), list):
                raise RuntimeError("incomplete Jaeger response")
            self.capped |= len(data["data"]) >= self.limit
            for trace in data["data"]:
                procs = {pid: p.get("serviceName", "unknown") for pid, p in (trace.get("processes") or {}).items()}
                for s in trace.get("spans", []):
                    tags = {t["key"]: t.get("value") for t in s.get("tags", []) if "key" in t}
                    parent = next(
                        (r["spanID"] for r in s.get("references", []) if r.get("refType") == "CHILD_OF"), None
                    )
                    kind = str(tags.get("span.kind", "internal")).lower()
                    span = Span(
                        trace_id=s["traceID"],
                        span_id=s["spanID"],
                        parent_id=parent,
                        service=procs.get(s.get("processID"), "unknown"),
                        kind=SpanKind(kind) if kind in SpanKind.__members__.values() else SpanKind.INTERNAL,
                        start_ns=int(s.get("startTime", 0)) * 1000,
                        duration_ns=int(s.get("duration", 0)) * 1000,
                        error=tags.get("error") in (True, "true"),
                        attrs=keep_attrs(tags),
                    )
                    seen[(span.trace_id, span.span_id)] = span  # traces repeat across service queries
        return list(seen.values())
