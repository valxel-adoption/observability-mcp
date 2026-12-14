"""Aggregates computed from spans and database statistics. Every function returns counts, rates,
timings or estimates; none returns a span, a value or an identifier."""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Iterable

from .models import (
    ColumnProfile,
    DataProfile,
    EdgeKind,
    Journey,
    OperationStats,
    Relationship,
    RuntimeFact,
    Span,
    SpanKind,
    TableProfile,
    TrafficProfile,
    Window,
)
from .privacy import MIN_CELL, classify
from .sources.postgres import PostgresStats

_INTERNAL_SUFFIXES = (".svc", ".svc.cluster.local", ".cluster.local", ".local", ".internal")


def _pct(values: list[float], q: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    i = min(len(s) - 1, max(0, round(q * (len(s) - 1))))
    return round(s[i], 2)


def _destination(span: Span) -> str | None:
    d = span.attrs.get("messaging.destination.name") or span.attrs.get("messaging.destination")
    return str(d) if d else None


def _is_messaging(span: Span) -> bool:
    return span.kind in (SpanKind.PRODUCER, SpanKind.CONSUMER) or "messaging.system" in span.attrs


def _method(span: Span) -> str:
    return str(span.attrs.get("http.request.method") or span.attrs.get("http.method") or "ANY")


def _call(server: Span | None, client: Span | None) -> tuple[EdgeKind, str]:
    """What kind of call an edge is, and its detail, from the server span where there is one."""
    spans = [s for s in (server, client) if s is not None]
    for s in spans:
        if s.attrs.get("rpc.system") == "grpc" or "rpc.service" in s.attrs:
            return EdgeKind.GRPC, str(s.attrs.get("rpc.service", "unknown"))
    route = next((s.attrs["http.route"] for s in spans if "http.route" in s.attrs), None)
    method = next((_method(s) for s in spans if _method(s) != "ANY"), "ANY")
    return EdgeKind.HTTP, f"{method} {route}" if route else method


_LOOPBACK = {"localhost", "127.0.0.1", "0.0.0.0", "::1"}


def _host(span: Span) -> str:
    return str(span.attrs.get("server.address") or span.attrs.get("net.peer.name") or "").lower()


def _is_external(host: str) -> bool:
    return bool(host) and host not in _LOOPBACK and "." in host and not host.endswith(_INTERNAL_SUFFIXES)


def _peer(span: Span) -> str | None:
    """The service a client span calls when that service has no spans of its own: peer.service, a
    host inside the cluster, or an external system (`external:http:<host>`)."""
    if span.attrs.get("peer.service"):
        return str(span.attrs["peer.service"])
    host = _host(span)
    if not host or host in _LOOPBACK:
        return None
    if _is_external(host):
        return f"external:http:{host}"
    if host.replace(".", "").isdigit():
        return None
    return host.split(".", 1)[0]


def _database(span: Span) -> str | None:
    """`external:database:<system>@<host>/<db>` for a database client span, named the way Estate Mapper
    names a datasource from config."""
    system = span.attrs.get("db.system")
    host = _host(span)
    if not system or not host or host in _LOOPBACK:
        return None
    name = span.attrs.get("db.name") or span.attrs.get("db.namespace")
    label = f"{system}@{host}" + (f"/{name}" if name else "")
    return f"external:database:{label.lower()}"


def runtime_edges(spans: Iterable[Span], window: Window, sample_ratio: float = 1.0) -> list[RuntimeFact]:
    spans = list(spans)
    by_id = {(s.trace_id, s.span_id): s for s in spans}
    children: dict[tuple[str, str], list[Span]] = defaultdict(list)
    for s in spans:
        if s.parent_id:
            children[(s.trace_id, s.parent_id)].append(s)

    counts: Counter[tuple[str, str, EdgeKind, str]] = Counter()
    for s in spans:
        if _is_messaging(s):
            continue
        parent = by_id.get((s.trace_id, s.parent_id)) if s.parent_id else None
        if parent is not None and parent.service != s.service and not _is_messaging(parent):
            kind, detail = _call(s, parent)
            counts[(parent.service, s.service, kind, detail)] += 1
        if s.kind == SpanKind.CLIENT:
            remote = [c for c in children.get((s.trace_id, s.span_id), []) if c.service != s.service]
            if remote:
                continue
            db = _database(s)
            if db:
                counts[(s.service, db, EdgeKind.DATABASE, str(s.attrs.get("db.system")))] += 1
                continue
            target = _peer(s)
            if target and target != s.service:
                kind, detail = _call(None, s)
                if target.startswith("external:"):
                    detail = target.split(":", 2)[2]  # the host: routes of third parties aren't ours to keep
                counts[(s.service, target, kind, detail)] += 1

    # Requests arriving from outside: entry spans with no parent anywhere in the trace.
    for s in spans:
        if s.kind == SpanKind.SERVER and not s.parent_id:
            counts[("external:inbound", s.service, EdgeKind.HTTP, operation_name(s))] += 1

    producers: dict[str, set[str]] = defaultdict(set)
    consumed: Counter[tuple[str, str]] = Counter()  # (topic, consumer) -> messages
    for s in spans:
        dest = _destination(s)
        if not dest:
            continue
        op = str(s.attrs.get("messaging.operation", ""))
        if s.kind == SpanKind.PRODUCER or op in ("publish", "send", "create"):
            producers[dest].add(s.service)
        elif s.kind == SpanKind.CONSUMER or op in ("receive", "process", "deliver"):
            consumed[(dest, s.service)] += 1
    for (dest, consumer), n in consumed.items():
        for producer in producers.get(dest, ()):
            if producer != consumer:
                counts[(producer, consumer, EdgeKind.TOPIC, dest)] += n

    scale = 1 / sample_ratio if sample_ratio > 0 else 1.0
    return [
        RuntimeFact(
            source=src,
            target=dst,
            kind=kind,
            detail=detail,
            calls_per_min=round(n * scale / window.minutes, 3),
            window=window.text,
        )
        for (src, dst, kind, detail), n in sorted(counts.items(), key=lambda kv: kv[0])
    ]


def operation_name(span: Span) -> str:
    if span.kind == SpanKind.CONSUMER or (_is_messaging(span) and _destination(span)):
        return f"consume {_destination(span) or 'unknown'}"
    if span.attrs.get("rpc.system") == "grpc" or "rpc.service" in span.attrs:
        return f"{span.attrs.get('rpc.service', 'unknown')}/{span.attrs.get('rpc.method', 'unknown')}"
    route = span.attrs.get("http.route")
    return f"{_method(span)} {route}" if route else f"{_method(span)} (no route)"


def _failed(span: Span) -> bool:
    if span.error:
        return True
    status = span.attrs.get("http.response.status_code") or span.attrs.get("http.status_code")
    if status is not None and int(status) >= 500:
        return True
    grpc = span.attrs.get("rpc.grpc.status_code")
    return grpc is not None and int(grpc) != 0


def _entry(span: Span) -> bool:
    """Spans where a service receives work: requests and consumed messages."""
    return span.kind in (SpanKind.SERVER, SpanKind.CONSUMER)


def traffic(spans: Iterable[Span], service: str, window: Window, min_cell: int = MIN_CELL) -> TrafficProfile:
    ops: dict[str, list[Span]] = defaultdict(list)
    for s in spans:
        if s.service == service and _entry(s):
            ops[operation_name(s)].append(s)
    total = sum(len(v) for v in ops.values())
    stats, suppressed = [], 0
    for name, members in sorted(ops.items(), key=lambda kv: -len(kv[1])):
        if len(members) < min_cell:
            suppressed += 1
            continue
        durations = [m.duration_ns / 1e6 for m in members]
        sizes = [
            float(v)
            for m in members
            if (
                v := m.attrs.get("http.request.body.size")
                or m.attrs.get("http.request_content_length")
                or m.attrs.get("messaging.message.body.size")
            )
            is not None
        ]
        stats.append(
            OperationStats(
                operation=name,
                count=len(members),
                share=round(len(members) / total, 4),
                error_rate=round(sum(_failed(m) for m in members) / len(members), 4),
                duration_ms_p50=_pct(durations, 0.5),
                duration_ms_p95=_pct(durations, 0.95),
                request_bytes_p50=_pct(sizes, 0.5) if len(sizes) >= min_cell else None,
                request_bytes_p95=_pct(sizes, 0.95) if len(sizes) >= min_cell else None,
            )
        )
    return TrafficProfile(service=service, window=window.text, operations=stats, suppressed_operations=suppressed)


def journeys(spans: Iterable[Span], limit: int = 20, min_cell: int = MIN_CELL, max_steps: int = 12) -> list[Journey]:
    """The sequences of operations a request passes through, most common first: each trace's entry
    spans in the order they start, with repeats in a row collapsed."""
    by_trace: dict[str, list[Span]] = defaultdict(list)
    for s in spans:
        if _entry(s):
            by_trace[s.trace_id].append(s)
    signatures: Counter[tuple[str, ...]] = Counter()
    for members in by_trace.values():
        steps: list[str] = []
        for s in sorted(members, key=lambda s: s.start_ns):
            step = f"{s.service}: {operation_name(s)}"
            if not steps or steps[-1] != step:
                steps.append(step)
        signatures[tuple(steps[:max_steps])] += 1
    total = sum(signatures.values())
    return [
        Journey(steps=list(sig), count=n, share=round(n / total, 4))
        for sig, n in signatures.most_common()
        if n >= min_cell
    ][:limit]


def data_profile(
    stats: PostgresStats, database: str, contracts: dict[str, str], min_cell: int = MIN_CELL
) -> DataProfile:
    rows = stats.tables()
    tables: dict[str, TableProfile] = {
        t: TableProfile(name=t, rows=n if n >= min_cell else None) for t, n in rows.items()
    }
    for c in stats.columns():
        table = tables.get(c.table)
        if table is None:
            continue
        cls = classify(c.table, c.name, contracts)
        if cls:
            table.columns.append(ColumnProfile(name=c.name, classification=cls))
            continue
        distinct = None
        if c.n_distinct is not None:
            if c.n_distinct >= 0:
                distinct = int(c.n_distinct)
            elif table.rows is not None:
                distinct = round(-c.n_distinct * table.rows)
        table.columns.append(
            ColumnProfile(
                name=c.name,
                data_type=c.data_type,
                null_rate=None if c.null_frac is None else round(c.null_frac, 4),
                distinct=distinct,
                avg_bytes=c.avg_width,
            )
        )
    rels = []
    for child_t, child_c, parent_t, parent_c in stats.foreign_keys():
        child_rows, parent_rows = tables.get(child_t), tables.get(parent_t)
        ratio = None
        if child_rows and parent_rows and child_rows.rows is not None and parent_rows.rows:
            ratio = round(child_rows.rows / parent_rows.rows, 2)
        rels.append(
            Relationship(child=f"{child_t}.{child_c}", parent=f"{parent_t}.{parent_c}", children_per_parent=ratio)
        )
    return DataProfile(database=database, tables=list(tables.values()), relationships=rels)
