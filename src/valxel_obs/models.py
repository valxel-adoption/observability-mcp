"""What the server reads and what it returns. Everything returned is an aggregate: edges and rates,
operation counts and timings, row counts and column statistics. No payload, field value or
identifier leaves this server."""

from __future__ import annotations

import re
from enum import StrEnum

from pydantic import BaseModel, Field


class SpanKind(StrEnum):
    INTERNAL = "internal"
    SERVER = "server"
    CLIENT = "client"
    PRODUCER = "producer"
    CONSUMER = "consumer"


class Span(BaseModel):
    """A span reduced to what the analyses need. Sources copy only allow-listed attributes."""

    trace_id: str
    span_id: str
    parent_id: str | None = None
    service: str
    kind: SpanKind = SpanKind.INTERNAL
    start_ns: int
    duration_ns: int = 0
    error: bool = False
    attrs: dict[str, str | int | float] = {}


class EdgeKind(StrEnum):
    HTTP = "http"
    GRPC = "grpc"
    TOPIC = "topic"
    DATABASE = "database"


class RuntimeFact(BaseModel):
    """An edge seen at runtime: the shape Estate Mapper takes on POST /v1/estate/runtime. Ends are service
    names as observability reports them; Estate Mapper maps them to components. Calls leaving the estate
    go to `external:http:<host>` or `external:database:<system>@<host>/<db>`; requests arriving
    from outside come from `external:inbound`."""

    source: str
    target: str
    kind: EdgeKind
    detail: str
    calls_per_min: float | None = None
    window: str
    rate_basis: str = "unknown"


class OperationStats(BaseModel):
    operation: str  # "GET /cart/{id}", "hipstershop.CartService/GetCart", "consume orders.created"
    count: int
    share: float
    error_rate: float
    duration_ms_p50: float
    duration_ms_p95: float
    request_bytes_p50: float | None = None
    request_bytes_p95: float | None = None


class TrafficProfile(BaseModel):
    service: str
    window: str
    operations: list[OperationStats]
    suppressed_operations: int = 0  # operations with fewer calls than the minimum cell size


class Journey(BaseModel):
    steps: list[str]  # "service: operation", in the order calls arrive
    count: int
    share: float


class ColumnProfile(BaseModel):
    name: str
    data_type: str | None = None
    classification: str | None = None  # pii, phi, financial, secret: then nothing else is reported
    null_rate: float | None = None
    distinct: int | None = None  # estimated distinct values
    avg_bytes: int | None = None


class TableProfile(BaseModel):
    name: str
    rows: int | None  # None when below the minimum cell size
    columns: list[ColumnProfile] = []


class Relationship(BaseModel):
    child: str  # "orders.customer_id"
    parent: str  # "customers.id"
    children_per_parent: float | None


class DataProfile(BaseModel):
    database: str
    tables: list[TableProfile]
    relationships: list[Relationship] = []


_WINDOW = re.compile(r"^(\d+)([mhd])$")


class Window(BaseModel):
    text: str = Field(pattern=r"^[1-9]\d*[mhd]$")

    @property
    def seconds(self) -> int:
        m = _WINDOW.match(self.text)
        assert m
        return int(m.group(1)) * {"m": 60, "h": 3600, "d": 86400}[m.group(2)]

    @property
    def minutes(self) -> float:
        return self.seconds / 60
