from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
import tempfile
from pathlib import Path

import pytest

PG_BIN = Path("/usr/lib/postgresql/16/bin")


def attr(key, value):
    if isinstance(value, int):
        return {"key": key, "value": {"intValue": str(value)}}
    return {"key": key, "value": {"stringValue": value}}


class Shop:
    """Builds OTLP/JSON for a small shop: frontend -> cart (gRPC), frontend -> orders (HTTP),
    orders -> ledger (no spans of its own), orders -> api.stripe.com (external),
    orders publishes orders.created, billing consumes it."""

    def __init__(self):
        self.by_service: dict[str, list[dict]] = {}
        self.n = 0
        self.t0 = 1_765_000_000_000_000_000

    def span(self, service, trace, parent, kind, start_ms, dur_ms, attrs, error=False):
        self.n += 1
        sid = f"{self.n:016x}"
        self.by_service.setdefault(service, []).append(
            {
                "traceId": trace,
                "spanId": sid,
                "parentSpanId": parent or "",
                "name": "op",
                "kind": kind,
                "startTimeUnixNano": str(self.t0 + start_ms * 1_000_000),
                "endTimeUnixNano": str(self.t0 + (start_ms + dur_ms) * 1_000_000),
                "attributes": [attr(k, v) for k, v in attrs.items()],
                "status": {"code": 2 if error else 0},
            }
        )
        return sid

    def checkout(self, i, fail=False):
        trace = f"{i:032x}"
        t = i * 1000
        root = self.span(
            "frontend",
            trace,
            None,
            2,
            t,
            120,
            {
                "http.request.method": "POST",
                "http.route": "/checkout",
                "url.full": f"https://shop/checkout?user={i}",
                "http.request.header.authorization": "Bearer secret",
            },
        )
        c = self.span(
            "frontend",
            trace,
            root,
            3,
            t + 5,
            10,
            {"rpc.system": "grpc", "rpc.service": "hipstershop.CartService", "rpc.method": "GetCart"},
        )
        self.span(
            "cartservice",
            trace,
            c,
            2,
            t + 6,
            8,
            {
                "rpc.system": "grpc",
                "rpc.service": "hipstershop.CartService",
                "rpc.method": "GetCart",
                "rpc.grpc.status_code": 0,
            },
        )
        c = self.span(
            "frontend", trace, root, 3, t + 20, 60, {"http.request.method": "POST", "server.address": "orders"}
        )
        o = self.span(
            "orders",
            trace,
            c,
            2,
            t + 21,
            58,
            {
                "http.request.method": "POST",
                "http.route": "/orders",
                "http.response.status_code": 500 if fail else 201,
                "http.request.body.size": 400 + i,
                "db.statement": f"insert into orders values ({i}, 'alice@example.com')",
            },
        )
        self.span("orders", trace, o, 3, t + 30, 5, {"http.request.method": "POST", "peer.service": "ledger"})
        self.span("orders", trace, o, 3, t + 40, 9, {"http.request.method": "POST", "server.address": "api.stripe.com"})
        self.span(
            "orders",
            trace,
            o,
            3,
            t + 45,
            2,
            {
                "db.system": "oracle",
                "server.address": "ORA-PROD.corp.example.com",
                "db.name": "ORDERS",
                "db.statement": "select * from orders where email='alice@example.com'",
            },
        )
        self.span(
            "orders",
            trace,
            o,
            4,
            t + 50,
            1,
            {
                "messaging.system": "kafka",
                "messaging.destination.name": "orders.created",
                "messaging.operation": "publish",
            },
        )
        self.span(
            "billing",
            trace,
            None,
            5,
            t + 70,
            3,
            {
                "messaging.system": "kafka",
                "messaging.destination.name": "orders.created",
                "messaging.operation": "process",
            },
        )

    def browse(self, i):
        trace = f"b{i:031x}"
        t = 100_000 + i * 1000
        root = self.span(
            "frontend", trace, None, 2, t, 30, {"http.request.method": "GET", "http.route": "/product/{id}"}
        )
        c = self.span(
            "frontend",
            trace,
            root,
            3,
            t + 2,
            20,
            {"http.request.method": "GET", "server.address": "orders.default.svc.cluster.local"},
        )
        self.span("orders", trace, c, 2, t + 3, 18, {"http.request.method": "GET", "http.route": "/orders/{id}"})

    def document(self):
        return {
            "resourceSpans": [
                {
                    "resource": {"attributes": [attr("service.name", s)]},
                    "scopeSpans": [{"scope": {"name": "test"}, "spans": spans}],
                }
                for s, spans in self.by_service.items()
            ]
        }


@pytest.fixture
def shop_traces(tmp_path) -> Path:
    shop = Shop()
    for i in range(30):
        shop.checkout(i, fail=i % 10 == 0)
    for i in range(12):
        shop.browse(i)
    d = tmp_path / "traces"
    d.mkdir()
    doc = shop.document()
    # Split across two lines, as the collector's file exporter writes batches.
    half = len(doc["resourceSpans"]) // 2
    (d / "batch.jsonl").write_text(
        json.dumps({"resourceSpans": doc["resourceSpans"][:half]})
        + "\n"
        + json.dumps({"resourceSpans": doc["resourceSpans"][half:]})
        + "\n"
    )
    return d


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="session")
def pg_dsn():
    """A Postgres to read statistics from: PG_TEST_DSN when set (CI), else a throwaway cluster."""
    if os.environ.get("PG_TEST_DSN"):
        yield os.environ["PG_TEST_DSN"]
        return
    if not (PG_BIN / "initdb").exists():
        pytest.skip("no Postgres available; set PG_TEST_DSN")
    as_user = ["runuser", "-u", "postgres", "--"] if os.geteuid() == 0 else []
    # Postgres refuses to run as root, and pytest's own temp tree is closed to other users.
    root = Path(tempfile.mkdtemp(prefix="valxel-obs-pg-"))
    if as_user:
        shutil.chown(root, "postgres")
    data = root / "data"
    port = _free_port()
    subprocess.run(
        [*as_user, str(PG_BIN / "initdb"), "-D", str(data), "-U", "postgres", "--auth=trust", "-E", "UTF8"],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        [
            *as_user,
            str(PG_BIN / "pg_ctl"),
            "-D",
            str(data),
            "-o",
            f"-p {port} -k {root} -c listen_addresses=127.0.0.1",
            "-l",
            str(root / "log"),
            "-w",
            "start",
        ],
        check=True,
        capture_output=True,
    )
    try:
        yield f"postgresql://postgres@127.0.0.1:{port}/postgres"
    finally:
        subprocess.run(
            [*as_user, str(PG_BIN / "pg_ctl"), "-D", str(data), "-m", "immediate", "stop"], capture_output=True
        )
        shutil.rmtree(root, ignore_errors=True)


@pytest.fixture(scope="session")
def shop_db(pg_dsn):
    import psycopg

    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("drop schema if exists shop cascade")
        conn.execute("create schema shop")
        conn.execute("create table shop.customers (id int primary key, email text, name text, tier text)")
        conn.execute(
            "create table shop.orders (id int primary key, customer_id int references shop.customers(id), total numeric, status text, note text)"
        )
        conn.execute("create table shop.flags (id int primary key, label text)")
        conn.execute(
            "insert into shop.customers select g, 'user' || g || '@example.com', 'Person ' || g, (array['gold','silver','bronze'])[1 + g % 3] from generate_series(1, 200) g"
        )
        conn.execute(
            "insert into shop.orders select g, 1 + g % 200, g * 1.5, (array['new','paid','shipped','cancelled'])[1 + g % 4], case when g % 5 = 0 then null else 'n' end from generate_series(1, 600) g"
        )
        conn.execute("insert into shop.flags values (1, 'a'), (2, 'b'), (3, 'c')")
        conn.execute("analyze shop.customers")
        conn.execute("analyze shop.orders")
        conn.execute("analyze shop.flags")
    return pg_dsn
