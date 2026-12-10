"""Database shape from Postgres's own statistics, on a read-only connection.

Reads `pg_class.reltuples` (row estimates), `pg_stats` null fractions, distinct counts and average
widths, column types, and foreign keys. It never selects `most_common_vals`, `most_common_freqs`,
`histogram_bounds` or any table's rows: those hold real values. Statistics are as fresh as the
database's last ANALYZE."""

from __future__ import annotations

from dataclasses import dataclass

TABLES = """
select c.relname, greatest(c.reltuples, 0)::bigint
from pg_class c join pg_namespace n on n.oid = c.relnamespace
where n.nspname = %s and c.relkind in ('r', 'p')
order by c.relname
"""

COLUMNS = """
select a.attrelid::regclass::text, a.attname, format_type(a.atttypid, a.atttypmod),
       s.null_frac, s.n_distinct, s.avg_width
from pg_attribute a
join pg_class c on c.oid = a.attrelid
join pg_namespace n on n.oid = c.relnamespace
left join pg_stats s on s.schemaname = n.nspname and s.tablename = c.relname and s.attname = a.attname
where n.nspname = %s and c.relkind in ('r', 'p') and a.attnum > 0 and not a.attisdropped
order by c.relname, a.attnum
"""

FOREIGN_KEYS = """
select cl.relname, ca.attname, pl.relname, pa.attname
from pg_constraint k
join pg_class cl on cl.oid = k.conrelid
join pg_class pl on pl.oid = k.confrelid
join pg_namespace n on n.oid = cl.relnamespace
join pg_attribute ca on ca.attrelid = k.conrelid and ca.attnum = k.conkey[1]
join pg_attribute pa on pa.attrelid = k.confrelid and pa.attnum = k.confkey[1]
where k.contype = 'f' and n.nspname = %s and array_length(k.conkey, 1) = 1
order by cl.relname, ca.attname
"""


@dataclass
class ColumnStats:
    table: str
    name: str
    data_type: str
    null_frac: float | None
    n_distinct: float | None  # Postgres convention: negative = minus the fraction of rows
    avg_width: int | None


class PostgresStats:
    def __init__(self, dsn: str, schema: str = "public", timeout_ms: int = 10_000):
        self.dsn = dsn
        self.schema = schema
        self.timeout_ms = timeout_ms

    def _rows(self, sql: str) -> list[tuple]:
        import psycopg  # optional dependency: pip install valxel-obs[postgres]

        with psycopg.connect(self.dsn, autocommit=False) as conn:
            conn.read_only = True
            with conn.cursor() as cur:
                cur.execute(f"set local statement_timeout = {int(self.timeout_ms)}")
                cur.execute(sql, (self.schema,))
                rows = cur.fetchall()
            conn.rollback()
        return rows

    def tables(self) -> dict[str, int]:
        return {name: int(rows) for name, rows in self._rows(TABLES)}

    def columns(self) -> list[ColumnStats]:
        out = []
        for table, name, dtype, null_frac, n_distinct, width in self._rows(COLUMNS):
            out.append(
                ColumnStats(
                    table=table.rsplit(".", 1)[-1].strip('"'),
                    name=name,
                    data_type=dtype,
                    null_frac=None if null_frac is None else float(null_frac),
                    n_distinct=None if n_distinct is None else float(n_distinct),
                    avg_width=width,
                )
            )
        return out

    def foreign_keys(self) -> list[tuple[str, str, str, str]]:
        return [tuple(r) for r in self._rows(FOREIGN_KEYS)]
