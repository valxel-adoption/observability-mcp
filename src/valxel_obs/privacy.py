"""The rules that keep production data out of everything this server returns.

- Sources copy only the span attributes listed here. URLs, query strings, headers, statements and
  message bodies are never read: an HTTP operation is named by its route template (`http.route`),
  or not at all.
- Any count below the minimum cell size (11 by default, the tool's rule for PHI) is suppressed.
- A database column a data contract classifies as pii, phi, financial or secret reports its name
  and class only. A column with no contract whose name looks personal is treated the same way:
  unknown columns fail closed, so a `name` column is treated as personal until a contract says
  otherwise.
- Database statistics come from the catalog's estimates (row counts, null fractions, distinct
  counts, widths); the most-common-values and histogram columns are never selected."""

from __future__ import annotations

import re

MIN_CELL = 11
CLASSIFIED = {"pii", "phi", "financial", "secret"}

ALLOWED_ATTRS = {
    "http.route",
    "http.request.method",
    "http.method",  # older semantic conventions
    "http.response.status_code",
    "http.status_code",
    "http.request.body.size",
    "http.request_content_length",
    "rpc.system",
    "rpc.service",
    "rpc.method",
    "rpc.grpc.status_code",
    "messaging.system",
    "messaging.destination.name",
    "messaging.destination",
    "messaging.operation",
    "messaging.message.body.size",
    "peer.service",
    "server.address",
    "net.peer.name",
    "db.system",
    "db.name",  # the database's name, not a statement
    "db.namespace",
}

# Column names that look personal or secret when no contract says otherwise.
_SENSITIVE = re.compile(
    r"(^|_)(e?mail|phone|mobile|ssn|sin|tax_?id|passport|licen[cs]e|dob|birth|name|first_?name|last_?name|"
    r"full_?name|surname|address|street|zip|postcode|postal|city|ip_?addr|password|passwd|secret|token|"
    r"api_?key|card|pan|cvv|iban|account_?(no|number)|routing|salary|income|diagnos|medical|patient|mrn|"
    r"insurance|lat(itude)?|lon(gitude)?|geo)($|_)",
    re.I,
)


def keep_attrs(attrs: dict) -> dict:
    return {k: v for k, v in attrs.items() if k in ALLOWED_ATTRS and isinstance(v, str | int | float)}


def classify(table: str, column: str, contracts: dict[str, str]) -> str | None:
    """The column's class from the data contracts ("orders.email" -> "pii"), else a guess from its
    name. Returns None only for columns that are neither declared sensitive nor look it."""
    declared = contracts.get(f"{table}.{column}")
    if declared is not None:
        return declared if declared in CLASSIFIED else None
    return "pii" if _SENSITIVE.search(column) else None


def suppress(count: int, min_cell: int = MIN_CELL) -> int | None:
    return None if count < min_cell else count
