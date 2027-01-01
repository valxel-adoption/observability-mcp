"""Read-only MCP tools over one domain's observability. Estate Mapper's runtime refresh, the domain agent
and the test-data generator call these; none of them can reach a span, a row or a value through it."""

from __future__ import annotations

import json
from typing import Any

from . import telemetry
from .config import InvalidWindow, Observability, UnknownDatabase

# Keep wire types stable. Only these exact input failures receive fixed public guidance.
_INPUT_ERRORS = {
    UnknownDatabase: ("KeyError", "Use a database identifier configured for this domain."),
    InvalidWindow: ("ValidationError", "Use a positive integer followed by m, h or d (for example 24h)."),
}


def build_server(obs: Observability) -> Any:
    from mcp.server.mcpserver import MCPServer  # optional dependency: pip install valxel-obs[service]
    from mcp.types import CallToolResult, TextContent, ToolAnnotations

    mcp = MCPServer(
        "valxel-observability",
        instructions=(
            f"Read-only, aggregate-only runtime evidence for the {obs.config.domain} domain: edges between "
            "services, traffic per operation, common journeys and database shape. Counts below "
            f"{obs.config.min_cell} are suppressed and classified columns show their name and class only."
        ),
    )
    # Reads from the domain's tracing, metrics and databases, all outside this server.
    read_only = ToolAnnotations(read_only_hint=True, open_world_hint=True)

    def answer(tool: str, fn: Any, *args: Any, **kwargs: Any) -> Any:
        with telemetry.tool_span(tool, domain=obs.config.domain) as out:
            try:
                result = fn(*args, **kwargs)
                rows = result if isinstance(result, list) else [result]
                values = [r.model_dump(mode="json") if hasattr(r, "model_dump") else r for r in rows]
                payload = json.dumps(values if isinstance(result, list) else values[0], indent=1, allow_nan=False)
                out["items"] = len(rows)
                return payload
            except Exception as exc:
                kind, hint = _INPUT_ERRORS.get(type(exc), (type(exc).__name__, None))
                error = {"type": kind}
                if hint:
                    error["hint"] = hint
                out.update(outcome="error", error_type=kind)
                return CallToolResult(
                    is_error=True, content=[TextContent(type="text", text=json.dumps({"error": error}))]
                )

    @mcp.tool(annotations=read_only)
    def runtime_edges(window: str = "") -> Any:
        """Edges between services seen at runtime over the window ("7d", "24h"): source, target, kind
        (http, grpc, topic), the route, gRPC service or topic, and calls per minute. Estate Mapper takes
        these on POST /v1/estate/runtime."""
        return answer("runtime_edges", obs.runtime_facts, window or None)

    @mcp.tool(annotations=read_only)
    def traffic_profile(service: str, window: str = "") -> Any:
        """A service's request mix: per operation, its share of calls, error rate, p50/p95 latency and
        request size. Operations with too few calls to report are counted, not named."""
        return answer("traffic_profile", obs.traffic, service, window or None)

    @mcp.tool(annotations=read_only)
    def journeys(window: str = "", limit: int = 20) -> Any:
        """The most common sequences of operations requests pass through, across services, with their
        share of traffic. Test journeys and load models start from these."""
        return answer("journeys", obs.journeys, window or None, max(1, min(limit, 100)))

    @mcp.tool(annotations=read_only)
    def data_profile(database: str) -> Any:
        """A database's shape from its statistics: row counts, per column null rate, distinct values
        and width, and children per parent for each foreign key. Classified columns show name and
        class only. Never reads rows."""
        return answer("data_profile", obs.data, database)

    @mcp.tool(annotations=read_only)
    def testdata_profile(window: str = "") -> Any:
        """The domain's whole test-data profile (traffic, journeys, data shape), as kept in
        testdata/profile.yaml in its governance repo."""
        return answer("testdata_profile", obs.profile, window or None)

    return mcp
