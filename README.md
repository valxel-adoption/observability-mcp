# Valxel observability MCP

Read-only runtime evidence and test-data shape for one domain, from its traces, service-graph
metrics and database statistics. It returns aggregates only: edges and rates, counts and timings,
row counts and column statistics. No span, row, payload or value leaves it. See
[ADR 0001](docs/adr/0001-aggregates-only.md).

Two things use it:

- **Estate Mapper's runtime refresh.** `valxel-obs runtime --push` sends the edges seen at runtime to
  Estate Mapper, which marks each code edge confirmed or code-only, adds edges the code graph missed, and
  lets the readiness check pass for edges with runtime evidence. Run it nightly. It includes
  traffic leaving the estate (`external:http:<host>`, and `external:database:<system>@<host>/<db>`
  from database client spans) and traffic arriving from outside (`external:inbound`, from entry
  spans with no parent), so Estate Mapper can confirm external dependencies and exposure.
- **The test-data profile.** `valxel-obs profile` writes `testdata/profile.yaml` for the domain's
  governance repo: traffic per operation, common journeys and database shape, which test-data
  generators and performance tests use as their model.

## What it reads

| Source | Gives | Notes |
| --- | --- | --- |
| Traces: Jaeger query API, or OTLP/JSON files from a collector's file exporter | Edges with the route, gRPC service or topic; traffic per operation; journeys | Only allow-listed attributes are copied; rates are scaled by the sample ratio |
| Prometheus service-graph metrics (`traces_service_graph_request_total`) | Unsampled edges and rates | Names the protocol, not the operation; used for pairs traces didn't connect |
| Postgres statistics (`pg_class`, `pg_stats`, `pg_constraint`) | Row counts, null rates, distinct counts, widths, children per parent | Never selects values or rows; as fresh as the last ANALYZE |

## Privacy rules

- URLs, query strings, headers, SQL statements and message bodies are never read; an HTTP operation
  is named by its route template.
- Counts below 11 are suppressed (configurable upward only).
- Columns a data contract classifies as `pii`, `phi`, `financial` or `secret` report name and class
  only; columns with no contract whose names look personal (`email`, `name`, `dob`, `card`, ...)
  are treated the same way.
- An unknown class in a data contract stops the server.

## Running it

```sh
pip install -e ".[postgres,service]"

# Configuration lives in the domain's governance repo (see examples/obs.yaml); secrets come from
# the environment variables it names.
export JAEGER_RO_TOKEN=... LEDGER_RO_DSN=postgresql://ro@replica/ledger

valxel-obs runtime --config obs.yaml                                  # print runtime facts
# Shared Estate Mapper (S5). Project a fresh workspace-bound runtime.publish token for each run.
VALXEL_ESTATE_MAPPER_TOKEN_FILE=/run/obs/publisher.jwt valxel-obs runtime --config obs.yaml --push https://estate-mapper.internal
valxel-obs profile --config obs.yaml --out testdata/profile.yaml
valxel-obs mcp --config obs.yaml                                      # MCP tools over stdio
```

For a shared mapper the publisher needs only `runtime.publish`. If set, `VALXEL_WORKSPACE`
must match the credential. A missing or empty configured token file stops publication.
Beside a shared Estate Mapper, in the Valxel tool's chart (`observabilityMcp.publishers`),
`VALXEL_ESTATE_MAPPER_IDENTITY_FILE` holds the pod's own Kubernetes token and
`VALXEL_ESTATE_MAPPER_TOKEN_URL` is the tool's exchange. Each run trades one for a 4-minute token that can
only publish to one workspace, then sends the facts straight to Estate Mapper. Both settings are needed:
with either missing or blank, nothing is sent. `VALXEL_MESH_MTLS=1`, which the chart sets with the mesh
on, allows `http` to the tool's API for the exchange and to `estate-mapper` for the facts, where the mesh
makes it mutual TLS. Anywhere else it must be `https`.
Older standalone installations can still supply `VALXEL_ESTATE_MAPPER_API_KEY` with no
token file configured. Retire that key at the shared-service cutover.

## MCP tools

All read-only.

| Tool | Returns |
| --- | --- |
| `runtime_edges` | Edges seen at runtime: source, target, kind, route/service/topic, calls per minute; external hosts and databases; inbound entry points |
| `traffic_profile` | A service's operations: share, error rate, p50/p95 latency and request size |
| `journeys` | The most common sequences of operations across services, with their share |
| `data_profile` | A database's tables, columns and relationships from its statistics |
| `testdata_profile` | The whole profile, as kept in `testdata/profile.yaml` |

## Telemetry

`valxel-obs mcp` logs one JSON object per line on stderr at INFO (stdout is MCP's). With
`OTEL_EXPORTER_OTLP_ENDPOINT` set (and the `telemetry` extra, which the image has), each tool call is
a span, `valxel_obs.tool <name>`, and the metrics `valxel_obs.tool.calls` (by tool and outcome) and
`valxel_obs.tool.duration` are exported over OTLP (`telemetry.py`). They carry the tool, the domain,
the outcome and how many items came back: never the arguments' values or the results, which describe
the domain's traffic and data. A failure is marked by its error's type, not its message.

## Not in this release

- Tempo's and other backends' native query APIs (export OTLP files or use Jaeger-compatible query
  until then); Kafka metadata beyond what spans record; databases other than Postgres.
- Matching a runtime call to a specific operation when Estate Mapper confirms edges: Estate Mapper confirms per
  caller, provider and protocol today.

## License

Business Source License 1.1, the same terms as the Valxel SDLC tool. See [LICENSE](LICENSE).
