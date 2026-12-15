# ADR 0001: Aggregates only, behind read-only access

Status: accepted

## Context

Estate Mapper needs runtime evidence (which services call which, how often) to mark edges confirmed,
code-only or runtime-only, and the readiness check refuses feature work on edges without it. Test
data needs the shape of production: request mix, payload sizes, error rates, the journeys requests
take, row counts, null rates, cardinalities and the ratios between related tables. Both come from
production observability, which also holds personal, health and payment data.

## Decision

- One read-only server per domain, configured from the domain's governance repo. Credentials are
  named by environment variable, never written in the file, and should be read-only: a replica or a
  role that can read the catalogs, query-only tokens for tracing and Prometheus.
- Sources copy an allow-list of span attributes (route templates, methods, status codes, gRPC
  service and method, topic names, sizes, peer service). URLs, query strings, headers, statements
  and message bodies are never read.
- Database shape comes from Postgres's own statistics. The most-common-values and histogram columns
  are never selected, and no table is read.
- Every count below the minimum cell size (11, the tool's PHI rule) is suppressed. The size can be
  raised in config, not lowered.
- Columns a data contract classifies as pii, phi, financial or secret show their name and class
  only. Columns with no contract whose names look personal are treated the same way. An unknown
  class in a contract stops the server rather than being guessed at.
- Everything returned is an aggregate. Runtime facts name services as observability does; Estate Mapper
  maps them to components.

## Consequences

- No real record leaves production through this server, so its output can sit in a governance repo
  and reach agents.
- Some shape is lost: values of low-cardinality columns (status codes, tiers) aren't reported, so
  test-data generators take them from contracts and code instead.
- Call rates from sampled traces are estimates, scaled by the configured sample ratio; Prometheus
  service-graph metrics are unsampled but don't name operations.
- Statistics are as fresh as the database's last ANALYZE.
