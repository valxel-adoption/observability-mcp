# Safe runtime pushes

Deploy a version 2 capable Estate Mapper before updating the nightly publisher. The existing runtime --push command posts one versioned snapshot per domain with source-level timestamps and completeness. Set VALXEL_WORKSPACE when the Mapper serves several workspaces. Failure is reported without printing the remote error message. A failed read sends no empty replacement. Source timestamps use UTC. An OTLP file is dated by its newest span. Replaying an unchanged file cannot advance freshness. Live trace reads share up to eight cached windows for at most 60 seconds per instance. The Mapper health check is independent of the publisher.

Declare sampling in the domain configuration. The default unknown, tail and per_service policies suppress numerical trace rates. Only use uniform with a known, constant sample_ratio in (0,1], including 1 for verified unsampled data. A Jaeger response at its limit makes the snapshot partial even at ratio 1. The rate is null because query truncation cannot be corrected by sampling. A successful full query does not establish that every service was instrumented.

For overlapping sources, use a compatible unsampled service graph for pair totals. Preserve the trace operation details separately. Never add pair totals and operation rates. The flat runtime output includes rate_basis. The version 2 push separates sources so the receiver can judge freshness independently.

A partial push can be accepted for diagnostics. Monitor the receiver's per-source state as well as publisher exit codes. When telemetry is enabled the publisher exports a refresh span, outcome counter and cap hits. Include the refresh instruments in the platform collector allowlist.

## Upgrade checks

Existing configurations default to unknown sampling. Numeric trace rates become null until the operator explicitly selects uniform sampling and verifies the ratio. Service-graph totals remain available.

An empty or undated offline file is omitted from the push. Mapper retains any previous observation with its original expiry. A never-seen expected source reports missing. If no other source is available the publisher exits nonzero without posting. A complete empty live query still has a valid clock. Non-finite service-graph samples are discarded before JSON encoding.
