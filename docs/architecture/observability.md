# Observability

GooseDB explains what a query did in three ways. `EXPLAIN ANALYZE` shows the plan with measured costs. `goose profile` records CPU and waits for one local query. The `/metrics` endpoint exposes counters for running services. All three attribute cost to plan nodes or resources, so a slow query can be traced to the operator or device that caused it.

## Analyzed plans

An analyzed plan joins the optimizer's estimates to the operator tree that actually ran. It matches them by operator kind and input relations.

A complete filter pushed into a scan that is uniquely identified keeps that scan's output domain, so estimates still match after the pushdown.

The text renderer numbers the executed nodes. Join-search output refers to leaves by these numbers. A repeated scan has no number unless the execution identifies it uniquely.

## Measured cost per node

A local capture records exclusive thread CPU time and waits for each physical operator instance. The renderer sums the instances behind each plan node. It divides CPU time by input rows, or by output rows for sources.

A cost stays unmeasured when the operator has no identity, when it ran remotely, or when no clock was available.

## Profiling a local query

`goose profile` runs one SQL statement in a separate process and samples its CPU stacks from outside.

The engine reports operator boundaries and scheduler transitions to an optional observer in `goose-ir::timeline`. Boundaries are synchronous, so they mark exactly when an operator starts and stops.

The recorder attributes nested spans exclusively: time in a child is not also counted in its parent. It keeps time waiting in a runnable driver queue apart from time waiting for a physical thread. It matches CPU samples to spans by OS thread ID and by clock anchors taken at query start.

File formats and units of the capture are in the [CLI guide](../guide/cli-and-repl.md#capture-a-local-query).

## Metrics

Coordinators and workers expose Prometheus metrics at `/metrics`. Tenant metrics use the `goose_tenant_*` prefix. I/O scheduler metrics are listed in [Storage and formats](storage.md#io-scheduling).

## Code entry points

- `crates/goose-ir/src/timeline.rs`: timeline observer.
- `crates/goose-cli/src/profile/`: `goose profile`.
- `crates/goose-exec/src/metrics.rs`, `metrics/`: operator metrics.
- `crates/goose-control/src/metrics.rs`: Prometheus endpoint.
