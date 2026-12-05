# Optimizer

The optimizer rewrites a logical plan into an equivalent plan that is cheaper to run. It lives in `goose-optimizer` and sees only plans and statistics, never data or files. It runs in two passes, because the best join order depends on how many workers will run the query, and that is known only after admission.

- **Before routing** (`optimize_pre_routing`): rewrites that are always worth doing.
- **After admission** (`finalize_for_topology`): join ordering for the chosen workers, then cleanup.

*Admission* is the step where a coordinator decides whether a query may run now and on which workers. See [Distributed execution](distributed.md).

## Pass 1: before routing

This pass normalizes the plan and then applies rewrite rules until nothing changes.

**Subqueries and single-use CTEs.** Subqueries and CTEs that are used once are normalized into joins and plain plan nodes.

**Scalar aggregates over a shared source.** Some queries compare each row with an aggregate over the same table, either a global one or one correlated by key. The optimizer computes such an aggregate exactly with a partitioned `Window` over the shared source, instead of a second scan. Guards keep the result correct when values are `NULL` or a group is empty. A tag dimension (`tag_dimension`) stops the rewrite from changing how many times a row is counted.

**Rule-based rewrites.** A fixed-point loop applies constant folding, filter pushdown, equivalence reasoning and projection pruning. *Fixed point* means the loop stops when a full round changes nothing.

**Logical properties.** The rules read facts about each plan node from one shared structure, `LogicalProperties`, computed in a single pass. It records:

- whether the node can fail at run time (`infallible`);
- which column sets are unique (`UniqueKeySet`);
- which columns are constant, without changing their representation;
- the known row ordering.

Rules that need these facts rewrite through `rewrite_with_properties`.

**Shared CTEs.** A CTE that is used more than once becomes a `WithCtes` node with `CteRef` references. Membership checks on the same group are deduplicated. As a result, admission prices a shared scan once per lexical definition, not once per reference.

## Common table expressions

How a CTE runs depends on how it is used:

- A definition used once is inlined.
- Repeated scans are also inlined when the path to them has only aliases, total filters and projections. Each reader can then prune columns and receive join filters on its own. A total filter is defined for every row and never raises an error.
- A definition is kept as one shared producer when a reference uses it through an aggregate, a join, a limit or an expression that can fail.
- A definition written `MATERIALIZED` is always evaluated once and shared.

How the binder resolves CTE names is in [SQL front end](sql.md#common-table-expressions-in-the-binder).

## Pass 2: join order for the chosen topology

Once the coordinator knows which workers will run the query, `finalize_for_topology` runs a single join-reordering pass (`JoinReorder`).

The search is bounded: it keeps a limited frontier of candidate plans. It enumerates connected subsets of the join graph once and shares that search across single-worker and multi-worker pools.

After join ordering, the pass repeats the rewrites that depend on join order: pushdown, join reductions and projection pruning.

## Statistics

Row-count estimates come from shared code in `goose-ir::stats`, including cardinality and scan statistics. The optimizer and the [physical planner](physical-plan.md#cardinality-and-size) use the same derivation.

Iceberg tables can supply extra statistics to join ordering; see [Storage and formats](storage.md#iceberg-planning-statistics).

## Code entry points

- `crates/goose-optimizer/src/lib.rs`: the two passes.
- `crates/goose-optimizer/src/rules/`: rewrite rules; `join_reorder/` for join ordering; `subquery/` and `cte.rs` for subqueries and CTEs.
- `crates/goose-ir/src/properties.rs`: logical properties.
- `crates/goose-ir/src/stats/`: shared statistics.
