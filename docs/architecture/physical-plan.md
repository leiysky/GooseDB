# Physical planning

The physical planner turns an optimized logical plan into a plan of concrete operators. It picks algorithms, such as which side of a join to build and how to count distinct values. It also decides where rows must move between workers. It lives in `goose-exec/src/planner/` and runs for both local and distributed queries, so both run the same operators.

## Lowering and property passes

The planner works in modules, each one a lowering step or a property pass:

| Module | Job |
| --- | --- |
| `physical` | Lowers logical nodes to physical operators. |
| `properties` | Enforces physical properties; see the next section. |
| `join`, `aggregate`, `order` | Choose join, aggregation and sort strategies. |
| `prune` | Removes columns no operator needs. |
| `build_side` | Chooses join build strategies. |
| `eager` | Eager planning steps. |
| `cardinality`, `size` | Estimate rows and bytes. |
| `display` | Prints physical plans. |

## Physical properties

One pass in `properties.rs` enforces four kinds of properties together.

**Distribution.** It inserts an exchange where rows must be partitioned differently. An *exchange* is a plan node that moves rows between workers or threads. When two hash exchanges on the same keys end up stacked, with only projections between them, `collapse_hash_exchange` removes the duplicate. It does this in a postorder walk.

**Uniqueness.** It tracks which keys are unique. A key can be unique across the whole query (`global`) or only within one partition (`local`). The unique key set (`UniqueKeySet`) tracks the two separately.

**Ordering.** It installs sorts where an order is required. A sort is placed after hash deduplication and after exchanges, so the order survives them.

**Filter lineage.** It records which scans may receive a runtime filter from which join (`LineageUse`, `ProbeScope`). A *runtime filter* is a filter built from one side of a join while the query runs and applied to the other side's scan. Through a grouped probe or build, the key domain of one hash aggregation can be published to another.

## Aggregation strategy

For `COUNT(DISTINCT)`, `aggregate.rs` chooses between two plans by cost:

- two-stage deduplication of (group, value) pairs;
- a compact local `COUNT(DISTINCT)`.

The choice depends on the topology and the memory budget.

## Join build strategy

Before stages are sent out, `build_side.rs` binds the join strategy for the side whose rows are kept. A side's rows are kept, for example, on the outer side of an outer join. Strategies include:

- membership and witness joins, which record which keys found a match;
- sharded summarization for inequality joins (`WitnessSpec::sharded`);
- contiguous open-addressing witness groups (`WitnessGroups`).

The planner compares the memory footprint of a local, resident build side when choosing.

## Cardinality and size

Row and byte estimates come from `cardinality.rs` and `size.rs`. Both use the shared row-count code in `goose-ir::stats`, the same code as the optimizer. Size estimates keep the decoded row width, so byte estimates match what the operators hold in memory.

## Execution mode

The plan also records the stage execution mode. It only matters for distributed queries; see [Distributed execution](distributed.md#stage-execution-modes).

## Code entry points

- `crates/goose-exec/src/planner.rs` and `planner/`: the planner.
- `crates/goose-exec/src/planner/properties.rs`: properties.
- `crates/goose-exec/src/planner/aggregate.rs`, `build_side.rs`: strategy choices.
