# Glossary

Terms used in the architecture pages, each with the page that explains it.

| Term | Meaning | Page |
| --- | --- | --- |
| Admission | The coordinator's decision whether a query may run now and on which workers. | [Optimizer](optimizer.md) |
| Adaptive execution (AQE) | Changing the plan while it runs, from observed sizes. | [Distributed execution](distributed.md#adaptive-execution) |
| Binder | The step that resolves names and types against the catalog. | [SQL front end](sql.md#binder) |
| Core crates | `goose-ir`, `goose-vector`, `goose-function`, `goose-optimizer`, `goose-exec`; they do no I/O. | [Crate boundaries](crates.md) |
| Credit | Permission to send a number of bytes or batches, granted by the receiver. | [Distributed execution](distributed.md#direct-tcp-shuffle) |
| Driver | One pipeline running on one thread. | [Execution engine](execution.md#scheduler) |
| Exchange | A plan node that moves rows between workers or threads. | [Physical planning](physical-plan.md#physical-properties) |
| Fixed point | Applying rules until a full round changes nothing. | [Optimizer](optimizer.md) |
| Global context | The one place library code reads environment, clock and CPU count. | [Crate boundaries](crates.md#host-access) |
| GooseFrame | The binary batch format for shuffle and spill (`GSF1`). | [Types](types.md#gooseframe) |
| Grace hash join | A hash join that partitions both inputs and joins one partition at a time. | [Memory and spilling](memory.md#grace-hash-join) |
| Memory pool | A tracker of reserved bytes against a limit; pools form a tree. | [Memory and spilling](memory.md#memory-pools) |
| Morsel | One unit of scheduled work, usually a slice of rows from one part of a file. | [Execution engine](execution.md) |
| Mount | A catalog or directory made visible under a name. | [Storage](storage.md#mounts) |
| Pipeline | A chain of operators that pass batches without stopping. | [Execution engine](execution.md) |
| Rendezvous hashing | Placement that ranks workers per item by a hash and picks the best. | [Distributed execution](distributed.md#scan-placement) |
| Runtime filter | A filter built from a join's build side during the query and applied to the probe side's scan. | [Execution engine](execution.md#runtime-filters) |
| Selection mask | A bitmap of the rows still live in a batch. | [Types](types.md#selection-masks) |
| Shuffle | Repartitioning rows by hash across workers. | [Distributed execution](distributed.md#shuffle) |
| Source range | A half-open range of UTF-8 byte offsets in the SQL text. | [SQL front end](sql.md#source-locations) |
| Spill | Writing operator state to disk when memory is refused. | [Memory and spilling](memory.md#spilling) |
| Stage | Part of a distributed plan that runs on workers without moving rows between machines. | [Distributed execution](distributed.md) |
| Stage execution mode | `auto`, `interactive` or `batch`: how stages overlap and recover. | [Distributed execution](distributed.md#stage-execution-modes) |
| Tenant | The customer or team a request belongs to; the unit of fair sharing and isolation. | [Security](security.md#scopes-tenants-and-quotas) |
| Topology | Which workers, and how many, run a query. | [Optimizer](optimizer.md) |
| WFQ | Weighted fair queuing: each query or tenant gets time in proportion to its weight. | [Execution engine](execution.md#scheduler) |
| Workspace | Mounts, secrets and settings that say where data lives. | [Storage](storage.md#workspace) |
| Workspace posture | `TrustedHost` or `RemoteUntrusted`: what a workspace may access. | [Storage](storage.md#workspace) |
| Zone map | Minimum and maximum per column for a block of data, used to skip blocks. | [Storage](storage.md#the-native-goose-format) |
