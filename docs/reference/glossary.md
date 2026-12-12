# Glossary

Terms used across the GooseDB documentation, each linked to the architecture page that explains it.

| Term | Meaning | Page |
| --- | --- | --- |
| Admission | The coordinator's decision whether a query may run now and on which workers. | [Optimizer](/architecture/optimizer) |
| Adaptive execution (AQE) | Changing the plan while it runs, from observed sizes. | [Distributed execution](/architecture/distributed#adaptive-execution) |
| Binder | The step that resolves names and types against the catalog. | [SQL front end](/architecture/sql#binder) |
| Core crates | `goose-ir`, `goose-vector`, `goose-function`, `goose-optimizer`, `goose-exec`; they do no I/O. | [Crate boundaries](/architecture/crates) |
| Credit | Permission to send a number of bytes or batches, granted by the receiver. | [Distributed execution](/architecture/distributed#direct-tcp-shuffle) |
| Driver | One pipeline running on one thread. | [Execution engine](/architecture/execution#scheduler) |
| Exchange | A plan node that moves rows between workers or threads. | [Physical planning](/architecture/physical-plan#physical-properties) |
| Fixed point | Applying rules until a full round changes nothing. | [Optimizer](/architecture/optimizer) |
| Flock | A temporary group of compute nodes. A name lets sessions share the group. | [Flock compute control plane](/architecture/compute-control-plane) |
| Global context | The one place library code reads environment, clock and CPU count. | [Crate boundaries](/architecture/crates#host-access) |
| GooseFrame | The binary batch format for shuffle and spill (`GSF1`). | [Types](/architecture/types#gooseframe) |
| Grace hash join | A hash join that partitions both inputs and joins one partition at a time. | [Memory and spilling](/architecture/memory#grace-hash-join) |
| Memory pool | A tracker of reserved bytes against a limit; pools form a tree. | [Memory and spilling](/architecture/memory#memory-pools) |
| Morsel | One unit of scheduled work, usually a slice of rows from one part of a file. | [Execution engine](/architecture/execution) |
| Mount | A catalog or directory made visible under a name. | [Storage](/architecture/storage#mounts) |
| Pipeline | A chain of operators that pass batches without stopping. | [Execution engine](/architecture/execution) |
| Rendezvous hashing | Placement that ranks workers per item by a hash and picks the best. | [Distributed execution](/architecture/distributed#scan-placement) |
| Runtime filter | A filter built from a join's build side during the query and applied to the probe side's scan. | [Execution engine](/architecture/execution#runtime-filters) |
| Selection mask | A bitmap of the rows still live in a batch. | [Types](/architecture/types#selection-masks) |
| Shuffle | Repartitioning rows by hash across workers. | [Distributed execution](/architecture/distributed#shuffle) |
| Source range | A half-open range of UTF-8 byte offsets in the SQL text. | [SQL front end](/architecture/sql#source-locations) |
| Spill | Writing operator state to disk when memory is refused. | [Memory and spilling](/architecture/memory#spilling) |
| Stage | Part of a distributed plan that runs on workers without moving rows between machines. | [Distributed execution](/architecture/distributed) |
| Stage execution mode | `auto`, `interactive` or `batch`: how stages overlap and recover. | [Distributed execution](/architecture/distributed#stage-execution-modes) |
| Tenant | The customer or team a request belongs to; the unit of fair sharing and isolation. | [Security](/architecture/security#scopes-tenants-and-quotas) |
| Topology | Which workers, and how many, run a query. | [Optimizer](/architecture/optimizer) |
| WFQ | Weighted fair queuing: each query or tenant gets time in proportion to its weight. | [Execution engine](/architecture/execution#scheduler) |
| Workspace | Mounts, secrets and settings that say where data lives. | [Storage](/architecture/storage#workspace) |
| Workspace posture | `TrustedHost` or `RemoteUntrusted`: what a workspace may access. | [Storage](/architecture/storage#workspace) |
| Zone map | Minimum and maximum per column for a block of data, used to skip blocks. | [Storage](/architecture/storage#the-native-goose-format) |
