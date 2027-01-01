# 05 · Runtime core: tasks, channels, backpressure

**Status:** not started
**Depends on:** 00
**Crate:** `flink-rs-runtime`

## Goal

The execution engine that Flink's runtime provides to Flink CDC, for one process: a pipeline graph of operators
running as tasks, connected by bounded channels with backpressure, under one memory budget, with lifecycle,
failure handling and metrics. Designed so Phase 4 can place operators in different processes without changing
operator code.

## Design

- **Graph:** a directed acyclic graph built from the pipeline definition: source → decoder pool → router →
  per-table writers → committer. Nodes have a parallelism (snapshot readers, table writers); edges are
  `forward` (one to one), `hash(table)` or `hash(table, partition)` and `broadcast` (barriers, schema changes).
- **Tasks:** each operator instance is an async task; CPU-heavy operator code runs on the worker pool through a
  bounded handoff, never blocking the async executor ([00](00-architecture.md), threading model).
- **Channels:** bounded, batch-granular (capacity in batches and bytes), single-producer where possible. A full
  channel suspends the producer; this is the backpressure mechanism, from the sink back to the socket.
- **Ordering:** per-table order is preserved from binlog to writer: a table is routed to exactly one writer
  instance, and the reordering stage after parallel decoding restores binlog order.
- **Memory budget:** a process-wide accountant; in-flight batches reserve bytes when created and release them when
  dropped. Writers flush when their share is exhausted; readers wait.
- **Lifecycle:** start (restore state, open connections), run, stop with a checkpoint (drain, final checkpoint,
  exit 0), cancel (exit without checkpoint), fail (exit non-zero; restart policy decides).
- **Restart policy:** in-process restart from the last checkpoint with exponential backoff, or exit for an
  external supervisor (Kubernetes) to restart; both paths restore the same way.
- **Metrics** (Prometheus, OpenMetrics): per operator records and bytes in/out, busy and backpressured time (same
  definitions as Flink's `busyTimeMsPerSecond` / `backPressuredTimeMsPerSecond`, so dashboards compare), channel
  occupancy, memory reservations; per source lag ([10](10-pipeline-cli-operations.md)).
- **Tracing:** `tracing` spans per checkpoint and per commit; logs are structured JSON.

## Tasks

- [ ] **P1-I05-T01** Graph model and builder from a pipeline definition; validation (cycles, missing
  operators, parallelism).
- [ ] **P1-I05-T02** Bounded batch channels with byte accounting; benchmark against `tokio::sync::mpsc` and
  `crossbeam` variants and keep the fastest that meets the semantics.
- [ ] **P1-I05-T03** Worker pool for CPU work with bounded submission; pinning option for dedicated cores.
- [ ] **P1-I05-T04** Router: hash partitioning by table (and partition key) with stable assignment.
- [ ] **P1-I05-T05** Memory accountant and budget configuration; tests that a slow sink bounds memory.
- [ ] **P1-I05-T06** Lifecycle, stop-with-checkpoint, cancel, failure propagation, restart policy.
- [ ] **P1-I05-T07** Operator metrics with Flink-compatible names where a Flink metric exists.
- [ ] **P1-I05-T08** Benchmark B-RT: a generator source → no-op sink pipeline; batches/s and per-batch overhead
  (target: runtime overhead < 2 % of decode cost at default batch size).

## Acceptance

- A pipeline of synthetic operators runs, applies backpressure (memory stays within budget when the sink stalls),
  stops cleanly with a final checkpoint, and restarts.
- Runtime overhead measured in B-RT.
