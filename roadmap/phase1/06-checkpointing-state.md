# 06 · Checkpointing, state and recovery

**Status:** not started
**Depends on:** 05
**Crate:** `flink-rs-runtime`

## Goal

Consistent, periodic checkpoints of the whole pipeline (source offsets, snapshot progress, schema history, sink
pending files) so a restart resumes exactly where the last checkpoint left off, and sinks can commit exactly once.
The same mechanism as Flink's aligned checkpoints (Chandy–Lamport with barriers), for one process.

## Design

### Protocol

1. The **coordinator** triggers checkpoint `n` every `checkpoint.interval` (and on stop-with-checkpoint).
2. The **source** injects `Barrier(n)` at the next consistent point: after an XID (transaction boundary) in the
   binlog, or between snapshot chunks ([07](07-initial-snapshot.md)). Its state is the position at that point.
3. Each **operator**, once it has received `Barrier(n)` on every input (alignment; inputs that already delivered
   the barrier are paused), calls `snapshot_state(n)`, then forwards the barrier on every output.
4. Operator state is written to the **state backend**; when all are written, the coordinator writes the checkpoint
   **metadata** last. A checkpoint exists only when its metadata exists.
5. The coordinator calls `notify_checkpoint_complete(n)` on every operator; sinks commit
   ([09](09-iceberg-commit.md)).

Unaligned checkpoints are not needed in Phase 1: barriers wait at most for one batch per channel.

### State

| Owner | State | Size |
|---|---|---|
| MySQL source | GTID set, file/position, server UUID, snapshot chunk progress | small |
| Schema tracker | schema history since the oldest retained checkpoint | grows with DDL; stored as segments, shared between checkpoints |
| Iceberg writers | files written since the last checkpoint (paths, metrics, partition) | proportional to files per interval |
| Committer | pending commits per table and checkpoint | small |

### Backend

- **Object storage** (S3, GCS, Azure) or a local directory through one interface (`object_store` crate,
  Apache/MIT). Layout: `<root>/<pipeline-id>/chk-<n>/{_metadata, <operator>.state}`.
- The metadata is written with a conditional put (`If-None-Match`), so two processes of the same pipeline cannot
  both complete checkpoint `n` (split-brain guard).
- **Versioned encoding:** state is encoded with an explicit schema (protobuf via `prost`, Apache 2.0) and a format
  version, so a newer build reads older checkpoints. Breaking changes need a migration and a test.
- **Retention:** keep the last `k` completed checkpoints (default 3); **savepoints** (manual, `flink-rs
  checkpoint --savepoint`) are never deleted automatically.

### Recovery

- On start: load the latest completed checkpoint (or the one given with `--from-checkpoint`), restore operators,
  then start the source at the restored position. Sinks first finish commits pending in the restored state.
- Checkpoint failure (timeout, backend error) aborts that checkpoint; after `tolerable-failures` consecutive
  failures the pipeline fails.

## Tasks

- [ ] **P1-I06-T01** Coordinator: trigger, timeout, abort, completion, notifications; metrics (duration,
  size, alignment time, failures) with Flink's names where they exist.
- [ ] **P1-I06-T02** Barrier alignment in the runtime channels ([05](05-runtime-core.md)).
- [ ] **P1-I06-T03** State backend trait, object-store and local implementations, conditional metadata write.
- [ ] **P1-I06-T04** Versioned state encoding and a compatibility test that reads checkpoints produced by
  earlier builds (fixtures kept in `testdata/`).
- [ ] **P1-I06-T05** Retention, savepoints, restore from a chosen checkpoint.
- [ ] **P1-I06-T06** Schema history segments shared across checkpoints (no full rewrite per checkpoint).
- [ ] **P1-I06-T07** Failure-injection tests: kill the process before, during and after each protocol step;
  recovery always resumes from a completed checkpoint.
- [ ] **P1-I06-T08** Benchmark B-CP: checkpoint duration and overhead at intervals of 10 s, 60 s and 5 min
  (target: under 200 ms excluding sink flushes, no measurable throughput drop at 60 s).

## Acceptance

- Kill tests at every step recover with no lost or duplicated source transactions (verified with the sink from
  [09](09-iceberg-commit.md)).
- A checkpoint written by the previous build is restored by the current one.
