# 09 · Iceberg commit protocol and exactly-once

**Status:** not started
**Depends on:** 06, 08
**Crate:** `flink-rs-iceberg-sink`

## Goal

Make each checkpoint's files visible in Iceberg exactly once, even when the process dies between writing files,
completing the checkpoint and committing, and when other writers (compaction, maintenance) commit to the same
tables concurrently.

## Design

### Two-phase commit over checkpoints

1. **Pre-commit** (on `Barrier(n)`): writers close their open files and hand the file metadata (data files, delete
   files, partition, metrics) to the committer; the committer adds them to its state for checkpoint `n`. Nothing is
   visible in Iceberg yet.
2. **Commit** (on `notify_checkpoint_complete(n)`): for each table, one Iceberg transaction adds checkpoint `n`'s
   data and delete files as one snapshot (a row delta), with the snapshot summary properties
   `flink-rs.pipeline-id` and `flink-rs.checkpoint-id = n`.
3. **Recovery:** pending commits in the restored state are checked against each table's history: the highest
   `flink-rs.checkpoint-id` committed by this pipeline is read from the snapshot summaries, and only later
   checkpoints are committed. Committing is therefore idempotent.

Checkpoints whose commit failed are retried in order; a later checkpoint never commits before an earlier one of
the same table.

### Concurrency with other writers

- Iceberg commits are optimistic: on conflict, refresh the table metadata and retry with backoff.
- Row-delta validation: data and delete files of the commit must still be valid against concurrent snapshots
  (no concurrent delete of files the commit's deletes reference; concurrent compaction rewriting data files is
  allowed when it preserves rows). The exact validation rules follow the Iceberg spec and Java implementation and
  are tested against a concurrent compaction job.
- **Orphans:** files written for a checkpoint that never completes are listed in the state of the failed attempt
  and deleted on recovery (never by listing storage prefixes).

### Many tables

- Tables commit independently; the checkpoint completes when all its tables have committed or failed. A failed
  table blocks only its own later commits and raises an alert; the pipeline fails after the configured retries.

## Tasks

- [ ] **P1-I09-T01** Committer operator: state, ordering, commit with summary properties.
- [ ] **P1-I09-T02** Idempotent recovery from snapshot summaries, including tables whose history was expired
  (fall back to a commit log kept in the checkpoint state).
- [ ] **P1-I09-T03** Conflict handling and retry; validation rules with tests against a concurrent compaction
  process.
- [ ] **P1-I09-T04** Orphan cleanup from failed attempts.
- [ ] **P1-I09-T05** Kill tests: after pre-commit, after checkpoint metadata, during the Iceberg commit, after the
  commit before notification. Each recovers to exactly one copy of every transaction.
- [ ] **P1-I09-T06** Metrics: commit duration, retries, conflicts, files and rows per commit, freshness (time from
  source commit to Iceberg visibility).

## Acceptance

- The exactly-once test in [11](11-testing-strategy.md) (random kills during a write workload, then comparison by
  primary key and GTID) passes 1,000 runs in the nightly suite.
