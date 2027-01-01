# Sync with Apache Flink

How flink-rs stays in step with Apache Flink and Flink CDC ([AGENTS.md](../AGENTS.md), rule 10). Updated whenever
an upstream release is reviewed or a mapping changes; changes to this file need PMC approval.

## Upstream tracked: `master`

flink-rs tracks the `master` branches of Apache Flink and Apache Flink CDC, not a fixed release, so it follows the
newest optimizations and fixes. Every review, parity run and benchmark records the exact upstream commit it used, so
results stay reproducible; releases are used only where a released artifact is required, and then the newest one.

| Project | Tracked | Last reviewed commit | Version on `master` |
|---|---|---|---|
| Apache Flink CDC | `apache/flink-cdc` `master` | `6b6b5c80cc` (2026-12-31) | 3.8-SNAPSHOT, built against Flink 1.20.6 and 2.2.2 |
| Apache Flink | `apache/flink` `master` | `3e09a07c62` (2027-01-01) | 2.5-SNAPSHOT |
| Debezium (as bundled by Flink CDC `master`) | follows Flink CDC | – | 1.9.8.Final |
| Apache Iceberg (Flink connector) | the version Flink CDC `master`'s Iceberg pipeline connector uses | – | – |

## Concept mapping

| Flink / Flink CDC | flink-rs | Roadmap |
|---|---|---|
| `StreamRecord` / `DataChangeEvent` | rows of a `ChangeBatch` (Arrow), with an op per row | [00](phase1/00-architecture.md) |
| `SchemaChangeEvent` | `SchemaChange` message | [04](phase1/04-schema-tracking.md) |
| `CheckpointBarrier`, aligned checkpoints | `Barrier(n)`, aligned checkpoints | [06](phase1/06-checkpointing-state.md) |
| `CheckpointCoordinator` | checkpoint coordinator | [06](phase1/06-checkpointing-state.md) |
| Savepoint | savepoint (manual checkpoint, never expired) | [06](phase1/06-checkpointing-state.md) |
| `Source` / `SourceReader` / split enumerator | `Source` trait; snapshot chunk planner and readers | [00](phase1/00-architecture.md), [07](phase1/07-initial-snapshot.md) |
| `MySqlSource`, `MySqlSourceReader`, `BinlogSplitReader`, `SnapshotSplitReader` | `flink-rs-mysql-source` | [07](phase1/07-initial-snapshot.md) |
| `MySqlStreamingChangeEventSource` (Debezium, as patched by Flink CDC) | `flink-rs-mysql-client` + `flink-rs-mysql-binlog` | [01](phase1/01-binlog-framing.md)–[03](phase1/03-replication-client.md) |
| Incremental snapshot (chunks, low/high watermark, backfill) | the same algorithm | [07](phase1/07-initial-snapshot.md) |
| `TwoPhaseCommittingSink`, Iceberg `IcebergFilesCommitter` | Iceberg committer (pre-commit on barrier, commit on checkpoint complete) | [09](phase1/09-iceberg-commit.md) |
| Iceberg snapshot summary `flink.job-id`, `flink.max-committed-checkpoint-id` | `flink-rs.pipeline-id`, `flink-rs.checkpoint-id` | [09](phase1/09-iceberg-commit.md) |
| Network buffers and credit-based backpressure | bounded batch channels | [05](phase1/05-runtime-core.md) |
| Task, operator chain, parallelism | task, operator, parallelism | [05](phase1/05-runtime-core.md) |
| Metrics `busyTimeMsPerSecond`, `backPressuredTimeMsPerSecond`, `currentFetchEventTimeLag`, `currentEmitEventTimeLag`, checkpoint metrics | same names | [05](phase1/05-runtime-core.md), [10](phase1/10-pipeline-cli-operations.md) |
| Pipeline YAML (`source`, `sink`, `route`, `pipeline`) | pipeline YAML with the same blocks and option names | [10](phase1/10-pipeline-cli-operations.md) |

## Intended differences

Differences from Flink or Flink CDC behavior approved by the PMC, with the reason. Each is also listed in the
parity differences of [12](phase1/12-parity-benchmarks-release.md).

| Difference | Reason | Approved in |
|---|---|---|
| Snapshot rows into an empty Iceberg table are appended without equality deletes | fewer delete files; same table contents | [07](phase1/07-initial-snapshot.md) (initial plan) |
| One Iceberg writer per (table, partition) | fewer small files; same table contents | [08](phase1/08-iceberg-writer.md) (initial plan) |

## Upstream review log

| Date | Upstream | Reviewed | Outcome |
|---|---|---|---|
| 2027-01-01 | Flink CDC `master` at `6b6b5c80cc` | MySQL binlog decoding | FLINK-39824 (cached table filter) and FLINK-38846 (LinkedList iteration) are on `master` (and in 3.7.0, not 3.6.0); parity and benchmarks compare against `master`. flink-rs already takes the filter decision once per TABLE_MAP ([01](phase1/01-binlog-framing.md)). |
| 2027-01-01 | Flink CDC master | FLINK-39200, apache/flink-cdc#4679 (skip decoding rows of uncaptured tables) | open upstream; flink-rs does the same by design ([01](phase1/01-binlog-framing.md) P1-I01-T03). |
