# 08 · Iceberg writer

**Status:** not started
**Depends on:** 02, 05
**Crate:** `flink-rs-iceberg-sink`

## Goal

Write change batches into Iceberg data and delete files, as few and as well-formed as possible: correct upsert
semantics for primary-key tables, partitioned, at target file sizes, with Parquet encoded at full speed.

## Design

### Libraries

- `iceberg` (apache/iceberg-rust) for table metadata, catalogs, partition transforms, file writers and
  transactions; `parquet` and `arrow` (arrow-rs) for encoding. File IO through iceberg-rust's storage layer
  (S3, GCS, Azure, local).
- **Gaps** in iceberg-rust that Phase 1 needs (for example row-delta commits with delete files, equality delete
  writers, catalog coverage) are contributed **upstream** to apache/iceberg-rust rather than forked; T01 lists
  them at the start of the iteration.

### Modes

| Mode | For | Writes |
|---|---|---|
| `upsert` (default for tables with a primary key) | a mirror of the source table | data files + equality delete files on the key |
| `append` | changelog tables, tables without a key | data files with `_op` and source position columns |

### Upsert semantics

- Iceberg format v2; the table's identifier fields are the MySQL primary key.
- An insert writes the row. An update writes an equality delete of the key, then the new row. A delete writes an
  equality delete.
- **Same key twice within one checkpoint:** equality deletes of a commit do not apply to data files of the same
  commit (same sequence number). The writer therefore keeps, per open data file, a map from key to row position
  and writes a **position delete** for rows it wrote earlier in the same checkpoint, as Flink's Iceberg sink does.
  The map is bounded by the rows of the open checkpoint and spills to the delete file when large.
- **Snapshot rows** into an empty table are plain appends ([07](07-initial-snapshot.md)).

### Files

- **One writer per (table, partition)** in the router's assignment ([05](05-runtime-core.md)), so a partition's
  rows land in one file per checkpoint instead of one per writer task (the main source of small files in Flink
  pipelines).
- Files roll at `target-file-size` (default 512 MiB) or at a checkpoint; Parquet row groups of 128 MiB; zstd
  compression; dictionary encoding per column heuristics; column statistics for pruning; optional bloom filters on
  the key columns (so equality deletes can be applied cheaply by readers).
- Partition spec and sort order from the table; tables created by the pipeline get a configured spec (for example
  `day(updated_at)`).
- Encoding runs on the worker pool; a writer pipelines encoding and upload (multipart upload while the next row
  group encodes).

### Tables and schemas

- Create missing tables from the source schema, or require them to exist (`create-table: true|false`).
- Schema changes from [04](04-schema-tracking.md) applied as Iceberg schema updates before the batches that need
  them; type mapping from the shared schema module.
- Writing to tables previously written by Flink CDC is supported (same identifier fields and spec), for migration
  ([10](10-pipeline-cli-operations.md)).

## Tasks

- [ ] **P1-I08-T01** Gap analysis of apache/iceberg-rust for the features above; upstream issues/PRs opened for
  each gap, with the workaround if any until they land.
- [ ] **P1-I08-T02** Arrow → Parquet data file writer per partition with rolling and metrics.
- [ ] **P1-I08-T03** Equality delete writer and in-checkpoint position deletes.
- [ ] **P1-I08-T04** Append mode with `_op` and position columns.
- [ ] **P1-I08-T05** Catalogs: REST first, then AWS Glue, Hive Metastore, SQL; configured by the pipeline YAML.
- [ ] **P1-I08-T06** Table creation, schema evolution, partition spec and sort order handling.
- [ ] **P1-I08-T07** Pipelined encoding and multipart upload; memory budget integration.
- [ ] **P1-I08-T08** Tests: read back with a second engine (DuckDB or PyIceberg, and Trino in the nightly
  suite) and compare with the written batches; same-key-twice cases; all types.
- [ ] **P1-I08-T09** Benchmark B-WRITE: rows/s and MiB/s encoded per core, files and delete files per hour vs
  Flink's Iceberg sink.

### Stretch (after Phase 1 unless benchmarks demand it)

- Position deletes for all updates through a key → (file, position) index, or Iceberg v3 deletion vectors,
  removing equality deletes and most compaction work. Needs keyed state ([06](06-checkpointing-state.md)).

## Acceptance

- The parity suite ([12](12-parity-benchmarks-release.md)) reads identical tables through DuckDB/PyIceberg and
  Trino.
- Files per partition per checkpoint ≤ 1 data file + 1 delete file (plus rolled files above the target size).
