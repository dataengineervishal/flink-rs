# 04 · Schema tracking and DDL

**Status:** not started
**Depends on:** 02, 03
**Crate:** `flink-rs-mysql-schema`

## Goal

Know the exact schema (names, types, nullability, defaults, primary key, charsets, enum values) of every captured
table at every point of the binlog, apply schema changes downstream in order, and survive restarts with the right
schema for the resume position.

## Design

- **Initial schema:** at start (and at snapshot start) read captured tables from `information_schema.COLUMNS`,
  `STATISTICS` and `SHOW CREATE TABLE`; map to the engine's schema type (MySQL type + Arrow type + Iceberg type).
- **DDL from the binlog:** `QUERY` events carry DDL text. Parse with `sqlparser-rs` (Apache 2.0, MySQL dialect);
  for statements it cannot parse, fall back to re-reading the table definition from the server **only** if the
  binlog position is current, else fail, since the live schema may already be newer.
- **Statements:** `CREATE TABLE` (incl. `LIKE`, `AS SELECT`), `ALTER TABLE` (add, drop, modify, change, rename
  column; change default; add or drop primary key; charset), `RENAME TABLE` (incl. multi-table), `DROP TABLE`,
  `TRUNCATE`, `CREATE/DROP DATABASE`. Ignore DDL of uncaptured tables after filtering, but track renames that bring
  a table into or out of scope.
- **Online schema change tools:** gh-ost and pt-online-schema-change write to a shadow table and rename it over the
  original. Track shadow tables (`_<table>_gho`, `_<table>_new`) and apply the swap as one schema change of the
  original table.
- **Schema history:** every change with its binlog position, stored with checkpoints
  ([06](06-checkpointing-state.md)); on restore, the schema at the checkpoint position is rebuilt from history,
  never from the live server.
- **Row decoding link:** a TABLE_MAP's column count and types are checked against the tracked schema; a mismatch
  is fatal (schema drift the tracker missed).
- **Downstream policy** per pipeline: `evolve` (apply to Iceberg where Iceberg allows: add column, widen types,
  rename, make optional), `fail`, or `ignore`. Changes Iceberg cannot express (incompatible type change, dropping
  a primary key column) follow `on-incompatible: fail | recreate-table`.

## Tasks

- [ ] **P1-I04-T01** Schema types: column, table, primary key, with MySQL → Arrow → Iceberg type mapping in one
  place (shared with [02](02-row-decoding.md) and [08](08-iceberg-writer.md)).
- [ ] **P1-I04-T02** Initial schema loader from `information_schema`, tested on every type.
- [ ] **P1-I04-T03** DDL parser layer over `sqlparser-rs`, with a corpus of real-world DDL statements (MySQL docs
  examples, tool-generated DDL) as test data; unsupported statements listed explicitly.
- [ ] **P1-I04-T04** Schema history store and point-in-time lookup.
- [ ] **P1-I04-T05** gh-ost and pt-osc handling, tested with the tools in containers.
- [ ] **P1-I04-T06** `SchemaChange` messages emitted in order with data ([00](00-architecture.md)).
- [ ] **P1-I04-T07** Evolution policy and Iceberg schema updates (with [08](08-iceberg-writer.md)).
- [ ] **P1-I04-T08** Tests: DDL between rows of the same transaction batch, DDL while a table is being
  snapshotted, rename chains, restart between a DDL and the next row.

## Acceptance

- Replaying a binlog with every supported DDL produces, at each position, the same schema as `SHOW CREATE TABLE`
  on a server restored to that position.
- The parity suite ([12](12-parity-benchmarks-release.md)) passes with schema changes in the workload.
