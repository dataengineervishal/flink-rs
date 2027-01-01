# Phase 1: MySQL → Apache Iceberg

## Goal

Replicate MySQL tables into Apache Iceberg tables continuously: a consistent **full load** (initial snapshot)
followed by **change data capture** from the binlog, with **exactly-once** results, resumable after any failure,
and at lower cost than Apache Flink with Flink CDC for the same pipeline.

A Phase 1 pipeline:

```yaml
source:
  type: mysql
  hostname: mysql.example
  tables: shop\.orders, shop\.order_items, shop\..*_log
  startup: initial            # snapshot, then binlog; or latest, or from a GTID set / position / timestamp
sink:
  type: iceberg
  catalog: { type: rest, uri: http://catalog.example:8181, warehouse: s3://warehouse/ }
  namespace: shop
  upsert: true                # primary-key tables: updates and deletes applied; false: append-only changelog
checkpoint:
  interval: 60s
  storage: s3://checkpoints/shop-to-iceberg/
```

## What has to be built

Phase 1 needs the parts of a stream processing engine that Flink provides to Flink CDC: a runtime with tasks,
bounded channels and backpressure, checkpointing with aligned barriers, durable state, a two-phase-commit sink
protocol, recovery, configuration, metrics and operations. Phase 1 builds them for a single process; Phase 4 makes
them distributed, so the interfaces are designed for that from the start ([00-architecture.md](00-architecture.md)).

```
                          ┌──────────────────────── one flink-rs process per source server ───────────────────────┐
 MySQL ── replication ──▶ │ binlog reader ─▶ decoder pool ─▶ change router ─▶ table writers ─▶ committer ─┐        │
 (primary   protocol      │      ▲              (Arrow)          (per table)     (Parquet)      (Iceberg)   │        │
  or replica)             │ snapshot readers ─ chunk planner                                              │        │
           ── SELECT ───▶ │  (parallel)                                                                   ▼        │
                          │ checkpoint coordinator ◀──── barriers through every channel ────  state: offsets,      │
                          │ schema registry (DDL history)        metrics · health · CLI      pending files ─▶ S3  │
                          └────────────────────────────────────────────────────────────────────────────────────────┘
```

## Iterations

| # | Iteration | Status | Tasks done | Depends on | Rough size |
|---|---|---|---|---|---|
| 00 | [Architecture and engine contracts](00-architecture.md) | in progress | 1/6 | – | 1–2 weeks |
| 01 | [Binlog framing](01-binlog-framing.md) | in progress | 4/11 | – | 1–2 weeks left |
| 02 | [Row decoding into Arrow](02-row-decoding.md) | in progress | 4/15 | 01 | 2–3 weeks left |
| 03 | [MySQL replication client](03-replication-client.md) | not started | 0/9 | 01 | 3–4 weeks |
| 04 | [Schema tracking and DDL](04-schema-tracking.md) | not started | 0/8 | 02, 03 | 4–5 weeks |
| 05 | [Runtime core: tasks, channels, backpressure](05-runtime-core.md) | not started | 0/8 | 00 | 4–6 weeks |
| 06 | [Checkpointing, state and recovery](06-checkpointing-state.md) | not started | 0/8 | 05 | 4–6 weeks |
| 07 | [Initial snapshot (full load)](07-initial-snapshot.md) | not started | 0/9 | 03, 04, 06 | 5–7 weeks |
| 08 | [Iceberg writer](08-iceberg-writer.md) | not started | 0/9 | 02, 05 | 4–6 weeks |
| 09 | [Iceberg commit protocol and exactly-once](09-iceberg-commit.md) | not started | 0/6 | 06, 08 | 3–4 weeks |
| 10 | [Pipeline definition, CLI and operations](10-pipeline-cli-operations.md) | not started | 0/7 | 05 | 3–4 weeks |
| 11 | [Testing strategy and infrastructure](11-testing-strategy.md) | in progress | 2/9 | – (grows with each) | ongoing |
| 12 | [Parity, benchmarks and release criteria](12-parity-benchmarks-release.md) | not started | 0/13 | all | 3–4 weeks |

**Tasks done** counts the ticked tasks in each iteration file (Phase 1: 11 of 118).

Sizes are for one experienced engineer and include tests; iterations without a dependency path between them run
in parallel. With three to four people, Phase 1 is roughly 6–9 months.

```mermaid
graph LR
  I00[00 architecture] --> I05[05 runtime]
  I01[01 framing] --> I02[02 row decoding]
  I01 --> I03[03 replication client]
  I02 --> I04[04 schema tracking]
  I03 --> I04
  I05 --> I06[06 checkpointing]
  I05 --> I08[08 Iceberg writer]
  I02 --> I08
  I05 --> I10[10 pipeline + CLI]
  I03 --> I07[07 snapshot]
  I04 --> I07
  I06 --> I07
  I06 --> I09[09 commit + exactly-once]
  I08 --> I09
  I07 --> I12[12 parity + release]
  I09 --> I12
  I10 --> I12
```

## Milestones

| Milestone | Iterations | Demonstrates |
|---|---|---|
| M1: binlog to Arrow | 01, 02, 03 | stream a live MySQL binlog and decode every captured row into Arrow |
| M2: CDC to Iceberg | + 04, 05, 06, 08, 09, 10 | binlog-only pipeline (`startup: latest`) into Iceberg, exactly-once across kills |
| M3: full load + CDC | + 07 | `startup: initial`: snapshot merged with the binlog, no locks, resumable mid-snapshot |
| M4: Phase 1 release | + 11, 12 | parity with Flink CDC on every test, benchmark report published |

## Definition of done for Phase 1

1. **Correctness**
   - Data in Iceberg equals the source after any workload and any sequence of process kills, restarts and MySQL
     failovers, checked by the parity suite ([12](12-parity-benchmarks-release.md)).
   - Every MySQL type is supported or rejected at start-up with a clear error.
   - Schema changes are applied or rejected by policy; none is lost.
2. **Parity with Flink CDC:** the same tables, types, semantics and change streams as Flink CDC 3.x for the same
   workload.
3. **Performance:** at least the Phase 1 targets in [../../benchmarking/phase1/scenarios.md](../../benchmarking/phase1/scenarios.md)
   against Flink CDC on equal resources, results in `benchmarking/results/`.
4. **Operations:** one binary and a container image, pipeline YAML, Prometheus metrics, health endpoints, stop with a
   checkpoint, documented upgrade and recovery procedures.
5. **Project rules:** [AGENTS.md](../../AGENTS.md) and [CONTRIBUTING.md](../../CONTRIBUTING.md) hold (headers,
   licenses, no proprietary content, benchmarks for hot paths).

## Out of scope for Phase 1

Distributed execution across processes, keyed state beyond the sink's needs, transforms other than table and
column selection, sinks other than Iceberg, MariaDB, MySQL before 5.7, SQL.
