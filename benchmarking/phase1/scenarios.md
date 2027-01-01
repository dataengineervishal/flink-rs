# Phase 1 benchmark scenarios

Each scenario has an id used in the roadmap and in result folders. Component benchmarks compare one part of the
pipeline with its Flink CDC counterpart; end-to-end benchmarks compare whole pipelines on equal resources
([../README.md](../README.md)).

## Component benchmarks

| Id | Compares | Measures | Target |
|---|---|---|---|
| B-DEC | row decoding: `flink-rs-mysql-binlog` vs mysql-binlog-connector-java + Debezium deserializers (as configured by Flink CDC) on the same binlog files, from memory | row changes/s per core, allocation per row | ≥ 5× per core |
| B-SKIP | decoding with 10 %, 50 %, 100 % of rows captured, both systems with their skip options | throughput per share captured | flink-rs ≥ Flink CDC with its skip option at every share |
| B-NET | replication stream: client reading a live server's binlog to memory | MiB/s, CPU per MiB | ≥ 2× per core |
| B-RT | runtime overhead: generator → no-op sink | batches/s, per-batch overhead | < 2 % of decode cost |
| B-CP | checkpoint cost at 10 s, 60 s, 5 min intervals | duration, throughput drop | < 200 ms excluding flushes; no drop at 60 s |
| B-WRITE | Iceberg writer: Arrow → Parquet → object storage vs Flink's Iceberg sink | rows/s and MiB/s per core, files and delete files | ≥ 3× per core; ≤ 1 data + 1 delete file per partition per checkpoint |
| B-SNAP | snapshot of one large table (100 M rows, narrow and wide) | rows/s, source CPU and QPS, files | ≥ 2× rows/s at equal source load |

## End-to-end benchmarks

Every end-to-end scenario runs both systems at the same resource limits: 1, 2 and 4 cores with 2, 4 and 8 GiB.

| Id | Workload | Reports |
|---|---|---|
| E-STEADY | CDC at a constant rate, 20 tables, 70 % updates / 20 % inserts / 10 % deletes | max sustainable rate, cost per row, memory, freshness p50/p99, files per hour |
| E-BURST | steady rate with bursts of 2× and 5× for 30 min (a batch job rewriting tables) | peak lag, catch-up time, cost |
| E-WIDE | as E-STEADY with 100-column tables including JSON and TEXT | as E-STEADY |
| E-MANY | 500 small tables in one pipeline | memory, cost, files per hour |
| E-PARTIAL | server with 10 % of its binlog in captured tables | cost per captured row |
| E-FULL | `startup: initial` on 10 tables totalling 500 M rows, with concurrent writes | snapshot duration, source load, handover correctness, files produced |
| E-RECOVER | kill at random points of E-STEADY | recovery time, re-processed data |
| E-LONG | 24 h of E-STEADY with E-BURST bursts | memory growth, stability |

## Phase 1 targets (end to end)

Compared with Flink CDC on the same limits, in E-STEADY and E-BURST:

- **Cost:** at most half the CPU core-seconds per million row changes.
- **Memory:** at most a third of Flink's resident memory (TaskManager + JobManager) for the same pipeline.
- **Burst:** at least 2× the maximum sustainable rate per core, so bursts that create hours of lag in Flink CDC
  are absorbed in minutes.
- **Freshness:** p99 no worse than Flink CDC at the same checkpoint interval.
- **Files:** fewer data and delete files per hour for the same tables and partitioning.

Targets are hypotheses to be tested; missing one needs an explanation and a plan in the result's summary.
