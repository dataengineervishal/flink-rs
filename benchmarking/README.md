# Benchmarking

flink-rs exists to run Flink-style pipelines at lower cost, so every phase is benchmarked against Apache Flink
(with Flink CDC for Phase 1) on equal terms, and the results are kept here with everything needed to reproduce
them.

| Folder | Holds |
|---|---|
| [phase1/](phase1/) | Phase 1 scenarios, targets and harness |
| [results/](results/) | one folder per benchmark run: configuration, raw numbers, summary |

## Rules for a fair comparison

1. **Same hardware and limits.** Both systems run on the same machine type with the same CPU and memory limits
   (container limits, not host totals). The source MySQL and the object storage/catalog are shared and outside
   those limits.
2. **Same work.** Same source data, workload, tables, sink configuration (format version, partition spec, target
   file size, compression), checkpoint interval and delivery guarantee.
3. **Flink configured well.** Flink and Flink CDC are built from a recent `master` (commit recorded; see
   [../roadmap/flink-sync.md](../roadmap/flink-sync.md)) and use documented best practice for the
   resources (parallelism, TaskManager memory, G1, object reuse, checkpoint settings); the configuration is
   committed with the results. A benchmark that handicaps Flink is not a result.
4. **Steady state and warm-up.** Report steady-state numbers after a warm-up (JIT for Flink, caches for both);
   report start-up and recovery separately.
5. **Repetitions.** At least 3 runs per point; report the median and the spread (min–max). Discard nothing
   without saying why.
6. **Correctness first.** A run counts only if the parity check ([../roadmap/phase1/11-testing-strategy.md](../roadmap/phase1/11-testing-strategy.md))
   passes for both systems afterwards.
7. **Synthetic, reproducible data.** Workloads come from the seeded generator; never from real or private data.
8. **Everything committed.** Versions (flink-rs commit, Flink, Flink CDC, MySQL, JDK, Rust), hardware, limits,
   configurations, raw outputs and the commands used.

## Metrics

| Metric | Definition |
|---|---|
| Throughput | rows (snapshot) or row changes (CDC) per second, steady state |
| Cost per row | CPU core-seconds per million rows, from cgroup CPU accounting |
| Memory | peak and steady resident memory (RSS), from cgroup memory accounting |
| Freshness | time from a transaction's commit in MySQL to its visibility in Iceberg (marker rows), p50/p99 |
| Lag under burst | maximum source lag during a burst above the steady rate, and time to catch up |
| Files | data and delete files created per hour, average file size |
| Storage requests | object-store PUT/GET/LIST per hour (cost driver) |
| Recovery | time from a kill to resumed processing, and to caught-up |
| Source load | queries and CPU caused on MySQL during the snapshot |

## Recording a result

Copy [results/TEMPLATE.md](results/TEMPLATE.md) to `results/<yyyy-mm-dd>-<scenario-or-topic>/README.md`, fill it
in, and add the raw outputs next to it. Results are never edited after they are committed; a re-run is a new
folder.
