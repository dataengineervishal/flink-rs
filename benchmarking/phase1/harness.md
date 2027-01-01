# Phase 1 benchmark harness

What has to exist to run [scenarios.md](scenarios.md) reproducibly. Parts are shared with the test suite
([../../roadmap/phase1/11-testing-strategy.md](../../roadmap/phase1/11-testing-strategy.md)).

## Environment

- **Source:** MySQL 8.0 (and 8.4) in a container or a dedicated VM, `binlog_format=ROW`,
  `binlog_row_image=FULL`, GTIDs on, data on local SSD. Its CPU is reported but not part of the limits.
- **Storage and catalog:** MinIO and an Iceberg REST catalog for local runs; S3 and a managed catalog for cloud
  runs (the storage request counts matter there).
- **Systems under test**, each in a container with the same CPU and memory limits:
  - Flink and Flink CDC built from a recent `master` (commits recorded) with Flink CDC's MySQL pipeline
    connector and Iceberg sink, JobManager + one
    TaskManager, configuration committed in `benchmarking/phase1/flink/`.
  - flink-rs (release build, pinned commit), configuration in `benchmarking/phase1/flink-rs/`.
- **Host:** the same machine type for every run; CPU frequency scaling and turbo settings recorded.

## Components

| Component | Does |
|---|---|
| Workload generator | seeded; creates tables and drives inserts, updates, deletes, transactions and bursts at a target rate; writes marker rows with their commit time for freshness |
| Binlog corpus | binlog files produced by the generator and saved, so component benchmarks (B-DEC, B-SKIP) read identical input from memory |
| Metrics collector | cgroup CPU and memory of each system, Prometheus metrics of both (lag, busy, backpressure, checkpoints), object-store request counts |
| Freshness probe | reads marker rows from Iceberg and computes commit-to-visibility latency |
| Parity check | the comparator from the test suite, run after every end-to-end run |
| Report generator | turns raw outputs into the result folder's tables (median, min–max) |

## Component benchmark harnesses

- **Rust side:** `criterion` benches in each crate (`benches/`), reading the binlog corpus from memory.
- **Java side (B-DEC, B-SKIP, B-NET):** a JMH or plain JVM harness that configures mysql-binlog-connector-java
  and Debezium's row deserializers exactly as Flink CDC's `MySqlStreamingChangeEventSource` does, in its own JVM
  per variant, reading the same corpus. The reference measurement in
  [../results/2027-01-01-flink-cdc-binlog-client-decode/](../results/2027-01-01-flink-cdc-binlog-client-decode/README.md)
  used this approach.

## Tasks

- [ ] Workload generator and binlog corpus (shared with `flink-rs-testkit`).
- [ ] Flink reference deployment as configuration files, reviewed by someone with Flink production experience.
- [ ] Metrics collector and freshness probe.
- [ ] Java component harness committed under `benchmarking/phase1/java/`.
- [ ] Report generator and the first run of each scenario.
