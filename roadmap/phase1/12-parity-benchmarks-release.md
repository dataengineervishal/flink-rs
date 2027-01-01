# 12 · Parity, benchmarks and release criteria

**Status:** not started
**Depends on:** all

## Goal

Show, with evidence anyone can reproduce, that a Phase 1 pipeline produces the same tables as Flink CDC, costs less
to run, and is ready for production use.

## Parity with Flink CDC

- **Setup:** the same MySQL server and workload; Flink CDC built from a recent `master` (commit recorded,
  [../flink-sync.md](../flink-sync.md)) with its MySQL pipeline connector and Iceberg sink writes to namespace `flink`, flink-rs to namespace `flinkrs`, same catalog and storage.
- **Matrix:** every MySQL type ([02](02-row-decoding.md)), every DDL kind ([04](04-schema-tracking.md)), snapshot
  + streaming, `upsert` and `append` modes, failure scenarios (kill, network loss, MySQL failover).
- **Comparison:** the comparator ([11](11-testing-strategy.md)) at the same GTID point: schema, row count, per-row
  hash by key. Differences are either bugs or documented, intended differences (for example zero dates), listed in
  `roadmap/phase1/parity-differences.md`.

## Benchmarks

Defined in [../../benchmarking/phase1/scenarios.md](../../benchmarking/phase1/scenarios.md), run with the harness
in [../../benchmarking/phase1/harness.md](../../benchmarking/phase1/harness.md), results in
`benchmarking/results/`. The Phase 1 targets there must be met, or the gaps explained with a plan.

## Release criteria (Phase 1 complete)

- [ ] Definition of done in [README.md](README.md) met.
- [ ] Parity matrix green for 7 consecutive nightly runs.
- [ ] Exactly-once harness: 1,000 runs without a failure.
- [ ] Soak test: 7 days without data errors, leaks or restarts other than injected ones.
- [ ] Benchmark report published in `benchmarking/results/` with configurations and raw numbers.
- [ ] Getting-started guide, operations guide, migration guide from Flink CDC.
- [ ] Security review of the network and authentication code; dependency audit (`cargo deny`, `cargo audit`).
- [ ] No releases are published before the project joins the ASF ([GOVERNANCE.md](../../GOVERNANCE.md)); the
  milestone is marked by a tag.

## Tasks

- [ ] **P1-I12-T01** Flink CDC reference environment built from upstream `master` (commit recorded), configuration
  as code.
- [ ] **P1-I12-T02** Parity matrix automation and the differences document.
- [ ] **P1-I12-T03** Benchmark runs and the Phase 1 report.
- [ ] **P1-I12-T04** Guides listed above.
- [ ] **P1-I12-T05** Proposal material for the Flink community (design document, demo, benchmark summary) as
  described in [GOVERNANCE.md](../../GOVERNANCE.md).
