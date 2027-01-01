# 10 · Pipeline definition, CLI and operations

**Status:** not started
**Depends on:** 05
**Crate:** `flink-rs` (binary)

## Goal

Everything needed to run Phase 1 pipelines in production: a pipeline definition, one binary, a container image,
metrics, health, stop and restart procedures, and a migration path from Flink CDC.

## Design

### Pipeline definition

- YAML, close to Flink CDC's pipeline YAML (`source`, `sink`, `route`, `pipeline` blocks and option names) so
  existing definitions translate with little change; a translation table documents every Flink CDC option as
  supported, renamed or not applicable.
- Validated at start with errors that point to the line and option.
- **Secrets never in the file:** `${env:NAME}` and `${file:/path}` references only.

### CLI

| Command | Does |
|---|---|
| `flink-rs run pipeline.yaml` | runs the pipeline (restores the latest checkpoint if any) |
| `flink-rs validate pipeline.yaml` | checks the definition without connecting |
| `flink-rs preflight pipeline.yaml` | connects and runs the source and sink checks ([03](03-replication-client.md)) |
| `flink-rs checkpoints list/describe` | lists checkpoints, shows offsets and pending commits |
| `flink-rs run --from-checkpoint <path>` | restores a given checkpoint or savepoint |

`SIGTERM` stops with a final checkpoint within `shutdown-timeout`; `SIGINT` twice cancels.

### Observability

- Prometheus/OpenMetrics endpoint: the runtime metrics ([05](05-runtime-core.md)), checkpoint metrics
  ([06](06-checkpointing-state.md)), commit metrics ([09](09-iceberg-commit.md)), and source metrics:
  `source_lag_seconds` (now minus the commit time of the last processed transaction, the equivalent of Flink CDC's
  `currentFetchEventTimeLag`/`currentEmitEventTimeLag`), binlog position, snapshot progress per table.
- `/health/live` and `/health/ready` (ready once restored and connected).
- Structured JSON logs; one log line per checkpoint and commit with its numbers.

### Packaging

- Static release binary (Linux x86-64 and arm64), release profile with LTO, `codegen-units = 1`, and a tuned
  allocator (mimalloc or jemalloc, measured).
- Distroless container image; example Kubernetes manifests (one Deployment per pipeline, checkpoints on object
  storage, resources from the benchmark results).

### Migration from Flink CDC

- Read the binlog offset of a stopped Flink CDC job from its savepoint (a documented tool), start flink-rs from
  that GTID set, writing to the same Iceberg tables. Validate with the parity checker before switching.

## Tasks

- [ ] **P1-I10-T01** Pipeline YAML model, validation, variable substitution, Flink CDC option translation table.
- [ ] **P1-I10-T02** CLI commands above.
- [ ] **P1-I10-T03** Metrics endpoint, health endpoints, logs.
- [ ] **P1-I10-T04** Signal handling and stop-with-checkpoint.
- [ ] **P1-I10-T05** Release profile, allocator choice by benchmark, container image, manifests.
- [ ] **P1-I10-T06** Savepoint offset extraction for Flink CDC and a migration guide.
- [ ] **P1-I10-T07** Operations guide: sizing, monitoring, alerting rules, recovery procedures, upgrades.

## Acceptance

- A new user goes from an empty machine to a running MySQL → Iceberg pipeline with the getting-started guide alone.
- Dashboards show the same signals operators watch for Flink CDC pipelines (lag, throughput, busy/backpressure,
  checkpoint duration, commits).
