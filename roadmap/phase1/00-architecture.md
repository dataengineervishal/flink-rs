# 00 · Architecture and engine contracts

**Status:** in progress (crate layout and framing exist; contracts below are to be agreed and written as code)
**Depends on:** –

## Goal

Fix the contracts every other iteration builds against, so work can proceed in parallel: the data model, the
operator and channel interfaces, offsets, barriers, threading and memory rules, and the crate layout. Written down
here first, then as Rust traits and types with rustdoc in `flink-rs-core`.

## Design

### Crates

| Crate | Owns | Iteration |
|---|---|---|
| `flink-rs-core` | change model, offsets, schema types, errors shared by all crates | 00 |
| `flink-rs-mysql-binlog` | binlog framing, events, row decoding (no I/O) | 01, 02 |
| `flink-rs-mysql-client` | replication protocol, binlog stream, snapshot queries | 03, 07 |
| `flink-rs-mysql-schema` | DDL parsing, schema history | 04 |
| `flink-rs-mysql-source` | the MySQL source: snapshot + binlog, chunk planning, offsets | 07 |
| `flink-rs-runtime` | tasks, channels, backpressure, checkpoint coordinator, state backends | 05, 06 |
| `flink-rs-iceberg-sink` | Parquet writers, Iceberg commits, exactly-once | 08, 09 |
| `flink-rs` (binary) | pipeline YAML, CLI, metrics and health endpoints | 10 |
| `flink-rs-testkit` | containers, data generators, parity checks (dev only) | 11 |

Protocol and format crates do no I/O and hold no async runtime, so they are testable and reusable alone.

### Data model: `ChangeBatch`

The unit moving through the engine is a batch, never a row.

```rust
pub struct ChangeBatch {
    pub table: TableRef,              // interned table id + schema version
    pub ops: UInt8Array,              // per row: Insert, UpdateBefore, UpdateAfter, Delete, Snapshot (read)
    pub rows: RecordBatch,            // Arrow, in the table's current schema
    pub position: SourcePosition,     // position after the last row (for checkpoints)
    pub source_time_ms: i64,          // commit time of the last transaction, for freshness metrics
}
```

- One `RecordBatch` per table per batch. An update contributes an `UpdateBefore` and an `UpdateAfter` row, so
  sinks that need both get both, and sinks that need only the after image drop the before rows with a filter
  kernel, not a copy.
- Batches are sized by rows and bytes (defaults 8,192 rows or 4 MiB). A transaction may span batches, and a batch
  may hold several transactions of the same table.
- `TableRef` points to a schema in the schema registry ([04](04-schema-tracking.md)); a schema change is its own
  control message, ordered with the data.

### Messages on a channel

```rust
pub enum Message {
    Data(ChangeBatch),
    Schema(SchemaChange),     // table created, altered, dropped, truncated, renamed
    Barrier(CheckpointBarrier),
    EndOfInput,               // bounded sources (a snapshot chunk reader) finish with this
}
```

### Operators

```rust
#[async_trait]
pub trait Operator: Send {
    async fn process(&mut self, msg: Message, out: &mut Output) -> Result<()>;
    /// Called when a barrier passes: persist what must survive a restart.
    async fn snapshot_state(&mut self, checkpoint: CheckpointId) -> Result<OperatorState>;
    /// Called once every operator has persisted the checkpoint (two-phase commit, second phase).
    async fn notify_checkpoint_complete(&mut self, checkpoint: CheckpointId) -> Result<()>;
    async fn restore(&mut self, state: Option<OperatorState>) -> Result<()>;
}
```

Sources implement `Source` (produce messages, restore from offsets); sinks implement `Sink` (an `Operator` whose
`notify_checkpoint_complete` commits). The same contracts hold when Phase 4 distributes operators across
processes; only channels and the coordinator change.

### Offsets

```rust
pub enum SourcePosition {
    Binlog { gtid_set: Option<GtidSet>, file: String, position: u64 },   // at a transaction boundary
    Snapshot { table: TableId, chunk: ChunkId, completed_chunks: ChunkSet },
}
```

Checkpoints are taken at transaction boundaries (after an XID event), so a restart never resumes inside a
transaction. A transaction larger than a batch delays the barrier; that is accepted and measured.

### Threading model

- **I/O on async tasks** (tokio): the replication socket, snapshot queries, object storage, catalog calls.
- **CPU work on a fixed pool** of worker threads sized to the cores given to the process: binlog decoding, Arrow
  building, Parquet encoding and compression. Never block an async task with CPU work, never run I/O on the pool.
- The binlog stream is read by one task and split into events without decoding; decoding runs in parallel on the
  pool with sequence numbers, and results are reordered before routing, so per-table order is kept
  ([02](02-row-decoding.md), P1-I02-T13).

### Memory model

- **Bounded channels everywhere.** Backpressure travels from the sink to the socket: a slow writer stops the
  reader, the reader stops reading the socket, MySQL keeps the binlog. No unbounded queue anywhere.
- **One memory budget per process** (`--memory`), split between in-flight batches, writer buffers and Parquet
  encoders. Exceeding a share flushes (writers) or waits (readers); it never grows without limit.
- **Zero-copy where the format allows:** event bodies are borrowed slices of the read buffer (`bytes::Bytes`),
  Arrow arrays are shared (`Arc`), projection and filtering use Arrow kernels and slices.

### Errors

- Each crate has one error type (`thiserror`) with the context needed to act: table, position, column.
- **Retryable** (connection reset, catalog conflict, throttling) vs **fatal** (data the pipeline cannot represent,
  configuration errors, lost binlog). Retryable errors retry with backoff inside the component; fatal errors fail
  the pipeline, which restarts from the last checkpoint under the restart policy.
- Never drop data silently. Anything skipped by policy is counted in a metric and logged once per table.

## Tasks

- [ ] **P1-I00-T01** Write `ChangeBatch`, `Message`, `SourcePosition`, `CheckpointId`, `SchemaChange` in
  `flink-rs-core`, with rustdoc and unit tests.
- [ ] **P1-I00-T02** Write the `Operator`, `Source` and `Sink` traits and an `Output` handle; a toy pipeline in a
  test (generator source → pass-through → collecting sink).
- [ ] **P1-I00-T03** Decide and document the batch size defaults with a micro-benchmark (rows per batch vs
  throughput and memory).
- [x] **P1-I00-T04** Cargo workspace with `flink-rs-core` and `flink-rs-mysql-binlog`, `publish = false`,
  lints and release rules. (`0ce36c2`)
- [ ] **P1-I00-T05** Skeletons of the remaining crates listed above, each with its README.
- [ ] **P1-I00-T06** Architecture decision records in `roadmap/phase1/adr/` for each choice above (one file per
  decision, immutable once accepted; a later ADR supersedes).

## Acceptance

- The contracts compile, are documented, and the toy pipeline test passes.
- Every later iteration can name the types and traits it implements without changing these.

## Open questions

- Should `UpdateBefore` rows be omitted at the source when the sink is configured append-only or after-image-only,
  to save decoding? (Measure in [12](12-parity-benchmarks-release.md).)
- Interned table ids vs `Arc<TableId>` in `TableRef`: measure with many-table workloads.
