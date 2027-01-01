# 07 · Initial snapshot (full load)

**Status:** not started
**Depends on:** 03, 04, 06
**Crate:** `flink-rs-mysql-source`

## Goal

Load every captured table completely, in parallel, without table locks, while the binlog keeps flowing, and hand
over to streaming with no gap and no duplicate: the "incremental snapshot" algorithm (DBLog, as Flink CDC
implements it). Resumable mid-table from a checkpoint.

## Design

### Chunks

- A table is split into **chunks** on its primary key (or a configured unique, indexed chunk key; composite keys
  split on their first column).
- **Even split** when the key is numeric and dense (`(max - min + 1) / rows` close to 1): ranges computed without
  queries. **Uneven split** otherwise: `SELECT MAX(k) FROM (SELECT k FROM t WHERE k >= ? ORDER BY k LIMIT n)`
  repeatedly, or from index statistics sampling for very large tables.
- Chunk size in rows (default 8,192 × 16) and bounded in bytes; tables without a usable key are read as one chunk
  only with explicit opt-in.

### Reading a chunk consistently (low/high watermark)

For chunk *c* of table *t*:

1. Record the **low watermark** *L*: the current binlog position (`@@gtid_executed`, file/position).
2. `SELECT` the rows of the chunk range, streamed (no client-side buffering of the whole result), into Arrow.
3. Record the **high watermark** *H*.
4. Read the binlog from *L* to *H* for table *t* and the chunk's key range, and apply those changes to the chunk
   rows in memory (insert/update replace by key, delete removes). The result is the chunk exactly as of *H*.
5. Emit the chunk as `Snapshot` rows, and record (*c*, *H*) as completed.

Chunk readers run in parallel (`snapshot.parallelism`, default 4), each on its own connection, rate-limited
(`snapshot.max-rows-per-second`) to protect the source. Reads go to a replica when configured.

### Handover to streaming

- Binlog reading starts from the **minimum low watermark** of all chunks. A binlog change of key *k* is emitted
  only if its position is after the high watermark of the chunk that contains *k* (earlier changes are already in
  the snapshot). After the maximum high watermark, every change is emitted: pure streaming.
- **Skip backfill** option (`snapshot.backfill: false`): skip step 4, emit raw chunk rows, replay the binlog from
  *L*; faster, at-least-once (a replayed change may precede its snapshot row at the sink). Default off.

### Writing the snapshot efficiently

- When the target table is new or empty at snapshot start, snapshot rows are **appended** (data files only, no
  equality deletes), since every key appears once. Only binlog changes to already-emitted keys produce deletes.
  This avoids the delete files Flink CDC writes for the initial load ([08](08-iceberg-writer.md)).
- Large tables are written with their partition spec directly; writers roll files at the target size.

### Checkpoints and tables added later

- State: per table, the chunk plan (compressed ranges), completed chunks with their high watermarks, the chunk
  being read is restarted after recovery.
- **Tables added to the pipeline** (by pattern or configuration change) are snapshotted while the binlog of the
  existing tables keeps streaming; their chunks join the plan with their own watermarks.
- **Schema change during a chunk** ([04](04-schema-tracking.md)): the chunk is discarded and re-read with the new
  schema.

## Tasks

- [ ] **P1-I07-T01** Chunk planner (even, uneven, sampled) with tests on dense, sparse, skewed, string and
  composite keys.
- [ ] **P1-I07-T02** Streamed chunk reader into Arrow batches over the client from [03](03-replication-client.md).
- [ ] **P1-I07-T03** Watermark capture and chunk backfill (binlog window applied in memory), bounded memory.
- [ ] **P1-I07-T04** Handover filter (per-key high watermark lookup in O(log chunks)).
- [ ] **P1-I07-T05** Parallel readers with rate limiting and replica routing.
- [ ] **P1-I07-T06** Snapshot state, restart mid-snapshot, tables added later, schema change during a chunk.
- [ ] **P1-I07-T07** Append-only snapshot write path with [08](08-iceberg-writer.md).
- [ ] **P1-I07-T08** Tests: concurrent inserts, updates and deletes inside the chunk being read and at chunk
  boundaries; kill during snapshot and during handover; parity with the source at the end.
- [ ] **P1-I07-T09** Benchmarks B-SNAP (rows/s, source load, files produced) against Flink CDC.

## Acceptance

- Under a concurrent write workload, the Iceberg table equals the source table at every checkpoint after the
  handover, for every kill point.
- Snapshot throughput and source load recorded in B-SNAP.
