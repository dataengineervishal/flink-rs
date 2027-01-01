# 01 · Binlog framing

**Status:** done (first commit); follow-ups below
**Depends on:** –
**Crate:** `flink-rs-mysql-binlog`

## Goal

Split a row-based binlog into events, verify checksums, decode the events needed to follow the stream, and skip
the row events of uncaptured tables from their table id without decoding rows.

## Done

- Event framing from `event_size`, CRC32 verification when the FORMAT_DESCRIPTION event announces it.
- FORMAT_DESCRIPTION, TABLE_MAP, GTID, QUERY, XID, ROTATE decoded; row events (v1 and v2) keep their payload.
- `CaptureFilter`: capture decision per table id, taken at each TABLE_MAP (table ids are reassigned by MySQL).
- Tests on a real MySQL 8.0 binlog: positions against `SHOW BINLOG EVENTS`, corrupted and truncated input.

## Follow-up tasks

- [ ] **P1-I01-T01** `TRANSACTION_PAYLOAD_EVENT` (type 40): transactions compressed with
  `binlog_transaction_compression=ON` (zstd); decompress into the same framing. Use `zstd` (BSD) and reuse
  buffers across transactions.
- [ ] **P1-I01-T02** `PARTIAL_UPDATE_ROWS_EVENT` (type 39, `binlog_row_value_options=PARTIAL_JSON`): detect and
  fail with a clear error in Phase 1 (or decode, if [02](02-row-decoding.md) adds JSON diffs).
- [ ] **P1-I01-T03** `ROWS_QUERY`, `HEARTBEAT` (v1 and v2), `INCIDENT`, `STOP`, `ANONYMOUS_GTID`,
  `PREVIOUS_GTIDS` decoded where the source needs them; `INCIDENT` fails the pipeline (the binlog has a gap).
- [ ] **P1-I01-T04** `CaptureFilter` with include and exclude patterns (regular expressions on `database.table`)
  evaluated once per TABLE_MAP, never per row event.
- [ ] **P1-I01-T05** Borrowed framing over `bytes::Bytes` from the network buffer (no copy of event bodies).
- [ ] **P1-I01-T06** Fuzz the framer and event parsers (`cargo fuzz`): no panics, no unbounded allocation on
  malformed input.
- [ ] **P1-I01-T07** Micro-benchmark (criterion): framing + checksum throughput in MiB/s per core, with and without
  skipping, on the fixtures from [11](11-testing-strategy.md).

## Acceptance

- All event types MySQL 5.7, 8.0 and 8.4 write in ROW format are framed; unknown types are skipped by their size
  and counted.
- Fuzzing runs one hour per parser in CI's nightly job without findings.
- Framing and checksum throughput is recorded in `benchmarking/results/`.
