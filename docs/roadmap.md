# Roadmap

Each phase ends with one pipeline that works end to end and is verified against the system it replaces.

## Phase 1: MySQL → Apache Iceberg

One process per source server; the binlog is a single ordered stream, so no distributed runtime is needed yet.

| Step | Scope |
|---|---|
| 1.1 | Binlog framing: event headers, checksums, TABLE_MAP, GTID, rotate; skip row events of uncaptured tables from their table id |
| 1.2 | Row decoding for all MySQL column types into Arrow record batches, with a parity test suite against a reference decoder (`mysqlbinlog`). Done: numeric, decimal, temporal, string and binary types. Next: `JSON`, `ENUM`, `SET`, `BIT`, spatial types |
| 1.3 | Binlog streaming over the replication protocol (`COM_BINLOG_DUMP_GTID`), reconnect and resume from GTID or file/position |
| 1.4 | Schema tracking from DDL (`QUERY` events) and initial schema from the source |
| 1.5 | Initial snapshot without table locks (chunked, low/high watermark), merged with the binlog |
| 1.6 | Iceberg writer: Parquet files, upserts with position or equality deletes, exactly-once commits keyed by checkpoint |
| 1.7 | Checkpoints: offsets and pending files stored together; recovery tests with injected failures |

## Phase 2: StarRocks sink

Stream Load with primary-key upserts, batching and retries, exactly-once through transaction labels.

## Phase 3: Breadth

Apache Kafka source and sink, stateless transforms (projection, filter, routing), many tables per job, metrics.

## Phase 4: Distributed runtime

Barrier checkpoints across operators, keyed state, shuffles, rescaling from a checkpoint.

## Phase 5: SQL

SQL planning on Apache DataFusion for transforms and joins.
