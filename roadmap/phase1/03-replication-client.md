# 03 · MySQL replication client

**Status:** not started
**Depends on:** 01
**Crate:** `flink-rs-mysql-client`

## Goal

Connect to MySQL as a replica and stream its binlog from a GTID set or a file and position, with reconnects that
never lose or repeat a transaction, plus the SQL queries the source needs (preflight checks, schema, snapshot).

## Design

- **Protocol:** MySQL client/server protocol over TCP with TLS: handshake, authentication, `COM_QUERY`,
  `COM_REGISTER_SLAVE`, `COM_BINLOG_DUMP` and `COM_BINLOG_DUMP_GTID`. Evaluate building on `mysql_common`
  (MIT/Apache, packet and auth implementations) versus a minimal in-house implementation; the binlog stream must
  stay zero-copy either way.
- **Authentication:** `caching_sha2_password` (default since 8.0; full and fast paths, RSA public key exchange
  without TLS), `mysql_native_password` (disabled by default in 8.4), `sha256_password`. TLS with rustls
  (Apache/MIT/ISC), verification modes like MySQL's `ssl-mode`.
- **Stream:** one socket per source, read into large reusable buffers (`bytes::BytesMut`), packets reassembled
  across the 16 MiB packet limit, events handed to framing ([01](01-binlog-framing.md)) as borrowed slices.
  Heartbeats requested (`master_heartbeat_period`) so idle streams still advance positions and detect dead peers.
- **Positions:** track the GTID set of completed transactions and file/position at transaction boundaries.
  Resume from a GTID set (preferred) or file/position; from a timestamp by binary search over `SHOW BINARY LOGS`
  and the first event of each file.
- **Server identity:** a configured unique `server_id` (or range per process); `server_uuid` checked on reconnect
  to detect a failover to another server, which is allowed only with GTIDs.
- **Versions:** MySQL 5.7, 8.0, 8.4 (e.g. `SHOW BINARY LOG STATUS` replaces `SHOW MASTER STATUS` in 8.4) and
  managed variants (Amazon RDS and Aurora MySQL, Google Cloud SQL, Azure Database for MySQL) where their
  restrictions differ (no `SUPER`, `rds_heartbeat2` events, binlog retention settings).

### Preflight checks at start-up

Each failure names the setting and the fix.

| Check | Required |
|---|---|
| `log_bin`, `binlog_format` | `ON`, `ROW` |
| `binlog_row_image` | `FULL` |
| `binlog_row_metadata` | `MINIMAL` or `FULL` (8.0.1+) |
| `gtid_mode`, `enforce_gtid_consistency` | `ON` recommended; required for failover |
| Privileges | `REPLICATION SLAVE`, `REPLICATION CLIENT`, `SELECT` on captured tables, `RELOAD` only if a locking snapshot is configured |
| Binlog retention | longer than the longest expected outage; warn below 24 h |
| Resume point | still present (`gtid_purged` does not cover it, the file exists); otherwise fail with "re-snapshot required" |

## Tasks

- [ ] **P1-I03-T01** Protocol core: connection, handshake, capability flags, `COM_QUERY` with text result sets
  decoded into Arrow (used by preflight, schema and snapshot).
- [ ] **P1-I03-T02** Authentication plugins and TLS, tested against MySQL 5.7, 8.0 and 8.4 containers.
- [ ] **P1-I03-T03** Binlog dump by GTID set and by file/position; GTID set type with union, subtraction and
  parsing of MySQL's text form.
- [ ] **P1-I03-T04** Zero-copy stream reader with packet reassembly, heartbeats and read timeouts.
- [ ] **P1-I03-T05** Reconnect with backoff, resuming from the last completed transaction; duplicate detection
  by GTID after reconnect.
- [ ] **P1-I03-T06** Start from a timestamp; start from "latest" (`SHOW BINARY LOG STATUS` / `SHOW MASTER
  STATUS`).
- [ ] **P1-I03-T07** Preflight checks (table above) with actionable messages.
- [ ] **P1-I03-T08** Failover: primary replaced by a replica with the same GTID history continues; a server
  without the needed GTIDs fails with "re-snapshot required".
- [ ] **P1-I03-T09** Benchmark B-NET: raw stream throughput (MiB/s) and CPU per MiB vs
  `mysql-binlog-connector-java`, same server, same binlog.

## Acceptance

- Streams a busy server's binlog for 24 hours in the soak test with kills of the connection every few minutes, with
  the set of transactions received equal to the server's (by GTID).
- Preflight rejects every misconfiguration in the table with its message.
