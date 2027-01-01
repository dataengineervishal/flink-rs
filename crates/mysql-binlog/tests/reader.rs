// Copyright 2027 The flink-rs Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Reads `testdata/orders-and-audit-log.binlog`, written by MySQL 8.0.46 (ROW format, full row
//! images, GTIDs, CRC32 checksums) for this SQL:
//!
//! ```sql
//! INSERT INTO orders VALUES (1,'asha',120.50,'2027-01-01 10:00:00.123'),(2,'ravi',99.00,'2027-01-01 10:01:00.000');
//! UPDATE orders SET amount=150.00 WHERE id=1;
//! DELETE FROM orders WHERE id=2;
//! BEGIN;
//! INSERT INTO orders VALUES (3,'meena',42.00,'2027-01-01 10:05:00.500');
//! INSERT INTO audit_log(msg) VALUES ('order 3 created'),('order 3 paid');
//! COMMIT;
//! ```
//!
//! Expected positions and values are those of MySQL's `SHOW BINLOG EVENTS` for the file.

use flink_rs_core::TableId;
use flink_rs_mysql_binlog::{BinlogReader, CaptureFilter, Error, Event, EventType, RowsKind};

const BINLOG: &[u8] = include_bytes!("../testdata/orders-and-audit-log.binlog");
const SOURCE_ID: &str = "984740a9-05d0-11f2-8e49-f2911e4de233";

fn events(data: &[u8]) -> Vec<(u64, Event<'_>)> {
    BinlogReader::new(data)
        .expect("binlog magic")
        .map(|raw| {
            let raw = raw.expect("framed event");
            let event = raw.parse().expect("parsed event");
            (raw.position, event)
        })
        .collect()
}

#[test]
fn frames_every_event_at_its_position() {
    let positions: Vec<u64> = events(BINLOG).iter().map(|(p, _)| *p).collect();
    assert_eq!(
        positions,
        [
            4, 126, 197, 276, 359, 424, 503, 534, 613, 697, 762, 842, 873, 952, 1027, 1092, 1149,
            1180, 1259, 1342, 1407, 1465, 1528, 1604, 1635
        ]
    );
}

#[test]
fn decodes_the_events_needed_to_follow_the_stream() {
    let events = events(BINLOG);

    assert_eq!(
        events[0].1,
        Event::FormatDescription {
            server_version: "8.0.46".to_owned(),
            checksum: true
        }
    );
    assert_eq!(events[1].1, Event::Other(EventType::PreviousGtids));

    let gtids: Vec<String> = events
        .iter()
        .filter_map(|(_, e)| match e {
            Event::Gtid(g) => Some(g.to_string()),
            _ => None,
        })
        .collect();
    assert_eq!(
        gtids,
        (9..=12)
            .map(|n| format!("{SOURCE_ID}:{n}"))
            .collect::<Vec<_>>()
    );

    let Event::Query(begin) = &events[3].1 else {
        panic!("expected QUERY, got {:?}", events[3].1);
    };
    assert_eq!(begin.sql, "BEGIN");

    let Event::TableMap(orders) = &events[4].1 else {
        panic!("expected TABLE_MAP, got {:?}", events[4].1);
    };
    assert_eq!(orders.table_id, 85);
    assert_eq!(orders.table, TableId::new("shop", "orders"));
    // INT, VARCHAR, NEWDECIMAL, DATETIME2
    let types: Vec<u8> = orders.columns.iter().map(|c| c.type_code).collect();
    assert_eq!(types, [3, 15, 246, 18]);
    // id is the primary key; utf8mb4_0900_ai_ci (255) from the DEFAULT_CHARSET metadata
    assert!(!orders.columns[0].nullable);
    assert!(orders.columns[1].nullable);
    assert_eq!(orders.columns[1].collation, Some(255));

    let xids: Vec<u64> = events
        .iter()
        .filter_map(|(_, e)| match e {
            Event::Xid(x) => Some(*x),
            _ => None,
        })
        .collect();
    assert_eq!(xids, [11, 12, 13, 15]);

    let Event::Rotate(rotate) = &events[24].1 else {
        panic!("expected ROTATE, got {:?}", events[24].1);
    };
    assert_eq!(rotate.next_file, "mysql-bin.000005");
    assert_eq!(rotate.position, 4);
}

#[test]
fn skips_row_events_of_uncaptured_tables_by_table_id() {
    let mut filter = CaptureFilter::new([TableId::new("shop", "orders")]);
    let mut captured = Vec::new();
    let mut skipped = Vec::new();
    for (position, event) in events(BINLOG) {
        match event {
            Event::TableMap(table_map) => {
                filter.on_table_map(&table_map);
            }
            Event::Rows(rows) => match filter.is_captured(rows.table_id) {
                Some(true) => captured.push((position, rows.kind, rows.table_id)),
                Some(false) => skipped.push((position, rows.kind, rows.table_id)),
                None => panic!("row event at {position} before its TABLE_MAP"),
            },
            _ => {}
        }
    }

    assert_eq!(
        captured,
        [
            (424, RowsKind::Write, 85),
            (762, RowsKind::Update, 85),
            (1092, RowsKind::Delete, 85),
            (1407, RowsKind::Write, 85),
        ]
    );
    assert_eq!(skipped, [(1528, RowsKind::Write, 87)]);
}

#[test]
fn rejects_a_corrupted_event_by_its_checksum() {
    let mut corrupted = BINLOG.to_vec();
    corrupted[1407 + 30] ^= 0xff; // a byte inside the last orders WRITE_ROWS event

    let results: Vec<_> = BinlogReader::new(&corrupted)
        .expect("binlog magic")
        .collect();
    let last = results.last().expect("some events");
    let Err(Error::Checksum { position, .. }) = last else {
        panic!("expected a checksum error, got {last:?}");
    };
    assert_eq!(*position, 1407);
    // every event before it is read, nothing after it
    assert_eq!(results.len(), 21);
    assert!(results[..20].iter().all(Result::is_ok));
}

#[test]
fn reports_a_truncated_file() {
    let truncated = &BINLOG[..1500];
    let last = BinlogReader::new(truncated)
        .expect("binlog magic")
        .last()
        .expect("some events");
    assert_eq!(
        last,
        Err(Error::Truncated {
            position: 1465,
            needed: 63,
            available: 35
        })
    );
}

#[test]
fn rejects_data_without_the_binlog_magic() {
    assert_eq!(
        BinlogReader::new(b"not a binlog").err(),
        Some(Error::NotABinlog)
    );
}
