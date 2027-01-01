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

//! Parity with MySQL's own row decoder. `testdata/all-types.binlog` holds the rows of
//! `testdata/all-types.sql`; `testdata/all-types.mysqlbinlog.txt` is `mysqlbinlog -vv` run on it.
//! Every decoded value is compared with MySQL's, allowing for the documented mapping: zero dates
//! and the zero timestamp are NULL, `BINARY(n)` keeps its padding, the zero `YEAR` is 0, and
//! `mysqlbinlog` prints integers without knowing their signedness.

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Decimal256Type, DurationMicrosecondType, Float32Type, Float64Type,
    Int8Type, Int16Type, Int32Type, Int64Type, TimestampMicrosecondType, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use arrow_array::{Array, RecordBatch};
use arrow_schema::DataType;
use flink_rs_mysql_binlog::table_map::column_type;
use flink_rs_mysql_binlog::{BinlogReader, Column, Event, RowDecoder, RowsKind, TableMap};

const BINLOG: &[u8] = include_bytes!("../testdata/all-types.binlog");
const REFERENCE: &[u8] = include_bytes!("../testdata/all-types.mysqlbinlog.txt");

/// One row image: the statement it belongs to and its values.
#[derive(Debug)]
struct Image<T> {
    statement: &'static str,
    values: Vec<T>,
}

/// The row images `mysqlbinlog` printed, with each value's raw text.
fn reference_images() -> Vec<Image<Vec<u8>>> {
    let mut images = Vec::new();
    let mut statement = "";
    for line in REFERENCE.split(|&b| b == b'\n') {
        let Some(rest) = line.strip_prefix(b"### ") else {
            continue;
        };
        if rest.starts_with(b"INSERT INTO") {
            statement = "INSERT";
        } else if rest.starts_with(b"UPDATE") {
            statement = "UPDATE";
        } else if rest.starts_with(b"DELETE FROM") {
            statement = "DELETE";
        } else if rest == b"SET" || rest == b"WHERE" {
            images.push(Image {
                statement,
                values: Vec::new(),
            });
        } else if let Some(value) = rest.trim_ascii_start().strip_prefix(b"@") {
            // "@N=VALUE /* TYPE meta=... */"
            let eq = value.iter().position(|&b| b == b'=').expect("@N=");
            let value = &value[eq + 1..];
            let comment = value
                .windows(4)
                .rposition(|w| w == b" /* ")
                .expect("type comment");
            images
                .last_mut()
                .expect("a SET or WHERE line first")
                .values
                .push(value[..comment].trim_ascii_end().to_vec());
        }
    }
    images
}

/// The row images decoded here, with the TABLE_MAP that describes their columns.
fn decoded_images() -> (TableMap, Vec<Image<Option<String>>>) {
    let mut table_map = None;
    let mut images = Vec::new();
    for raw in BinlogReader::new(BINLOG).expect("binlog magic") {
        let raw = raw.expect("framed event");
        match raw.parse().expect("parsed event") {
            Event::TableMap(map) => table_map = Some(map),
            Event::Rows(rows) => {
                let map = table_map.as_ref().expect("TABLE_MAP before rows");
                let changes = RowDecoder::new(map)
                    .expect("supported columns")
                    .decode(&rows)
                    .expect("decoded rows");
                let (statement, before, after) = match changes.kind {
                    RowsKind::Write => ("INSERT", None, changes.after),
                    RowsKind::Update => ("UPDATE", changes.before, changes.after),
                    RowsKind::Delete => ("DELETE", changes.before, None),
                };
                let rows = before.as_ref().or(after.as_ref()).expect("rows").num_rows();
                for row in 0..rows {
                    // mysqlbinlog prints the before image (WHERE) first, then the after image (SET)
                    for batch in [&before, &after].into_iter().flatten() {
                        images.push(Image {
                            statement,
                            values: render_row(batch, row, &map.columns),
                        });
                    }
                }
            }
            _ => {}
        }
    }
    (table_map.expect("a TABLE_MAP"), images)
}

#[test]
fn every_value_matches_mysqlbinlog() {
    let reference = reference_images();
    let (table_map, decoded) = decoded_images();
    // 4 inserts, 1 update (before and after), 1 delete
    assert_eq!(decoded.len(), 7);
    assert_eq!(reference.len(), decoded.len());

    let mut compared = 0;
    for (i, (expected, actual)) in reference.iter().zip(&decoded).enumerate() {
        assert_eq!(expected.statement, actual.statement, "image {i}");
        assert_eq!(expected.values.len(), table_map.columns.len(), "image {i}");
        for (c, column) in table_map.columns.iter().enumerate() {
            let want = expected_value(&expected.values[c], column);
            assert_eq!(
                actual.values[c],
                want,
                "image {i} ({}), column {} (type {}, meta {})",
                actual.statement,
                c + 1,
                column.type_code,
                column.meta
            );
            compared += 1;
        }
    }
    assert_eq!(compared, 7 * 37);
}

#[test]
fn schema_follows_the_table_map_metadata() {
    let (table_map, _) = decoded_images();
    let schema = RowDecoder::new(&table_map).expect("decoder").schema();
    let types: Vec<String> = schema
        .fields()
        .iter()
        .map(|f| f.data_type().to_string())
        .collect();
    assert_eq!(
        types,
        [
            "Int32",
            "Int8",
            "UInt8",
            "Int16",
            "UInt16",
            "Int32",
            "UInt32",
            "Int32",
            "UInt32",
            "Int64",
            "UInt64",
            "Float32",
            "Float64",
            "Decimal128(10, 2)",
            "Decimal256(65, 30)",
            "Decimal128(18, 0)",
            "Int16",
            "Date32",
            "Duration(µs)",
            "Duration(µs)",
            "Duration(µs)",
            "Timestamp(µs)",
            "Timestamp(µs)",
            "Timestamp(µs)",
            "Timestamp(µs, \"UTC\")",
            "Timestamp(µs, \"UTC\")",
            "Utf8",
            "Utf8",
            "Utf8",
            "Utf8",
            "Utf8",
            "Utf8",
            "Utf8",
            "Binary",
            "Binary",
            "Binary",
            "Binary",
        ]
    );
    assert_eq!(schema.field(0).name(), "col_1");
    assert!(!schema.field(0).is_nullable());
    assert!(schema.field(1).is_nullable());
    // the latin1 column is an exception in the DEFAULT_CHARSET metadata
    assert_eq!(table_map.columns[32].collation, Some(8));
    assert_eq!(table_map.columns[26].collation, Some(255));
}

#[test]
fn binary_keeps_its_padding() {
    let (_, decoded) = decoded_images();
    // BINARY(4): X'01020304', X'00000000' and X'00'
    let binary: Vec<_> = decoded
        .iter()
        .map(|image| image.values[33].clone())
        .collect();
    assert_eq!(binary[0].as_deref(), Some("01020304"));
    assert_eq!(binary[1].as_deref(), Some("00000000"));
    assert_eq!(binary[3].as_deref(), Some("00000000"));
}

/// What a `mysqlbinlog` value means in this crate's mapping, rendered like [`render_row`] does.
fn expected_value(raw: &[u8], column: &Column) -> Option<String> {
    if raw == b"NULL" {
        return None;
    }
    let text = || String::from_utf8(raw.to_vec()).expect("ASCII value");
    Some(match column.type_code {
        column_type::TINY
        | column_type::SHORT
        | column_type::INT24
        | column_type::LONG
        | column_type::LONGLONG => {
            // "-1 (255)": signed value, then the unsigned one when they differ
            let text = text();
            match text.split_once(" (") {
                Some((_, unsigned)) if column.unsigned => unsigned.trim_end_matches(')').to_owned(),
                Some((signed, _)) => signed.to_owned(),
                None => text,
            }
        }
        // %g prints 6 significant digits, so compare at that precision
        column_type::FLOAT => format_significant(text().parse::<f64>().expect("float"), 6),
        column_type::DOUBLE => text().parse::<f64>().expect("double").to_string(),
        column_type::YEAR if raw == b"1900" => "0".to_owned(),
        column_type::DATE if is_zero_date(raw) => return None,
        column_type::DATE | column_type::TIME2 => {
            unquote(raw).map(|b| String::from_utf8(b).expect("ASCII"))?
        }
        column_type::DATETIME2 if raw.starts_with(b"'0000-00-00") => return None,
        column_type::DATETIME2 => String::from_utf8(unquote(raw)?).expect("ASCII"),
        column_type::TIMESTAMP2 if text().trim_start_matches(['0', '.']).is_empty() => return None,
        column_type::VARCHAR
        | column_type::VAR_STRING
        | column_type::STRING
        | column_type::BLOB => {
            let mut bytes = unquote(raw)?;
            if !column.is_binary() {
                return Some(String::from_utf8(bytes).expect("UTF-8 text"));
            }
            if column.type_code == column_type::STRING {
                bytes.resize(usize::from(column.string_max_len()), 0);
            }
            hex(&bytes)
        }
        _ => text(),
    })
}

fn is_zero_date(raw: &[u8]) -> bool {
    // 'YYYY:MM:DD' with a zero year, month or day
    let Some(inner) = unquote(raw) else {
        return false;
    };
    inner
        .split(|&b| b == b':')
        .any(|part| part.iter().all(|&b| b == b'0'))
}

/// A `mysqlbinlog` string literal: quoted, with `\xHH`, `\'` and `\\` escapes.
fn unquote(raw: &[u8]) -> Option<Vec<u8>> {
    let inner = raw.strip_prefix(b"'")?.strip_suffix(b"'")?;
    let mut out = Vec::with_capacity(inner.len());
    let mut i = 0;
    while i < inner.len() {
        if inner[i] == b'\\' && i + 1 < inner.len() {
            if inner[i + 1] == b'x' && i + 3 < inner.len() {
                let hex = std::str::from_utf8(&inner[i + 2..i + 4]).ok()?;
                out.push(u8::from_str_radix(hex, 16).ok()?);
                i += 4;
            } else {
                out.push(inner[i + 1]);
                i += 2;
            }
        } else {
            out.push(inner[i]);
            i += 1;
        }
    }
    Some(out)
}

/// One row rendered the way `mysqlbinlog` prints values (dates `YYYY:MM:DD`, TIMESTAMP as epoch
/// seconds); binary values as hex.
fn render_row(batch: &RecordBatch, row: usize, columns: &[Column]) -> Vec<Option<String>> {
    batch
        .columns()
        .iter()
        .zip(columns)
        .map(|(array, column)| {
            if array.is_null(row) {
                return None;
            }
            let fsp = usize::from((column.meta & 0xff) as u8);
            Some(match array.data_type() {
                DataType::Int8 => array.as_primitive::<Int8Type>().value(row).to_string(),
                DataType::UInt8 => array.as_primitive::<UInt8Type>().value(row).to_string(),
                DataType::Int16 => array.as_primitive::<Int16Type>().value(row).to_string(),
                DataType::UInt16 => array.as_primitive::<UInt16Type>().value(row).to_string(),
                DataType::Int32 => array.as_primitive::<Int32Type>().value(row).to_string(),
                DataType::UInt32 => array.as_primitive::<UInt32Type>().value(row).to_string(),
                DataType::Int64 => array.as_primitive::<Int64Type>().value(row).to_string(),
                DataType::UInt64 => array.as_primitive::<UInt64Type>().value(row).to_string(),
                DataType::Float32 => {
                    format_significant(f64::from(array.as_primitive::<Float32Type>().value(row)), 6)
                }
                DataType::Float64 => array.as_primitive::<Float64Type>().value(row).to_string(),
                DataType::Decimal128(_, scale) => {
                    let unscaled = array
                        .as_primitive::<Decimal128Type>()
                        .value(row)
                        .to_string();
                    with_scale(&unscaled, *scale as usize)
                }
                DataType::Decimal256(_, scale) => {
                    let unscaled = array
                        .as_primitive::<Decimal256Type>()
                        .value(row)
                        .to_string();
                    with_scale(&unscaled, *scale as usize)
                }
                DataType::Date32 => {
                    let (y, m, d) =
                        civil_from_days(i64::from(array.as_primitive::<Date32Type>().value(row)));
                    format!("{y:04}:{m:02}:{d:02}")
                }
                DataType::Duration(_) => {
                    let micros = array.as_primitive::<DurationMicrosecondType>().value(row);
                    let sign = if micros < 0 { "-" } else { "" };
                    let micros = micros.unsigned_abs();
                    let seconds = micros / 1_000_000;
                    format!(
                        "{sign}{:02}:{:02}:{:02}{}",
                        seconds / 3600,
                        seconds / 60 % 60,
                        seconds % 60,
                        fraction(micros % 1_000_000, fsp)
                    )
                }
                DataType::Timestamp(_, None) => {
                    let micros = array.as_primitive::<TimestampMicrosecondType>().value(row);
                    let seconds = micros.div_euclid(1_000_000);
                    let (y, m, d) = civil_from_days(seconds.div_euclid(86_400));
                    let s = seconds.rem_euclid(86_400);
                    format!(
                        "{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}{}",
                        s / 3600,
                        s / 60 % 60,
                        s % 60,
                        fraction(micros.rem_euclid(1_000_000) as u64, fsp)
                    )
                }
                DataType::Timestamp(_, Some(_)) => {
                    let micros = array.as_primitive::<TimestampMicrosecondType>().value(row);
                    format!(
                        "{}{}",
                        micros / 1_000_000,
                        fraction((micros % 1_000_000) as u64, fsp)
                    )
                }
                DataType::Utf8 => array.as_string::<i32>().value(row).to_owned(),
                DataType::Binary => hex(array.as_binary::<i32>().value(row)),
                other => panic!("unexpected type {other}"),
            })
        })
        .collect()
}

fn fraction(micros: u64, fsp: usize) -> String {
    if fsp == 0 {
        String::new()
    } else {
        format!(".{}", &format!("{micros:06}")[..fsp])
    }
}

fn with_scale(unscaled: &str, scale: usize) -> String {
    if scale == 0 {
        return unscaled.to_owned();
    }
    let (sign, digits) = unscaled
        .strip_prefix('-')
        .map_or(("", unscaled), |d| ("-", d));
    let digits = format!("{digits:0>width$}", width = scale + 1);
    let (int, frac) = digits.split_at(digits.len() - scale);
    format!("{sign}{int}.{frac}")
}

fn format_significant(value: f64, digits: i32) -> String {
    if value == 0.0 {
        return "0".to_owned();
    }
    let magnitude = value.abs().log10().floor() as i32;
    let factor = 10f64.powi(digits - 1 - magnitude);
    ((value * factor).round() / factor).to_string()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Calendar date for days since 1970-01-01 (Howard Hinnant's civil_from_days).
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}
