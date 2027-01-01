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

//! Decodes the rows of row events into Apache Arrow record batches.
//!
//! Type mapping, and where it departs from what MySQL stores:
//!
//! | MySQL | Arrow |
//! |---|---|
//! | `TINYINT` .. `BIGINT` | `Int8` .. `Int64`, or `UInt8` .. `UInt64` when unsigned (`MEDIUMINT`: 32 bits) |
//! | `FLOAT`, `DOUBLE` | `Float32`, `Float64` |
//! | `DECIMAL(p, s)` | `Decimal128(p, s)`, or `Decimal256(p, s)` when `p > 38` |
//! | `YEAR` | `Int16`; the zero year is 0 |
//! | `DATE` | `Date32`; zero and invalid dates are NULL |
//! | `TIME` | `Duration(µs)`, since MySQL times range from -838 to 838 hours |
//! | `DATETIME` | `Timestamp(µs)` without time zone; zero dates are NULL |
//! | `TIMESTAMP` | `Timestamp(µs, "UTC")`; the zero timestamp is NULL |
//! | `CHAR`, `VARCHAR`, `TEXT` | `Utf8`; the text must be valid UTF-8 |
//! | `BINARY`, `VARBINARY`, `BLOB` | `Binary`; `BINARY(n)` padded with `\0` to `n` bytes, as MySQL returns it |
//!
//! `JSON`, `ENUM`, `SET`, `BIT`, spatial types and the pre-5.6.4 temporal types are not supported
//! yet. Rows must be written with `binlog_row_image=FULL`.

use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, Date32Builder, Decimal128Builder, Decimal256Builder, DurationMicrosecondBuilder,
    Float32Builder, Float64Builder, Int8Builder, Int16Builder, Int32Builder, Int64Builder,
    StringBuilder, TimestampMicrosecondBuilder, UInt8Builder, UInt16Builder, UInt32Builder,
    UInt64Builder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::i256;
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};

use crate::error::{Error, Result};
use crate::event::{RowsEvent, RowsKind, TableMap};
use crate::table_map::{Column, column_type as t};

const MICROS_PER_SECOND: i64 = 1_000_000;
const SECONDS_PER_DAY: i64 = 86_400;
/// Bytes needed for 0..=9 decimal digits in MySQL's packed decimal format.
const DIG2BYTES: [usize; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];
const DIGITS_PER_WORD: u8 = 9;

/// The rows of one row event.
#[derive(Debug, Clone, PartialEq)]
pub struct RowChanges {
    /// Inserts, updates or deletes.
    pub kind: RowsKind,
    /// Row images before the change: deleted rows, or updated rows as they were.
    pub before: Option<RecordBatch>,
    /// Row images after the change: inserted rows, or updated rows as they are now.
    pub after: Option<RecordBatch>,
}

/// Decodes the row events of one table, as described by its TABLE_MAP event.
#[derive(Debug, Clone)]
pub struct RowDecoder {
    table_map: TableMap,
    codecs: Vec<Codec>,
    schema: SchemaRef,
}

impl RowDecoder {
    /// A decoder for the row events that follow this TABLE_MAP event.
    pub fn new(table_map: &TableMap) -> Result<Self> {
        let codecs = table_map
            .columns
            .iter()
            .enumerate()
            .map(|(i, c)| Codec::for_column(table_map, i, c))
            .collect::<Result<Vec<_>>>()?;
        let fields: Vec<Field> = table_map
            .columns
            .iter()
            .zip(&codecs)
            .enumerate()
            .map(|(i, (column, codec))| {
                let name = column
                    .name
                    .clone()
                    .unwrap_or_else(|| format!("col_{}", i + 1));
                Field::new(name, codec.data_type(), column.nullable)
            })
            .collect();
        Ok(Self {
            table_map: table_map.clone(),
            codecs,
            schema: Arc::new(Schema::new(fields)),
        })
    }

    /// Schema of the record batches; columns are named `col_1`, `col_2`, .. unless the server
    /// wrote column names.
    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    /// Decodes a row event of this table.
    pub fn decode(&self, rows: &RowsEvent<'_>) -> Result<RowChanges> {
        if rows.table_id != self.table_map.table_id {
            return Err(self.error(format!(
                "row event for table id {} given to the decoder of table id {}",
                rows.table_id, self.table_map.table_id
            )));
        }
        let mut p = Cursor::new(rows.payload, self);
        p.take(2)?; // flags
        if rows.has_extra_data {
            let len = usize::from(u16::from_le_bytes(p.array()?));
            p.take(
                len.checked_sub(2)
                    .ok_or_else(|| self.error("extra data length below 2"))?,
            )?;
        }
        let count = p.packed_len()?;
        if count != self.codecs.len() {
            return Err(self.error(format!(
                "row event has {count} columns, TABLE_MAP has {}",
                self.codecs.len()
            )));
        }
        self.check_full_image(&mut p)?;
        if rows.kind == RowsKind::Update {
            self.check_full_image(&mut p)?;
        }

        let mut before = (rows.kind != RowsKind::Write).then(|| self.builders());
        let mut after = (rows.kind != RowsKind::Delete).then(|| self.builders());
        while !p.is_empty() {
            match rows.kind {
                RowsKind::Write => self.decode_row(&mut p, after.as_mut())?,
                RowsKind::Delete => self.decode_row(&mut p, before.as_mut())?,
                RowsKind::Update => {
                    self.decode_row(&mut p, before.as_mut())?;
                    self.decode_row(&mut p, after.as_mut())?;
                }
            }
        }
        Ok(RowChanges {
            kind: rows.kind,
            before: before.map(|b| self.finish(b)).transpose()?,
            after: after.map(|b| self.finish(b)).transpose()?,
        })
    }

    fn check_full_image(&self, p: &mut Cursor<'_, '_>) -> Result<()> {
        let bitmap = p.take(self.codecs.len().div_ceil(8))?;
        let all = (0..self.codecs.len()).all(|i| bitmap[i / 8] & (1 << (i % 8)) != 0);
        if all {
            Ok(())
        } else {
            Err(self.error("row image leaves out columns; binlog_row_image must be FULL"))
        }
    }

    fn builders(&self) -> Vec<Builder> {
        self.codecs.iter().map(Codec::builder).collect()
    }

    fn decode_row(
        &self,
        p: &mut Cursor<'_, '_>,
        builders: Option<&mut Vec<Builder>>,
    ) -> Result<()> {
        let Some(builders) = builders else {
            return Err(self.error("row image without a destination"));
        };
        let nulls = p.take(self.codecs.len().div_ceil(8))?;
        for (i, (codec, builder)) in self.codecs.iter().zip(builders.iter_mut()).enumerate() {
            if nulls[i / 8] & (1 << (i % 8)) != 0 {
                builder.append_null();
            } else {
                codec.decode(p, builder, i)?;
            }
        }
        Ok(())
    }

    fn finish(&self, builders: Vec<Builder>) -> Result<RecordBatch> {
        let arrays: Vec<ArrayRef> = builders.into_iter().map(Builder::finish).collect();
        RecordBatch::try_new(self.schema.clone(), arrays).map_err(|e| self.error(e.to_string()))
    }

    fn error(&self, reason: impl Into<String>) -> Error {
        Error::Rows {
            table: self.table_map.table.to_string(),
            reason: reason.into(),
        }
    }
}

/// How one column's values are read and where they go.
#[derive(Debug, Clone, Copy)]
enum Codec {
    Int {
        width: usize,
        unsigned: bool,
    },
    Float,
    Double,
    Decimal {
        precision: u8,
        scale: u8,
    },
    Year,
    Date,
    Time {
        fsp: u8,
    },
    DateTime {
        fsp: u8,
    },
    Timestamp {
        fsp: u8,
    },
    Bytes {
        length_bytes: usize,
        text: bool,
        pad_to: usize,
    },
}

impl Codec {
    fn for_column(table_map: &TableMap, index: usize, c: &Column) -> Result<Self> {
        let unsupported = |what: &str| Error::Rows {
            table: table_map.table.to_string(),
            reason: format!("column {} ({what}) is not supported yet", index + 1),
        };
        let fsp = (c.meta & 0xff) as u8;
        Ok(match c.type_code {
            t::TINY => Self::Int {
                width: 1,
                unsigned: c.unsigned,
            },
            t::SHORT => Self::Int {
                width: 2,
                unsigned: c.unsigned,
            },
            t::INT24 => Self::Int {
                width: 3,
                unsigned: c.unsigned,
            },
            t::LONG => Self::Int {
                width: 4,
                unsigned: c.unsigned,
            },
            t::LONGLONG => Self::Int {
                width: 8,
                unsigned: c.unsigned,
            },
            t::FLOAT => Self::Float,
            t::DOUBLE => Self::Double,
            t::NEWDECIMAL => Self::Decimal {
                precision: (c.meta >> 8) as u8,
                scale: (c.meta & 0xff) as u8,
            },
            t::YEAR => Self::Year,
            t::DATE => Self::Date,
            t::TIME2 => Self::Time { fsp },
            t::DATETIME2 => Self::DateTime { fsp },
            t::TIMESTAMP2 => Self::Timestamp { fsp },
            t::VARCHAR | t::VAR_STRING => Self::Bytes {
                length_bytes: if c.meta < 256 { 1 } else { 2 },
                text: !c.is_binary(),
                pad_to: 0,
            },
            t::STRING => {
                let max_len = c.string_max_len();
                Self::Bytes {
                    length_bytes: if max_len < 256 { 1 } else { 2 },
                    text: !c.is_binary(),
                    // BINARY(n) is stored without its trailing \0 padding
                    pad_to: if c.is_binary() {
                        usize::from(max_len)
                    } else {
                        0
                    },
                }
            }
            t::BLOB => Self::Bytes {
                length_bytes: usize::from(c.meta),
                text: !c.is_binary(),
                pad_to: 0,
            },
            t::JSON => return Err(unsupported("JSON")),
            t::ENUM => return Err(unsupported("ENUM")),
            t::SET => return Err(unsupported("SET")),
            t::BIT => return Err(unsupported("BIT")),
            t::GEOMETRY => return Err(unsupported("spatial type")),
            other => return Err(unsupported(&format!("type code {other}"))),
        })
    }

    fn data_type(&self) -> DataType {
        match *self {
            Self::Int {
                width: 1,
                unsigned: false,
            } => DataType::Int8,
            Self::Int {
                width: 1,
                unsigned: true,
            } => DataType::UInt8,
            Self::Int {
                width: 2,
                unsigned: false,
            } => DataType::Int16,
            Self::Int {
                width: 2,
                unsigned: true,
            } => DataType::UInt16,
            Self::Int {
                width: 3 | 4,
                unsigned: false,
            } => DataType::Int32,
            Self::Int {
                width: 3 | 4,
                unsigned: true,
            } => DataType::UInt32,
            Self::Int {
                unsigned: false, ..
            } => DataType::Int64,
            Self::Int { unsigned: true, .. } => DataType::UInt64,
            Self::Float => DataType::Float32,
            Self::Double => DataType::Float64,
            Self::Decimal { precision, scale } if precision <= 38 => {
                DataType::Decimal128(precision, scale as i8)
            }
            Self::Decimal { precision, scale } => DataType::Decimal256(precision, scale as i8),
            Self::Year => DataType::Int16,
            Self::Date => DataType::Date32,
            Self::Time { .. } => DataType::Duration(TimeUnit::Microsecond),
            Self::DateTime { .. } => DataType::Timestamp(TimeUnit::Microsecond, None),
            Self::Timestamp { .. } => {
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
            }
            Self::Bytes { text: true, .. } => DataType::Utf8,
            Self::Bytes { text: false, .. } => DataType::Binary,
        }
    }

    fn builder(&self) -> Builder {
        match *self {
            Self::Int {
                width: 1,
                unsigned: false,
            } => Builder::I8(Int8Builder::new()),
            Self::Int {
                width: 1,
                unsigned: true,
            } => Builder::U8(UInt8Builder::new()),
            Self::Int {
                width: 2,
                unsigned: false,
            } => Builder::I16(Int16Builder::new()),
            Self::Int {
                width: 2,
                unsigned: true,
            } => Builder::U16(UInt16Builder::new()),
            Self::Int {
                width: 3 | 4,
                unsigned: false,
            } => Builder::I32(Int32Builder::new()),
            Self::Int {
                width: 3 | 4,
                unsigned: true,
            } => Builder::U32(UInt32Builder::new()),
            Self::Int {
                unsigned: false, ..
            } => Builder::I64(Int64Builder::new()),
            Self::Int { unsigned: true, .. } => Builder::U64(UInt64Builder::new()),
            Self::Float => Builder::F32(Float32Builder::new()),
            Self::Double => Builder::F64(Float64Builder::new()),
            Self::Decimal { precision, scale } if precision <= 38 => Builder::D128(
                Decimal128Builder::new()
                    .with_data_type(DataType::Decimal128(precision, scale as i8)),
            ),
            Self::Decimal { precision, scale } => Builder::D256(
                Decimal256Builder::new()
                    .with_data_type(DataType::Decimal256(precision, scale as i8)),
            ),
            Self::Year => Builder::I16(Int16Builder::new()),
            Self::Date => Builder::Date(Date32Builder::new()),
            Self::Time { .. } => Builder::Time(DurationMicrosecondBuilder::new()),
            Self::DateTime { .. } => Builder::Timestamp(TimestampMicrosecondBuilder::new()),
            Self::Timestamp { .. } => {
                Builder::Timestamp(TimestampMicrosecondBuilder::new().with_timezone("UTC"))
            }
            Self::Bytes { text: true, .. } => Builder::Utf8(StringBuilder::new()),
            Self::Bytes { text: false, .. } => Builder::Binary(BinaryBuilder::new()),
        }
    }

    fn decode(&self, p: &mut Cursor<'_, '_>, b: &mut Builder, column: usize) -> Result<()> {
        match (*self, b) {
            (Self::Int { width, .. }, b) => {
                let bytes = p.take(width)?;
                let mut raw = [0u8; 8];
                raw[..width].copy_from_slice(bytes);
                let unsigned = u64::from_le_bytes(raw);
                // sign-extend from the column's width
                let shift = 64 - 8 * width as u32;
                let signed = ((unsigned << shift) as i64) >> shift;
                match b {
                    Builder::I8(b) => b.append_value(signed as i8),
                    Builder::U8(b) => b.append_value(unsigned as u8),
                    Builder::I16(b) => b.append_value(signed as i16),
                    Builder::U16(b) => b.append_value(unsigned as u16),
                    Builder::I32(b) => b.append_value(signed as i32),
                    Builder::U32(b) => b.append_value(unsigned as u32),
                    Builder::I64(b) => b.append_value(signed),
                    Builder::U64(b) => b.append_value(unsigned),
                    _ => return Err(p.mismatch(column)),
                }
            }
            (Self::Float, Builder::F32(b)) => b.append_value(f32::from_le_bytes(p.array()?)),
            (Self::Double, Builder::F64(b)) => b.append_value(f64::from_le_bytes(p.array()?)),
            (Self::Decimal { precision, scale }, b) => {
                let value = decode_decimal(p, precision, scale)?;
                match b {
                    Builder::D128(b) => {
                        b.append_value(value.to_i128().ok_or_else(|| p.mismatch(column))?)
                    }
                    Builder::D256(b) => b.append_value(value),
                    _ => return Err(p.mismatch(column)),
                }
            }
            (Self::Year, Builder::I16(b)) => {
                let y = p.take(1)?[0];
                b.append_value(if y == 0 { 0 } else { 1900 + i16::from(y) });
            }
            (Self::Date, Builder::Date(b)) => {
                let d = p.take(3)?;
                let v = u32::from_le_bytes([d[0], d[1], d[2], 0]);
                match days_from_civil(i64::from(v >> 9), (v >> 5) & 0xf, v & 0x1f) {
                    Some(days) => b.append_value(days as i32),
                    None => b.append_null(),
                }
            }
            (Self::Time { fsp }, Builder::Time(b)) => b.append_value(decode_time(p, fsp)?),
            (Self::DateTime { fsp }, Builder::Timestamp(b)) => {
                let packed = u64_be(p.take(5)?) as i64 - 0x80_0000_0000;
                let micros = fraction_micros(p, fsp)?;
                let ymd = packed >> 17;
                let hms = packed & 0x1_ffff;
                let (ym, day) = (ymd >> 5, (ymd & 0x1f) as u32);
                let (year, month) = (ym / 13, (ym % 13) as u32);
                match days_from_civil(year, month, day) {
                    Some(days) => {
                        let seconds = days * SECONDS_PER_DAY
                            + (hms >> 12) * 3600
                            + ((hms >> 6) & 0x3f) * 60
                            + (hms & 0x3f);
                        b.append_value(seconds * MICROS_PER_SECOND + micros);
                    }
                    None => b.append_null(),
                }
            }
            (Self::Timestamp { fsp }, Builder::Timestamp(b)) => {
                let seconds = i64::from(u32::from_be_bytes(p.array()?));
                let micros = fraction_micros(p, fsp)?;
                if seconds == 0 && micros == 0 {
                    b.append_null();
                } else {
                    b.append_value(seconds * MICROS_PER_SECOND + micros);
                }
            }
            (
                Self::Bytes {
                    length_bytes,
                    pad_to,
                    ..
                },
                b,
            ) => {
                let len = p.take(length_bytes)?;
                let mut raw = [0u8; 8];
                raw[..length_bytes].copy_from_slice(len);
                let len =
                    usize::try_from(u64::from_le_bytes(raw)).map_err(|_| p.mismatch(column))?;
                let value = p.take(len)?;
                match b {
                    Builder::Utf8(b) => {
                        b.append_value(std::str::from_utf8(value).map_err(|_| {
                            p.decoder
                                .error(format!("column {} is not valid UTF-8", column + 1))
                        })?)
                    }
                    Builder::Binary(b) if value.len() < pad_to => {
                        let mut padded = value.to_vec();
                        padded.resize(pad_to, 0);
                        b.append_value(padded);
                    }
                    Builder::Binary(b) => b.append_value(value),
                    _ => return Err(p.mismatch(column)),
                }
            }
            _ => return Err(p.mismatch(column)),
        }
        Ok(())
    }
}

/// MySQL's packed decimal: groups of 9 digits in 4 bytes, big-endian, sign in the top bit (a
/// negative value is stored with all bits inverted). Returns the unscaled value.
fn decode_decimal(p: &mut Cursor<'_, '_>, precision: u8, scale: u8) -> Result<i256> {
    let integer_digits = precision.saturating_sub(scale);
    let (int_words, int_rest) = (
        integer_digits / DIGITS_PER_WORD,
        integer_digits % DIGITS_PER_WORD,
    );
    let (frac_words, frac_rest) = (scale / DIGITS_PER_WORD, scale % DIGITS_PER_WORD);
    let size = usize::from(int_words) * 4
        + DIG2BYTES[usize::from(int_rest)]
        + usize::from(frac_words) * 4
        + DIG2BYTES[usize::from(frac_rest)];
    let mut bytes = p.take(size)?.to_vec();
    let Some(first) = bytes.first_mut() else {
        return Ok(i256::ZERO);
    };
    let negative = *first & 0x80 == 0;
    *first ^= 0x80;
    if negative {
        bytes.iter_mut().for_each(|b| *b = !*b);
    }

    let mut value = i256::ZERO;
    let mut at = 0;
    let mut push = |digits: u8, width: usize| {
        let group = u64_be(&bytes[at..at + width]);
        at += width;
        value = value
            .wrapping_mul(i256::from_i128(10_i128.pow(u32::from(digits))))
            .wrapping_add(i256::from_i128(i128::from(group)));
    };
    if int_rest > 0 {
        push(int_rest, DIG2BYTES[usize::from(int_rest)]);
    }
    for _ in 0..int_words {
        push(DIGITS_PER_WORD, 4);
    }
    for _ in 0..frac_words {
        push(DIGITS_PER_WORD, 4);
    }
    if frac_rest > 0 {
        push(frac_rest, DIG2BYTES[usize::from(frac_rest)]);
    }
    Ok(if negative {
        value.wrapping_neg()
    } else {
        value
    })
}

/// TIME2: a 3-byte packed `[sign][hours][minutes][seconds]` value offset by 2^23, then the
/// fraction; MySQL's `my_time_packed_from_binary`.
fn decode_time(p: &mut Cursor<'_, '_>, fsp: u8) -> Result<i64> {
    const TIME_INT_OFFSET: i64 = 0x80_0000;
    let mut int_part = u64_be(p.take(3)?) as i64 - TIME_INT_OFFSET;
    let packed = match fsp {
        0 => int_part << 24,
        1 | 2 => {
            let mut frac = i64::from(p.take(1)?[0]);
            if int_part < 0 && frac != 0 {
                int_part += 1;
                frac -= 0x100;
            }
            (int_part << 24) + frac * 10_000
        }
        3 | 4 => {
            let mut frac = i64::from(u16::from_be_bytes(p.array()?));
            if int_part < 0 && frac != 0 {
                int_part += 1;
                frac -= 0x1_0000;
            }
            (int_part << 24) + frac * 100
        }
        _ => {
            // the whole value is one 6-byte number offset by 2^47
            let frac = u64_be(p.take(3)?) as i64;
            ((int_part + TIME_INT_OFFSET) << 24 | frac) - 0x8000_0000_0000
        }
    };
    let negative = packed < 0;
    let packed = packed.abs();
    let hms = packed >> 24;
    let micros = packed & 0xff_ffff;
    let seconds = ((hms >> 12) & 0x3ff) * 3600 + ((hms >> 6) & 0x3f) * 60 + (hms & 0x3f);
    let total = seconds * MICROS_PER_SECOND + micros;
    Ok(if negative { -total } else { total })
}

/// The fractional seconds after DATETIME2 and TIMESTAMP2 values, in microseconds.
fn fraction_micros(p: &mut Cursor<'_, '_>, fsp: u8) -> Result<i64> {
    Ok(match fsp {
        0 => 0,
        1 | 2 => i64::from(p.take(1)?[0]) * 10_000,
        3 | 4 => i64::from(u16::from_be_bytes(p.array()?)) * 100,
        _ => u64_be(p.take(3)?) as i64,
    })
}

/// Days since 1970-01-01 for a valid calendar date; `None` for MySQL's zero and invalid dates.
fn days_from_civil(year: i64, month: u32, day: u32) -> Option<i64> {
    let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
    let days_in_month = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return None,
    };
    if day == 0 || day > days_in_month || year == 0 {
        return None;
    }
    // Howard Hinnant's days_from_civil
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = i64::from((month + 9) % 12);
    let doy = (153 * mp + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some(era * 146_097 + doe - 719_468)
}

fn u64_be(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0, |acc, &b| acc << 8 | u64::from(b))
}

/// Builders for the supported Arrow types.
enum Builder {
    I8(Int8Builder),
    U8(UInt8Builder),
    I16(Int16Builder),
    U16(UInt16Builder),
    I32(Int32Builder),
    U32(UInt32Builder),
    I64(Int64Builder),
    U64(UInt64Builder),
    F32(Float32Builder),
    F64(Float64Builder),
    D128(Decimal128Builder),
    D256(Decimal256Builder),
    Date(Date32Builder),
    Time(DurationMicrosecondBuilder),
    Timestamp(TimestampMicrosecondBuilder),
    Utf8(StringBuilder),
    Binary(BinaryBuilder),
}

impl Builder {
    fn append_null(&mut self) {
        match self {
            Self::I8(b) => b.append_null(),
            Self::U8(b) => b.append_null(),
            Self::I16(b) => b.append_null(),
            Self::U16(b) => b.append_null(),
            Self::I32(b) => b.append_null(),
            Self::U32(b) => b.append_null(),
            Self::I64(b) => b.append_null(),
            Self::U64(b) => b.append_null(),
            Self::F32(b) => b.append_null(),
            Self::F64(b) => b.append_null(),
            Self::D128(b) => b.append_null(),
            Self::D256(b) => b.append_null(),
            Self::Date(b) => b.append_null(),
            Self::Time(b) => b.append_null(),
            Self::Timestamp(b) => b.append_null(),
            Self::Utf8(b) => b.append_null(),
            Self::Binary(b) => b.append_null(),
        }
    }

    fn finish(self) -> ArrayRef {
        match self {
            Self::I8(mut b) => Arc::new(b.finish()),
            Self::U8(mut b) => Arc::new(b.finish()),
            Self::I16(mut b) => Arc::new(b.finish()),
            Self::U16(mut b) => Arc::new(b.finish()),
            Self::I32(mut b) => Arc::new(b.finish()),
            Self::U32(mut b) => Arc::new(b.finish()),
            Self::I64(mut b) => Arc::new(b.finish()),
            Self::U64(mut b) => Arc::new(b.finish()),
            Self::F32(mut b) => Arc::new(b.finish()),
            Self::F64(mut b) => Arc::new(b.finish()),
            Self::D128(mut b) => Arc::new(b.finish()),
            Self::D256(mut b) => Arc::new(b.finish()),
            Self::Date(mut b) => Arc::new(b.finish()),
            Self::Time(mut b) => Arc::new(b.finish()),
            Self::Timestamp(mut b) => Arc::new(b.finish()),
            Self::Utf8(mut b) => Arc::new(b.finish()),
            Self::Binary(mut b) => Arc::new(b.finish()),
        }
    }
}

/// Reads a row event's payload, reporting short data as an error of the decoder's table.
struct Cursor<'a, 'd> {
    bytes: &'a [u8],
    decoder: &'d RowDecoder,
}

impl<'a, 'd> Cursor<'a, 'd> {
    fn new(bytes: &'a [u8], decoder: &'d RowDecoder) -> Self {
        Self { bytes, decoder }
    }

    fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.bytes.len() < n {
            return Err(self.decoder.error("row data is truncated"));
        }
        let (taken, rest) = self.bytes.split_at(n);
        self.bytes = rest;
        Ok(taken)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut out = [0; N];
        out.copy_from_slice(self.take(N)?);
        Ok(out)
    }

    fn packed_len(&mut self) -> Result<usize> {
        let first = self.take(1)?[0];
        let width = match first {
            0..=250 => return Ok(usize::from(first)),
            252 => 2,
            253 => 3,
            254 => 8,
            _ => return Err(self.decoder.error("bad column count")),
        };
        let mut raw = [0u8; 8];
        raw[..width].copy_from_slice(self.take(width)?);
        usize::try_from(u64::from_le_bytes(raw)).map_err(|_| self.decoder.error("bad column count"))
    }

    fn mismatch(&self, column: usize) -> Error {
        self.decoder.error(format!(
            "column {} value does not fit its Arrow type",
            column + 1
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn days_from_civil_matches_known_dates() {
        assert_eq!(days_from_civil(1970, 1, 1), Some(0));
        assert_eq!(days_from_civil(2027, 1, 1), Some(20_819));
        assert_eq!(days_from_civil(1000, 1, 1), Some(-354_285));
        assert_eq!(days_from_civil(2024, 2, 29), Some(19_782));
        assert_eq!(days_from_civil(2023, 2, 29), None);
        assert_eq!(days_from_civil(0, 0, 0), None);
    }
}
