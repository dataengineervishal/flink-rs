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

//! TABLE_MAP events: column types, their metadata, nullability and the optional metadata
//! (`binlog_row_metadata`) that says which numeric columns are unsigned and which character set
//! each string column uses.

use flink_rs_core::TableId;

use crate::body::Body;
use crate::error::Result;
use crate::event::TableMap;

/// MySQL column type codes as they appear in TABLE_MAP events.
pub mod column_type {
    /// `DECIMAL` before MySQL 5.0.
    pub const DECIMAL: u8 = 0;
    /// `TINYINT`.
    pub const TINY: u8 = 1;
    /// `SMALLINT`.
    pub const SHORT: u8 = 2;
    /// `INT`.
    pub const LONG: u8 = 3;
    /// `FLOAT`.
    pub const FLOAT: u8 = 4;
    /// `DOUBLE`.
    pub const DOUBLE: u8 = 5;
    /// `TIMESTAMP` before MySQL 5.6.4.
    pub const TIMESTAMP: u8 = 7;
    /// `BIGINT`.
    pub const LONGLONG: u8 = 8;
    /// `MEDIUMINT`.
    pub const INT24: u8 = 9;
    /// `DATE`.
    pub const DATE: u8 = 10;
    /// `TIME` before MySQL 5.6.4.
    pub const TIME: u8 = 11;
    /// `DATETIME` before MySQL 5.6.4.
    pub const DATETIME: u8 = 12;
    /// `YEAR`.
    pub const YEAR: u8 = 13;
    /// `VARCHAR` and `VARBINARY`.
    pub const VARCHAR: u8 = 15;
    /// `BIT`.
    pub const BIT: u8 = 16;
    /// `TIMESTAMP` with fractional seconds.
    pub const TIMESTAMP2: u8 = 17;
    /// `DATETIME` with fractional seconds.
    pub const DATETIME2: u8 = 18;
    /// `TIME` with fractional seconds.
    pub const TIME2: u8 = 19;
    /// `JSON`.
    pub const JSON: u8 = 245;
    /// `DECIMAL` and `NUMERIC`.
    pub const NEWDECIMAL: u8 = 246;
    /// `ENUM` (written as [`STRING`] with this real type).
    pub const ENUM: u8 = 247;
    /// `SET` (written as [`STRING`] with this real type).
    pub const SET: u8 = 248;
    /// `TINYBLOB`, `BLOB`, `MEDIUMBLOB`, `LONGBLOB` and the `TEXT` types.
    pub const BLOB: u8 = 252;
    /// `VARCHAR` as written by old servers.
    pub const VAR_STRING: u8 = 253;
    /// `CHAR` and `BINARY`; also `ENUM` and `SET`, told apart by their metadata.
    pub const STRING: u8 = 254;
    /// Spatial types.
    pub const GEOMETRY: u8 = 255;
}

use column_type as t;

/// The collation MySQL uses for binary strings (`BINARY`, `VARBINARY`, `BLOB`).
pub const BINARY_COLLATION: u16 = 63;

// Optional metadata field types (MySQL's `Table_map_log_event::Optional_metadata_field_type`).
const SIGNEDNESS: u8 = 1;
const DEFAULT_CHARSET: u8 = 2;
const COLUMN_CHARSET: u8 = 3;
const COLUMN_NAME: u8 = 4;

/// One column as a TABLE_MAP event describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    /// Type code ([`column_type`]); for `CHAR`, `ENUM` and `SET` the real type.
    pub type_code: u8,
    /// Type metadata: length bytes, precision and scale, fractional digits or maximum length.
    pub meta: u16,
    /// Whether the column accepts NULL.
    pub nullable: bool,
    /// Whether a numeric column is unsigned; `false` when the server did not say.
    pub unsigned: bool,
    /// Collation of a string column, when the server wrote it.
    pub collation: Option<u16>,
    /// Column name, when the server wrote it (`binlog_row_metadata=FULL`).
    pub name: Option<String>,
}

impl Column {
    /// Maximum length in bytes of a `CHAR`/`BINARY` column (type [`column_type::STRING`]).
    pub fn string_max_len(&self) -> u16 {
        // The length of a long CHAR needs 10 bits; its top two bits are stored, inverted, in bits
        // 4 and 5 of the real type byte.
        let real_type = self.meta >> 8;
        let len = self.meta & 0xff;
        if real_type & 0x30 != 0x30 {
            len | (((real_type & 0x30) ^ 0x30) << 4)
        } else {
            len
        }
    }

    /// Whether a string column holds bytes rather than text.
    pub fn is_binary(&self) -> bool {
        self.collation == Some(BINARY_COLLATION)
    }
}

fn is_numeric(type_code: u8) -> bool {
    matches!(
        type_code,
        t::DECIMAL
            | t::TINY
            | t::SHORT
            | t::INT24
            | t::LONG
            | t::LONGLONG
            | t::FLOAT
            | t::DOUBLE
            | t::NEWDECIMAL
    )
}

fn is_character(type_code: u8) -> bool {
    matches!(type_code, t::STRING | t::VARCHAR | t::VAR_STRING | t::BLOB)
}

pub(crate) fn parse(body: &mut Body<'_>) -> Result<TableMap> {
    let table_id = body.u48("table id")?;
    body.take(2, "flags")?;
    let database = body.name("database name")?;
    let table = body.name("table name")?;
    let count = body.packed_len("column count")?;
    let types = body.take(count, "column types")?;

    let meta_len = body.packed_len("metadata length")?;
    let mut meta = Body {
        bytes: body.take(meta_len, "metadata")?,
        event_type: body.event_type,
        position: body.position,
    };
    let nulls = body.take(count.div_ceil(8), "null bitmap")?;

    let mut columns = Vec::with_capacity(count);
    for (i, &code) in types.iter().enumerate() {
        let meta = match code {
            t::FLOAT | t::DOUBLE | t::BLOB | t::GEOMETRY | t::JSON => {
                u16::from(meta.u8("column metadata")?)
            }
            t::TIMESTAMP2 | t::DATETIME2 | t::TIME2 => u16::from(meta.u8("column metadata")?),
            t::VARCHAR | t::VAR_STRING | t::BIT => {
                let b = meta.take(2, "column metadata")?;
                u16::from_le_bytes([b[0], b[1]])
            }
            // precision then scale; real type then length
            t::NEWDECIMAL | t::STRING | t::ENUM | t::SET => {
                let b = meta.take(2, "column metadata")?;
                u16::from_be_bytes([b[0], b[1]])
            }
            _ => 0,
        };
        let type_code = if code == t::STRING {
            // ENUM and SET are written as STRING; the real type is in the metadata
            let real_type = (meta >> 8) as u8 | 0x30;
            if matches!(real_type, t::ENUM | t::SET) {
                real_type
            } else {
                code
            }
        } else {
            code
        };
        columns.push(Column {
            type_code,
            meta,
            nullable: nulls[i / 8] & (1 << (i % 8)) != 0,
            unsigned: false,
            collation: None,
            name: None,
        });
    }

    parse_optional_metadata(body, &mut columns)?;
    Ok(TableMap {
        table_id,
        table: TableId::new(database, table),
        columns,
    })
}

/// The optional metadata after the null bitmap: (type, length, value) fields.
fn parse_optional_metadata(body: &mut Body<'_>, columns: &mut [Column]) -> Result<()> {
    while !body.bytes.is_empty() {
        let field_type = body.u8("optional metadata type")?;
        let len = body.packed_len("optional metadata length")?;
        let mut value = Body {
            bytes: body.take(len, "optional metadata value")?,
            event_type: body.event_type,
            position: body.position,
        };
        match field_type {
            SIGNEDNESS => {
                // one bit per numeric column, most significant bit first
                let bits = value.bytes;
                for (n, column) in columns
                    .iter_mut()
                    .filter(|c| is_numeric(c.type_code))
                    .enumerate()
                {
                    column.unsigned = bits.get(n / 8).is_some_and(|b| b & (0x80 >> (n % 8)) != 0);
                }
            }
            DEFAULT_CHARSET => {
                // the default collation, then (character column index, collation) exceptions
                let default = collation(&mut value)?;
                let mut character: Vec<&mut Column> = columns
                    .iter_mut()
                    .filter(|c| is_character(c.type_code))
                    .collect();
                for column in character.iter_mut() {
                    column.collation = Some(default);
                }
                while !value.bytes.is_empty() {
                    let index = value.packed_len("charset column index")?;
                    let other = collation(&mut value)?;
                    if let Some(column) = character.get_mut(index) {
                        column.collation = Some(other);
                    }
                }
            }
            COLUMN_CHARSET => {
                for column in columns.iter_mut().filter(|c| is_character(c.type_code)) {
                    column.collation = Some(collation(&mut value)?);
                }
            }
            COLUMN_NAME => {
                for column in columns.iter_mut() {
                    let len = value.packed_len("column name length")?;
                    let name = value.take(len, "column name")?;
                    column.name = Some(String::from_utf8_lossy(name).into_owned());
                }
            }
            // enum/set values, geometry types, primary keys, visibility: not needed to decode rows
            _ => {}
        }
    }
    Ok(())
}

fn collation(value: &mut Body<'_>) -> Result<u16> {
    let c = value.packed_int("collation")?;
    u16::try_from(c).map_err(|_| value.malformed("collation"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn string_column(meta: u16) -> Column {
        Column {
            type_code: t::STRING,
            meta,
            nullable: true,
            unsigned: false,
            collation: None,
            name: None,
        }
    }

    #[test]
    fn char_length_above_255_is_recovered_from_the_real_type() {
        // CHAR(10) utf8mb4: real type 0xfe, 40 bytes
        assert_eq!(string_column(0xfe28).string_max_len(), 40);
        // CHAR(255) utf8mb4: 1020 bytes, high bits folded into the real type (0xce)
        assert_eq!(string_column(0xcefc).string_max_len(), 1020);
    }
}
