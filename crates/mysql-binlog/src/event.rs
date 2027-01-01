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

use flink_rs_core::TableId;

use crate::table_map::Column;

/// Length of the common header every binlog event starts with (binlog format v4).
pub const HEADER_LEN: usize = 19;

/// Binlog event types the reader distinguishes; the rest are [`EventType::Other`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventType {
    /// A statement: DDL, or `BEGIN` of a transaction.
    Query,
    /// Switch to the next binlog file.
    Rotate,
    /// First event of every file: server version and checksum algorithm.
    FormatDescription,
    /// Commit of a transaction.
    Xid,
    /// Table id, names and column types for the row events that follow.
    TableMap,
    /// Inserted rows (version 1 or 2).
    WriteRows,
    /// Updated rows with before and after images (version 1 or 2).
    UpdateRows,
    /// Deleted rows (version 1 or 2).
    DeleteRows,
    /// GTID of the next transaction.
    Gtid,
    /// GTIDs executed before this file.
    PreviousGtids,
    /// Any other type, by its code.
    Other(u8),
}

impl EventType {
    /// The type for a type code.
    pub fn from_code(code: u8) -> Self {
        match code {
            2 => Self::Query,
            4 => Self::Rotate,
            15 => Self::FormatDescription,
            16 => Self::Xid,
            19 => Self::TableMap,
            23 | 30 => Self::WriteRows,
            24 | 31 => Self::UpdateRows,
            25 | 32 => Self::DeleteRows,
            33 => Self::Gtid,
            35 => Self::PreviousGtids,
            other => Self::Other(other),
        }
    }

    /// The name MySQL uses for the type.
    pub fn name(self) -> &'static str {
        match self {
            Self::Query => "QUERY",
            Self::Rotate => "ROTATE",
            Self::FormatDescription => "FORMAT_DESCRIPTION",
            Self::Xid => "XID",
            Self::TableMap => "TABLE_MAP",
            Self::WriteRows => "WRITE_ROWS",
            Self::UpdateRows => "UPDATE_ROWS",
            Self::DeleteRows => "DELETE_ROWS",
            Self::Gtid => "GTID",
            Self::PreviousGtids => "PREVIOUS_GTIDS",
            Self::Other(_) => "OTHER",
        }
    }
}

/// The common header of a binlog event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventHeader {
    /// Seconds since the epoch when the statement started.
    pub timestamp: u32,
    /// Raw type code.
    pub type_code: u8,
    /// Server that wrote the event.
    pub server_id: u32,
    /// Size of the whole event, header and checksum included.
    pub event_size: u32,
    /// Position of the next event in the file.
    pub next_position: u32,
    /// Event flags.
    pub flags: u16,
}

impl EventHeader {
    /// Reads the header from the first [`HEADER_LEN`] bytes of an event.
    pub(crate) fn read(bytes: &[u8; HEADER_LEN]) -> Self {
        Self {
            timestamp: u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]),
            type_code: bytes[4],
            server_id: u32::from_le_bytes([bytes[5], bytes[6], bytes[7], bytes[8]]),
            event_size: u32::from_le_bytes([bytes[9], bytes[10], bytes[11], bytes[12]]),
            next_position: u32::from_le_bytes([bytes[13], bytes[14], bytes[15], bytes[16]]),
            flags: u16::from_le_bytes([bytes[17], bytes[18]]),
        }
    }

    /// The event's type.
    pub fn event_type(&self) -> EventType {
        EventType::from_code(self.type_code)
    }
}

/// A decoded binlog event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event<'a> {
    /// First event of a file.
    FormatDescription {
        /// Server version string, for example `8.0.46`.
        server_version: String,
        /// Whether the events of this file end with a CRC32 checksum.
        checksum: bool,
    },
    /// Table id, names and column types.
    TableMap(TableMap),
    /// A row event, rows not decoded.
    Rows(RowsEvent<'a>),
    /// GTID of the next transaction.
    Gtid(Gtid),
    /// A statement.
    Query(Query),
    /// Transaction commit with its XID.
    Xid(u64),
    /// Switch to the next file.
    Rotate(Rotate),
    /// An event the reader does not decode.
    Other(EventType),
}

/// A TABLE_MAP event: what a table id refers to until it is mapped again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableMap {
    /// Table id used by the row events that follow.
    pub table_id: u64,
    /// The table.
    pub table: TableId,
    /// The columns, in table order.
    pub columns: Vec<Column>,
}

/// Kind of a row event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowsKind {
    /// Inserts.
    Write,
    /// Updates.
    Update,
    /// Deletes.
    Delete,
}

/// A row event: its table id and the undecoded rest of its body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowsEvent<'a> {
    /// Inserts, updates or deletes.
    pub kind: RowsKind,
    /// Table id of the TABLE_MAP event this refers to.
    pub table_id: u64,
    /// Whether the event has an extra-data block (version 2 row events).
    pub has_extra_data: bool,
    /// Body after the table id: flags, extra data, column bitmaps and rows.
    pub payload: &'a [u8],
}

/// A GTID event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Gtid {
    /// Source server UUID, as MySQL writes it.
    pub source_id: String,
    /// Transaction number on that server.
    pub transaction_id: i64,
}

impl std::fmt::Display for Gtid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.source_id, self.transaction_id)
    }
}

/// A QUERY event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Query {
    /// Default database of the statement, empty if none.
    pub database: String,
    /// Statement text.
    pub sql: String,
}

/// A ROTATE event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rotate {
    /// Next binlog file.
    pub next_file: String,
    /// Position of the first event in it.
    pub position: u64,
}
