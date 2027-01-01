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

use crate::error::{Error, Result};
use crate::event::{
    Event, EventHeader, EventType, Gtid, HEADER_LEN, Query, Rotate, RowsEvent, RowsKind, TableMap,
};

const MAGIC: &[u8; 4] = b"\xfebin";
const CHECKSUM_LEN: usize = 4;
const CHECKSUM_ALG_CRC32: u8 = 1;
/// FORMAT_DESCRIPTION body up to the post-header lengths: binlog version (2), server version (50),
/// create timestamp (4), header length (1).
const FORMAT_DESCRIPTION_FIXED_LEN: usize = 57;

/// Frames binlog file content into events.
///
/// The FORMAT_DESCRIPTION event at the start of the file says whether events end with a CRC32
/// checksum; when they do, every event's checksum is verified and removed from its body. The
/// reader stops at the first error.
#[derive(Debug)]
pub struct BinlogReader<'a> {
    data: &'a [u8],
    offset: usize,
    checksum: bool,
    failed: bool,
}

impl<'a> BinlogReader<'a> {
    /// A reader over the content of a binlog file, magic header included.
    pub fn new(data: &'a [u8]) -> Result<Self> {
        if !data.starts_with(MAGIC) {
            return Err(Error::NotABinlog);
        }
        Ok(Self {
            data,
            offset: MAGIC.len(),
            checksum: false,
            failed: false,
        })
    }

    fn next_event(&mut self) -> Result<Option<RawEvent<'a>>> {
        let rest = &self.data[self.offset..];
        if rest.is_empty() {
            return Ok(None);
        }
        let position = self.offset as u64;
        let truncated = |needed: usize| Error::Truncated {
            position,
            needed,
            available: rest.len(),
        };
        let header_bytes: &[u8; HEADER_LEN] = rest
            .get(..HEADER_LEN)
            .and_then(|b| b.try_into().ok())
            .ok_or_else(|| truncated(HEADER_LEN))?;
        let header = EventHeader::read(header_bytes);
        let size = header.event_size as usize;
        if size < HEADER_LEN || size > rest.len() {
            return Err(truncated(size.max(HEADER_LEN)));
        }
        let event = &rest[..size];
        if header.event_type() == EventType::FormatDescription {
            self.checksum = format_description_has_checksum(event);
        }
        let body_end = if self.checksum {
            if size < HEADER_LEN + CHECKSUM_LEN {
                return Err(truncated(HEADER_LEN + CHECKSUM_LEN));
            }
            let (content, stored) = event.split_at(size - CHECKSUM_LEN);
            let expected = u32::from_le_bytes([stored[0], stored[1], stored[2], stored[3]]);
            let actual = crc32fast::hash(content);
            if expected != actual {
                return Err(Error::Checksum {
                    position,
                    expected,
                    actual,
                });
            }
            size - CHECKSUM_LEN
        } else {
            size
        };
        self.offset += size;
        Ok(Some(RawEvent {
            position,
            header,
            body: &event[HEADER_LEN..body_end],
            checksum: self.checksum,
        }))
    }
}

impl<'a> Iterator for BinlogReader<'a> {
    type Item = Result<RawEvent<'a>>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        let next = self.next_event();
        self.failed = next.is_err();
        next.transpose()
    }
}

/// The checksum algorithm byte sits just before the FORMAT_DESCRIPTION event's own checksum.
fn format_description_has_checksum(event: &[u8]) -> bool {
    event.len() >= HEADER_LEN + FORMAT_DESCRIPTION_FIXED_LEN + 1 + CHECKSUM_LEN
        && event[event.len() - CHECKSUM_LEN - 1] == CHECKSUM_ALG_CRC32
}

/// One framed event: its header and its body without the checksum.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawEvent<'a> {
    /// Byte offset of the event in the file.
    pub position: u64,
    /// The common header.
    pub header: EventHeader,
    /// Body after the header, checksum removed.
    pub body: &'a [u8],
    checksum: bool,
}

impl<'a> RawEvent<'a> {
    /// Decodes the event. Row events keep their rows undecoded.
    pub fn parse(&self) -> Result<Event<'a>> {
        let event_type = self.header.event_type();
        let mut body = Body {
            bytes: self.body,
            event_type: event_type.name(),
            position: self.position,
        };
        let event = match event_type {
            EventType::FormatDescription => {
                body.take(2, "binlog version")?;
                let version = body.take(50, "server version")?;
                let end = version
                    .iter()
                    .position(|&b| b == 0)
                    .unwrap_or(version.len());
                Event::FormatDescription {
                    server_version: String::from_utf8_lossy(&version[..end]).into_owned(),
                    checksum: self.checksum,
                }
            }
            EventType::TableMap => {
                let table_id = body.u48("table id")?;
                body.take(2, "flags")?;
                let database = body.name("database name")?;
                let table = body.name("table name")?;
                let columns = body.packed_int("column count")?;
                let columns =
                    usize::try_from(columns).map_err(|_| body.malformed("column count"))?;
                let column_types = body.take(columns, "column types")?.to_vec();
                Event::TableMap(TableMap {
                    table_id,
                    table: TableId::new(database, table),
                    column_types,
                })
            }
            EventType::WriteRows | EventType::UpdateRows | EventType::DeleteRows => {
                let kind = match event_type {
                    EventType::WriteRows => RowsKind::Write,
                    EventType::UpdateRows => RowsKind::Update,
                    _ => RowsKind::Delete,
                };
                let table_id = body.u48("table id")?;
                Event::Rows(RowsEvent {
                    kind,
                    table_id,
                    payload: body.bytes,
                })
            }
            EventType::Gtid => {
                body.take(1, "flags")?;
                let sid = body.take(16, "source id")?;
                let hex: String = sid.iter().map(|b| format!("{b:02x}")).collect();
                let source_id = format!(
                    "{}-{}-{}-{}-{}",
                    &hex[0..8],
                    &hex[8..12],
                    &hex[12..16],
                    &hex[16..20],
                    &hex[20..32]
                );
                let gno = body.take(8, "transaction number")?;
                Event::Gtid(Gtid {
                    source_id,
                    transaction_id: i64::from_le_bytes(array(gno)),
                })
            }
            EventType::Query => {
                body.take(8, "thread id and execution time")?;
                let database_len = usize::from(body.take(1, "database length")?[0]);
                body.take(2, "error code")?;
                let status_len = body.take(2, "status length")?;
                let status_len = usize::from(u16::from_le_bytes([status_len[0], status_len[1]]));
                body.take(status_len, "status variables")?;
                let database = body.take(database_len, "database")?;
                body.take(1, "database terminator")?;
                Event::Query(Query {
                    database: String::from_utf8_lossy(database).into_owned(),
                    sql: String::from_utf8_lossy(body.bytes).into_owned(),
                })
            }
            EventType::Xid => Event::Xid(u64::from_le_bytes(array(body.take(8, "xid")?))),
            EventType::Rotate => {
                let position = u64::from_le_bytes(array(body.take(8, "position")?));
                Event::Rotate(Rotate {
                    next_file: String::from_utf8_lossy(body.bytes).into_owned(),
                    position,
                })
            }
            other => Event::Other(other),
        };
        Ok(event)
    }
}

fn array<const N: usize>(bytes: &[u8]) -> [u8; N] {
    let mut out = [0; N];
    out.copy_from_slice(bytes);
    out
}

/// Reads an event body front to back, reporting short bodies as [`Error::Malformed`].
struct Body<'a> {
    bytes: &'a [u8],
    event_type: &'static str,
    position: u64,
}

impl<'a> Body<'a> {
    fn malformed(&self, reason: &'static str) -> Error {
        Error::Malformed {
            event_type: self.event_type,
            position: self.position,
            reason,
        }
    }

    fn take(&mut self, n: usize, what: &'static str) -> Result<&'a [u8]> {
        if self.bytes.len() < n {
            return Err(self.malformed(what));
        }
        let (taken, rest) = self.bytes.split_at(n);
        self.bytes = rest;
        Ok(taken)
    }

    fn u48(&mut self, what: &'static str) -> Result<u64> {
        let b = self.take(6, what)?;
        Ok(u64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], 0, 0,
        ]))
    }

    /// A length-prefixed, NUL-terminated name, as TABLE_MAP writes database and table names.
    fn name(&mut self, what: &'static str) -> Result<String> {
        let len = usize::from(self.take(1, what)?[0]);
        let name = self.take(len, what)?;
        self.take(1, what)?;
        Ok(String::from_utf8_lossy(name).into_owned())
    }

    /// MySQL's length-encoded integer.
    fn packed_int(&mut self, what: &'static str) -> Result<u64> {
        let first = self.take(1, what)?[0];
        let width = match first {
            0..=250 => return Ok(u64::from(first)),
            252 => 2,
            253 => 3,
            254 => 8,
            _ => return Err(self.malformed(what)),
        };
        let b = self.take(width, what)?;
        let mut out = [0u8; 8];
        out[..width].copy_from_slice(b);
        Ok(u64::from_le_bytes(out))
    }
}
