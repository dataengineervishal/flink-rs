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

//! MySQL binlog reader.
//!
//! [`BinlogReader`] frames a row-based binlog into events and verifies their CRC32 checksums;
//! [`RawEvent::parse`] decodes the events needed to follow the stream. A row event's table id is
//! read first, so [`CaptureFilter`] can skip the events of uncaptured tables without touching their
//! rows; [`RowDecoder`] decodes the rows of captured tables into Apache Arrow record batches.

mod body;
mod error;
mod event;
mod filter;
mod reader;
mod rows;
pub mod table_map;

pub use error::{Error, Result};
pub use event::{
    Event, EventHeader, EventType, Gtid, Query, Rotate, RowsEvent, RowsKind, TableMap,
};
pub use filter::CaptureFilter;
pub use reader::{BinlogReader, RawEvent};
pub use rows::{RowChanges, RowDecoder};
pub use table_map::Column;
