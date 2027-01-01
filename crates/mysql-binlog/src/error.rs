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

/// Errors reading a binlog.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum Error {
    /// The data does not start with the binlog magic bytes `\xfebin`.
    #[error("not a binlog: missing the magic header")]
    NotABinlog,
    /// An event is shorter than its header or extends past the end of the data.
    #[error("event at {position} is truncated: needs {needed} bytes, {available} available")]
    Truncated {
        /// Byte offset of the event.
        position: u64,
        /// Bytes the event needs.
        needed: usize,
        /// Bytes available.
        available: usize,
    },
    /// An event's CRC32 checksum does not match its content.
    #[error("event at {position} has checksum {actual:#010x}, expected {expected:#010x}")]
    Checksum {
        /// Byte offset of the event.
        position: u64,
        /// Checksum stored in the event.
        expected: u32,
        /// Checksum computed from the event.
        actual: u32,
    },
    /// An event body does not have the layout its type requires.
    #[error("malformed {event_type} event at {position}: {reason}")]
    Malformed {
        /// Type of the event, as named by MySQL.
        event_type: &'static str,
        /// Byte offset of the event.
        position: u64,
        /// What is wrong.
        reason: &'static str,
    },
    /// The rows of a row event cannot be decoded.
    #[error("cannot decode rows of {table}: {reason}")]
    Rows {
        /// The table, as `database.table`.
        table: String,
        /// What is wrong.
        reason: String,
    },
}

/// Result of a binlog operation.
pub type Result<T> = std::result::Result<T, Error>;
