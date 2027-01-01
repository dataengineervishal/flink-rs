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

use crate::error::{Error, Result};

/// Reads an event body front to back, reporting short bodies as [`Error::Malformed`].
pub(crate) struct Body<'a> {
    pub(crate) bytes: &'a [u8],
    pub(crate) event_type: &'static str,
    pub(crate) position: u64,
}

impl<'a> Body<'a> {
    pub(crate) fn malformed(&self, reason: &'static str) -> Error {
        Error::Malformed {
            event_type: self.event_type,
            position: self.position,
            reason,
        }
    }

    pub(crate) fn take(&mut self, n: usize, what: &'static str) -> Result<&'a [u8]> {
        if self.bytes.len() < n {
            return Err(self.malformed(what));
        }
        let (taken, rest) = self.bytes.split_at(n);
        self.bytes = rest;
        Ok(taken)
    }

    pub(crate) fn u8(&mut self, what: &'static str) -> Result<u8> {
        Ok(self.take(1, what)?[0])
    }

    pub(crate) fn u48(&mut self, what: &'static str) -> Result<u64> {
        let b = self.take(6, what)?;
        Ok(u64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], 0, 0,
        ]))
    }

    /// A length-prefixed, NUL-terminated name, as TABLE_MAP writes database and table names.
    pub(crate) fn name(&mut self, what: &'static str) -> Result<String> {
        let len = usize::from(self.u8(what)?);
        let name = self.take(len, what)?;
        self.take(1, what)?;
        Ok(String::from_utf8_lossy(name).into_owned())
    }

    /// MySQL's length-encoded integer.
    pub(crate) fn packed_int(&mut self, what: &'static str) -> Result<u64> {
        let first = self.u8(what)?;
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

    /// A length-encoded integer used as a count or length.
    pub(crate) fn packed_len(&mut self, what: &'static str) -> Result<usize> {
        let n = self.packed_int(what)?;
        usize::try_from(n).map_err(|_| self.malformed(what))
    }
}

/// The first `N` bytes of `bytes`, which the caller has checked are there.
pub(crate) fn array<const N: usize>(bytes: &[u8]) -> [u8; N] {
    let mut out = [0; N];
    out.copy_from_slice(&bytes[..N]);
    out
}
