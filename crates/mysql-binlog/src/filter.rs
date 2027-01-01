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

use std::collections::{HashMap, HashSet};

use flink_rs_core::TableId;

use crate::event::TableMap;

/// Which table ids belong to captured tables.
///
/// MySQL writes a TABLE_MAP event before the row events of each table in a statement, and may
/// reassign a table id to another table later, so the decision is taken again on every TABLE_MAP
/// and row events are checked by table id alone.
#[derive(Debug, Clone, Default)]
pub struct CaptureFilter {
    tables: HashSet<TableId>,
    captured: HashMap<u64, bool>,
}

impl CaptureFilter {
    /// A filter capturing exactly these tables.
    pub fn new(tables: impl IntoIterator<Item = TableId>) -> Self {
        Self {
            tables: tables.into_iter().collect(),
            captured: HashMap::new(),
        }
    }

    /// Records what a table id refers to; returns whether that table is captured.
    pub fn on_table_map(&mut self, table_map: &TableMap) -> bool {
        let captured = self.tables.contains(&table_map.table);
        self.captured.insert(table_map.table_id, captured);
        captured
    }

    /// Whether a row event's table id belongs to a captured table; `None` if no TABLE_MAP has
    /// mapped it yet.
    pub fn is_captured(&self, table_id: u64) -> Option<bool> {
        self.captured.get(&table_id).copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table_map(table_id: u64, table: &str) -> TableMap {
        TableMap {
            table_id,
            table: TableId::new("shop", table),
            column_types: vec![3],
        }
    }

    #[test]
    fn decision_follows_the_latest_table_map() {
        let mut filter = CaptureFilter::new([TableId::new("shop", "orders")]);
        assert_eq!(filter.is_captured(85), None);

        assert!(filter.on_table_map(&table_map(85, "orders")));
        assert_eq!(filter.is_captured(85), Some(true));

        // MySQL reassigned table id 85 to another table
        assert!(!filter.on_table_map(&table_map(85, "audit_log")));
        assert_eq!(filter.is_captured(85), Some(false));
    }
}
