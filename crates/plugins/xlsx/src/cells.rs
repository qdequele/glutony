//! The cells kept from one sheet, charged to the step's budget as they are read.

use std::borrow::Borrow;
use std::collections::BTreeMap;
use std::ops::Range;

use calamine::{Data, DataRef, ExcelDateTime};
use meili_ingest_plugin_sdk::limits::{DOCUMENT_BYTES, NODE_BYTES};
use meili_ingest_plugin_sdk::{DecodeBudget, PluginError};

/// Most rows a sheet holds, in every format read here.
pub(crate) const MAX_ROWS: u32 = 1_048_576;
/// Most columns a sheet holds, in every format read here.
pub(crate) const MAX_COLS: u32 = 16_384;

/// The non-empty cells of one sheet, keyed by absolute (0-based) row, then column.
///
/// calamine's `worksheet_range` builds a dense grid spanning the outermost cells, so
/// a few-KB file with a value in `A1` and another in `XFD1048576` asks for ~1.7e10
/// cells (hundreds of GB), and a single stray value on the last row of a 30-column
/// sheet for ~1 GB. Keeping only the cells that exist makes memory proportional to
/// the sheet's content. Rows and column indices keep the dense range's conventions:
/// the first row is the first row holding a cell, and columns are counted from the
/// leftmost column holding a cell.
///
/// A cell can still cost far more than its bytes in the file (a shared string is
/// stored once and referenced from any number of cells), so every cell is charged to
/// the [`DecodeBudget`] before it is copied, and rows past `keep_rows` are not copied.
#[derive(Debug, Default)]
pub(crate) struct SheetCells {
    pub rows: BTreeMap<u32, BTreeMap<u32, Data>>,
    /// Rows and columns holding a cell, kept or not.
    bounds: Option<Bounds>,
    /// Rows kept, counted from the first row holding a cell. All when `None`.
    keep_rows: Option<usize>,
    /// Whether each row becomes a document.
    documents: bool,
}

#[derive(Debug, Clone, Copy)]
struct Bounds {
    first_row: u32,
    first_col: u32,
    last_col: u32,
}

impl SheetCells {
    /// An empty sheet that keeps the first `keep_rows` rows (all when `None`), to make a
    /// document of each when `documents` is set.
    pub fn keeping(keep_rows: Option<usize>, documents: bool) -> Self {
        Self {
            keep_rows,
            documents,
            ..Self::default()
        }
    }

    /// Keep a streamed cell unless it is empty (a styled cell with no value): the same
    /// cells `worksheet_range` keeps.
    pub fn push(
        &mut self,
        budget: &mut DecodeBudget,
        sheet: &str,
        (row, col): (u32, u32),
        value: &DataRef<'_>,
    ) -> Result<(), PluginError> {
        if matches!(value, DataRef::Empty) {
            return Ok(());
        }
        // calamine does not bound the columns of an `.xlsb` cell, and one name is made
        // for every column up to the last.
        if row >= MAX_ROWS || col >= MAX_COLS {
            return Err(PluginError::InvalidInput(format!(
                "{}: sheet {sheet:?} has a cell in row {}, column {}, past the last one a \
                 spreadsheet can hold ({MAX_ROWS} rows, {MAX_COLS} columns); save the file \
                 again from a spreadsheet application",
                crate::NAME,
                u64::from(row) + 1,
                u64::from(col) + 1,
            )));
        }
        if self.reach(row, col..col + 1) {
            self.charge_row(budget, row)?;
            budget.add_bytes(NODE_BYTES + ref_text_len(value))?;
            self.rows
                .entry(row)
                .or_default()
                .insert(col, Data::from(value.clone()));
        }
        Ok(())
    }

    /// Fill each of `rows` with the values of `runs`. Repeats cost nothing in the file, so
    /// they are refused as a whole when the documents they make would not fit.
    pub fn insert_rows<D: Borrow<Data>>(
        &mut self,
        budget: &mut DecodeBudget,
        rows: Range<u32>,
        runs: &[(Range<u32>, D)],
    ) -> Result<(), PluginError> {
        let (Some((first, _)), Some((last, _))) = (runs.first(), runs.last()) else {
            return Ok(());
        };
        if self.documents {
            budget.check_bytes(self.documents_size(&rows, runs))?;
        }
        for row in rows {
            if !self.reach(row, first.start..last.end) {
                // The rows after it are further down still.
                break;
            }
            self.charge_row(budget, row)?;
            for (cols, value) in runs {
                let value = value.borrow();
                let size = NODE_BYTES + text_len(value);
                for col in cols.clone() {
                    budget.add_bytes(size)?;
                    self.rows.entry(row).or_default().insert(col, value.clone());
                }
            }
        }
        Ok(())
    }

    /// What the documents of `rows` take, in the budget's measure: half their memory. 0
    /// when nothing is repeated, for the budget then counts each cell of the file.
    fn documents_size<D: Borrow<Data>>(&self, rows: &Range<u32>, runs: &[(Range<u32>, D)]) -> u64 {
        if rows.len() < 2 && runs.iter().all(|(cols, _)| cols.len() < 2) {
            return 0;
        }
        let first_row = self.bounds.map_or(rows.start, |b| b.first_row);
        let keep = self.keep_rows.unwrap_or(usize::MAX);
        let kept = keep.saturating_sub(rows.start.saturating_sub(first_row) as usize);
        let kept = kept.min(rows.len()) as u64;
        let (mut fields, mut texts) = (0, 0);
        for (cols, value) in runs {
            let len = text_len(value.borrow());
            fields += cols.len() as u64;
            // The field's name, its value, and its copy in the content.
            texts += cols.len() as u64 * (block(1) + block(len) + len + 1);
        }
        let document = document_memory(fields) + 8 * block(1) + texts;
        kept.saturating_mul(document) / 2
    }

    /// Record that `row` holds cells in `cols`, and tell whether the row is kept.
    fn reach(&mut self, row: u32, cols: Range<u32>) -> bool {
        let last_col = cols.end - 1;
        let bounds = self.bounds.get_or_insert(Bounds {
            first_row: row,
            first_col: cols.start,
            last_col,
        });
        bounds.first_row = bounds.first_row.min(row);
        bounds.first_col = bounds.first_col.min(cols.start);
        bounds.last_col = bounds.last_col.max(last_col);
        // The first row can only move up, which puts `row` further from it.
        let index = (row - bounds.first_row) as usize;
        self.keep_rows.is_none_or(|keep| index < keep)
    }

    /// A row costs a map node now, then a document: about the same size.
    fn charge_row(&self, budget: &mut DecodeBudget, row: u32) -> Result<(), PluginError> {
        if self.rows.contains_key(&row) {
            return Ok(());
        }
        budget.add_bytes(DOCUMENT_BYTES)
    }

    /// Number of columns between the leftmost and rightmost cells, both included.
    pub fn width(&self) -> usize {
        self.bounds
            .map_or(0, |b| (b.last_col - b.first_col) as usize + 1)
    }

    /// Absolute index of the first row holding a cell.
    pub fn first_row(&self) -> u32 {
        self.bounds.map_or(0, |b| b.first_row)
    }

    /// Absolute index of the leftmost column holding a cell.
    pub fn first_col(&self) -> u32 {
        self.bounds.map_or(0, |b| b.first_col)
    }
}

/// Memory a text of `len` bytes takes: the allocator hands out blocks of 16 bytes, two at
/// least, and keeps 8 for itself.
pub(crate) fn block(len: u64) -> u64 {
    match len {
        0 => 0,
        _ => (len + 8).next_multiple_of(16).max(32),
    }
}

/// Memory a document with `fields` fields takes besides its texts. The map of its fields
/// is made of nodes with room for 11, all allocated at once, of which half may be used.
pub(crate) fn document_memory(fields: u64) -> u64 {
    const NODE: u64 = 11 * (size_of::<String>() + size_of::<serde_json::Value>()) as u64 + 32;
    DOCUMENT_BYTES + NODE.max(fields * NODE.div_ceil(6))
}

/// Bytes of heap text a value takes once it is JSON.
fn ref_text_len(value: &DataRef<'_>) -> u64 {
    match value {
        DataRef::String(s) | DataRef::DateTimeIso(s) | DataRef::DurationIso(s) => s.len() as u64,
        DataRef::SharedString(s) => s.len() as u64,
        DataRef::DateTime(dt) => date_text_len(dt),
        _ => 0,
    }
}

/// [`ref_text_len`] of an owned value.
pub(crate) fn text_len(value: &Data) -> u64 {
    match value {
        Data::String(s) | Data::DateTimeIso(s) | Data::DurationIso(s) => s.len() as u64,
        Data::DateTime(dt) => date_text_len(dt),
        _ => 0,
    }
}

fn date_text_len(dt: &ExcelDateTime) -> u64 {
    // A serial number that is no date is written out in full: up to 300 digits.
    match dt.as_datetime() {
        Some(_) => "+262142-12-31T23:59:59".len() as u64,
        None => dt.to_string().len() as u64,
    }
}
