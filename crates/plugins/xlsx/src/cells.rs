//! The cells kept from one sheet, charged to the step's budget as they are read.

use std::borrow::Borrow;
use std::collections::BTreeMap;
use std::ops::Range;

use calamine::{Data, DataRef, ExcelDateTime};
use meili_ingest_plugin_sdk::limits::{
    DOCUMENT_BYTES, DOCUMENT_JSON_BYTES, map_memory, text_memory,
};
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
    /// Memory, with their JSON, of the documents to be made of the rows inserted by
    /// [`SheetCells::insert_rows`], in this sheet and those read before it.
    pub to_build: u64,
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
            self.charge(budget, row, ref_heap_len(value))?;
            self.rows
                .entry(row)
                .or_default()
                .insert(col, Data::from(value.clone()));
        }
        Ok(())
    }

    /// Keep one cell that holds a value.
    pub fn insert(
        &mut self,
        budget: &mut DecodeBudget,
        (row, col): (u32, u32),
        value: &Data,
    ) -> Result<(), PluginError> {
        if self.reach(row, col..col + 1) {
            self.charge(budget, row, heap_len(value))?;
            self.rows.entry(row).or_default().insert(col, value.clone());
        }
        Ok(())
    }

    /// Fill each of `rows` with the values of `runs`, all the cells of these rows. Repeats
    /// cost nothing in the file, so they are refused as a whole when they, or the documents
    /// they make with the rows before them, would not fit.
    pub fn insert_rows<D: Borrow<Data>>(
        &mut self,
        budget: &mut DecodeBudget,
        rows: Range<u32>,
        runs: &[(Range<u32>, D)],
    ) -> Result<(), PluginError> {
        let (Some((first, _)), Some((last, _))) = (runs.first(), runs.last()) else {
            return Ok(());
        };
        let (cells, document) = Self::row_size(runs);
        let kept = self.kept(&rows);
        budget.check_memory(kept.saturating_mul(cells))?;
        if self.documents {
            self.to_build = self.to_build.saturating_add(kept.saturating_mul(document));
            budget.check_documents(self.to_build)?;
        }
        for row in rows {
            if !self.reach(row, first.start..last.end) {
                // The rows after it are further down still.
                break;
            }
            for (cols, value) in runs {
                let value = value.borrow();
                for col in cols.clone() {
                    self.charge(budget, row, heap_len(value))?;
                    self.rows.entry(row).or_default().insert(col, value.clone());
                }
            }
        }
        Ok(())
    }

    /// Memory of a row holding `runs`, and of the document made of it with its JSON.
    fn row_size<D: Borrow<Data>>(runs: &[(Range<u32>, D)]) -> (u64, u64) {
        let (mut fields, mut cells, mut texts) = (0, 0, 0);
        for (cols, value) in runs {
            let value = value.borrow();
            let len = text_len(value);
            fields += cols.len();
            cells += cols.len() as u64 * text_memory(heap_len(value));
            // The field's name, its value, and their copies in the content and the JSON.
            let copies = 3 * len as u64 + CELL_JSON_BYTES;
            texts += cols.len() as u64 * (text_memory(1) + text_memory(len) + copies);
        }
        let own = DOCUMENT_BYTES + DOCUMENT_JSON_BYTES + 8 * text_memory(1);
        let document = own + map_memory(fields + 1) + texts;
        (ROW_BYTES + row_nodes(fields) + cells, document)
    }

    /// How many of `rows` are kept.
    fn kept(&self, rows: &Range<u32>) -> u64 {
        let first_row = self.bounds.map_or(rows.start, |b| b.first_row);
        let keep = self.keep_rows.unwrap_or(usize::MAX);
        let kept = keep.saturating_sub(rows.start.saturating_sub(first_row) as usize);
        kept.min(rows.len()) as u64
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

    /// Count one more cell of `row`, whose value has `text` bytes on the heap.
    fn charge(&self, budget: &mut DecodeBudget, row: u32, text: usize) -> Result<(), PluginError> {
        let cells = self.rows.get(&row).map_or(0, BTreeMap::len);
        let row = if cells == 0 { ROW_BYTES } else { 0 };
        budget.hold(row + row_nodes(cells + 1) - row_nodes(cells) + text_memory(text))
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

/// About what a cell adds to the JSON of its document beside its text: the punctuation, a
/// short name, and the spaces of the content.
pub(crate) const CELL_JSON_BYTES: u64 = 10;

/// Memory of one row in the map of rows, whose nodes are about two thirds full.
const ROW_BYTES: u64 = 11 * (size_of::<u32>() + size_of::<BTreeMap<u32, Data>>()) as u64 / 7 + 8;

/// Memory of the nodes holding the `cells` cells of a row, filled as in [`map_memory`].
fn row_nodes(cells: usize) -> u64 {
    const LEAF: u64 = 11 * (size_of::<u32>() + size_of::<Data>()) as u64 + 24;
    match cells as u64 {
        0 => 0,
        n if n <= 11 => LEAF,
        n => {
            let leaves = 1 + (n - 11).div_ceil(7);
            leaves * LEAF + leaves.div_ceil(7) * (LEAF + 96)
        }
    }
}

/// Memory of a row, as it was counted.
pub(crate) fn row_memory(cells: &BTreeMap<u32, Data>) -> u64 {
    let texts = cells.values().map(|value| text_memory(heap_len(value)));
    ROW_BYTES + row_nodes(cells.len()) + texts.sum::<u64>()
}

/// Bytes of text a cell keeps on the heap.
fn ref_heap_len(value: &DataRef<'_>) -> usize {
    match value {
        DataRef::String(s) | DataRef::DateTimeIso(s) | DataRef::DurationIso(s) => s.len(),
        DataRef::SharedString(s) => s.len(),
        _ => 0,
    }
}

/// [`ref_heap_len`] of an owned value.
fn heap_len(value: &Data) -> usize {
    match value {
        Data::String(s) | Data::DateTimeIso(s) | Data::DurationIso(s) => s.len(),
        _ => 0,
    }
}

/// Bytes of heap text a value takes once it is JSON.
pub(crate) fn text_len(value: &Data) -> usize {
    match value {
        Data::DateTime(dt) => date_text_len(dt),
        _ => heap_len(value),
    }
}

fn date_text_len(dt: &ExcelDateTime) -> usize {
    // A serial number that is no date is written out in full: up to 300 digits.
    match dt.as_datetime() {
        Some(_) => "+262142-12-31T23:59:59".len(),
        None => dt.to_string().len(),
    }
}
