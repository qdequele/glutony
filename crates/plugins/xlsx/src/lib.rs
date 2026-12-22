//! # `xlsx_extractor`
//!
//! Built-in meili-ingest plugin that reads spreadsheets (`.xlsx`, `.xlsm`, `.xlsb`,
//! `.xls`, `.ods`) with [`calamine`](https://crates.io/crates/calamine).
//!
//! * `mode: "row"` (default) → one [`Document`] per data row. The first row of each
//!   sheet is used as headers (`has_headers: true`), each cell becomes
//!   `fields[header]` with its natural JSON type (`col_<n>` without a header; a
//!   repeated header gets a `_2`, `_3`, … suffix), `content` is the non-empty cell
//!   texts joined by a space, `fields._row` is the 1-based row number,
//!   `_meta.section` is the sheet name and `_meta.page` the 1-based sheet index.
//!   Id: `<filename_stem>_<sheet>_r<row>`.
//! * `mode: "sheet"` → one document per sheet with tab-separated content.
//!
//! `sheets` restricts extraction to the named sheets; `max_rows` caps the rows read
//! per sheet.
//!
//! What a workbook takes once decoded is bounded by the worker's [`DecodeLimits`]
//! (`PARSER_MAX_ROWS`, `PARSER_MAX_DECODED_MB`): a few KB can repeat a long string or a
//! wide row into gigabytes, so every cell, field and line is charged before it is copied.

use std::borrow::Cow;
use std::collections::HashSet;
use std::io::Cursor;

use calamine::{Data, Reader, Sheets, Xls, Xlsb, Xlsx};
use meili_ingest_plugin_sdk::limits::{DOCUMENT_BYTES, NODE_BYTES};
use meili_ingest_plugin_sdk::prelude::*;
use meili_ingest_plugin_sdk::{DecodeBudget, DecodeLimits};
use serde::Deserialize;

mod cells;
mod held;
mod ods;
mod ooxml;
mod xls;
mod zip_budget;

use cells::{SheetCells, block, document_memory, text_len};
use held::Held;

/// Plugin name, as referenced by `steps[].plugin`.
pub const NAME: &str = "xlsx_extractor";

/// Number of rows between two heartbeats.
const HEARTBEAT_EVERY: usize = 100;

/// Number of cells between two looks at the cancellation flag.
const CANCEL_EVERY: usize = 4_096;

/// Largest decompressed size accepted for one part of a zipped workbook.
///
/// Uploads arrive from untrusted tenants and deflate reaches ratios of ~1000:1, so a
/// small workbook can expand to gigabytes ("zip bomb") and exhaust a worker. Sheet
/// and shared-strings XML of a real million-row workbook reaches a few hundred MB,
/// hence a larger limit than for `.docx` or `.pptx`.
pub const MAX_PART_BYTES: u64 = 256 * 1024 * 1024;

/// Largest total decompressed size accepted for one zipped workbook.
pub const MAX_TOTAL_BYTES: u64 = 512 * 1024 * 1024;

/// Images (`xl/media/`, `.ods` `Pictures/`) are not parsed: only the total bounds them.
fn classify_part(name: &str) -> zip_budget::Part {
    if name.starts_with("xl/media/") || name.starts_with("Pictures/") {
        zip_budget::Part::Copied
    } else {
        zip_budget::Part::Parsed
    }
}

const LIMITS: zip_budget::Limits = zip_budget::Limits {
    part: MAX_PART_BYTES,
    total: MAX_TOTAL_BYTES,
    classify: classify_part,
};

/// The spreadsheet extractor plugin. Stateless; construct with [`XlsxExtractorPlugin::new`].
#[derive(Debug, Clone, Default)]
pub struct XlsxExtractorPlugin {
    limits: DecodeLimits,
}

impl XlsxExtractorPlugin {
    /// Create the plugin.
    pub fn new() -> Self {
        Self::default()
    }

    /// Create the plugin with the worker's [`DecodeLimits`].
    pub fn with_limits(limits: DecodeLimits) -> Self {
        Self { limits }
    }
}

/// How the workbook is turned into documents.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Mode {
    /// One document per data row.
    #[default]
    Row,
    /// One document per sheet.
    Sheet,
}

/// Step configuration for [`XlsxExtractorPlugin`].
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Config {
    /// `row` (default) or `sheet`.
    mode: Mode,
    /// Treat the first row of every sheet as column headers.
    has_headers: bool,
    /// Only extract these sheets (by name). All sheets when unset.
    sheets: Option<Vec<String>>,
    /// Maximum number of data rows to read per sheet.
    max_rows: Option<usize>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            mode: Mode::Row,
            has_headers: true,
            sheets: None,
            max_rows: None,
        }
    }
}

impl Config {
    /// Whether the sheet named `name` is extracted.
    fn wants(&self, name: &str) -> bool {
        self.sheets
            .as_ref()
            .is_none_or(|wanted| wanted.iter().any(|w| w == name))
    }

    /// An empty sheet keeping the rows of the sheet named `name` that are extracted.
    fn new_sheet(&self, name: &str) -> SheetCells {
        if !self.wants(name) {
            return SheetCells::keeping(Some(0), false);
        }
        let row_mode = self.mode == Mode::Row;
        let header = usize::from(self.has_headers && row_mode);
        let keep_rows = self.max_rows.map(|max| max.saturating_add(header));
        SheetCells::keeping(keep_rows, row_mode)
    }
}

fn parse_config(value: serde_json::Value) -> Result<Config, PluginError> {
    if value.is_null() {
        return Ok(Config::default());
    }
    serde_json::from_value(value).map_err(|e| PluginError::InvalidConfig(e.to_string()))
}

/// Meilisearch-safe id derived from the blob's filename stem (a UUID when unknown).
fn base_id(blob: &Blob) -> String {
    blob.id_stem("")
}

/// Provenance metadata shared by every document produced from `blob`.
fn base_meta(blob: &Blob) -> DocumentMeta {
    DocumentMeta {
        source: blob.filename.clone(),
        filename: blob.filename.clone(),
        mime: Some(blob.mime.clone()),
        ..DocumentMeta::default()
    }
}

/// Cell → JSON. `None` for empty cells, empty strings and error cells.
fn cell_value(cell: Data) -> Option<serde_json::Value> {
    use serde_json::Value;
    match cell {
        Data::Empty | Data::Error(_) => None,
        Data::Int(i) => Some(Value::from(i)),
        Data::Float(f) => {
            // Excel stores every number as a float; keep integers as integers.
            if f.fract() == 0.0 && f.abs() < 9_007_199_254_740_992.0 {
                Some(Value::from(f as i64))
            } else {
                serde_json::Number::from_f64(f).map(Value::Number)
            }
        }
        Data::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                None
            } else if trimmed.len() == s.len() {
                Some(Value::String(s))
            } else {
                Some(Value::String(trimmed.to_owned()))
            }
        }
        Data::Bool(b) => Some(Value::Bool(b)),
        Data::DateTime(dt) => Some(Value::String(match dt.as_datetime() {
            Some(naive) => naive.format("%Y-%m-%dT%H:%M:%S").to_string(),
            None => dt.to_string(),
        })),
        Data::DateTimeIso(s) | Data::DurationIso(s) => Some(Value::String(s)),
    }
}

/// Display text of a cell value.
fn value_text(value: serde_json::Value) -> String {
    match value {
        serde_json::Value::String(s) => s,
        other => other.to_string(),
    }
}

/// Field name of every column of a sheet `width` columns wide.
///
/// A column is named after its trimmed header cell text, or `col_<n>` (1-based) when
/// the header is empty or missing. Names are unique so that no column overwrites
/// another: the first column with a given header keeps it, and a later column whose
/// name is already taken, by a repeated header or by a real header that looks like a
/// fallback (`col_3`), gets the first free `<name>_<k>` (`k` from 2). Real headers
/// are reserved before any suffix is picked, so `Notes | Notes | Notes_2` names the
/// second column `Notes_3`.
fn column_names(headers: &[String], width: usize) -> Vec<String> {
    let header = |col: usize| headers.get(col).filter(|h| !h.is_empty());
    let mut taken: HashSet<String> = (0..headers.len()).filter_map(header).cloned().collect();
    let mut first_use: HashSet<&str> = HashSet::new();
    let mut next_suffix: std::collections::HashMap<String, usize> =
        std::collections::HashMap::new();
    (0..width.max(headers.len()))
        .map(|col| {
            if let Some(h) = header(col)
                && first_use.insert(h.as_str())
            {
                return h.clone();
            }
            let base = header(col)
                .cloned()
                .unwrap_or_else(|| format!("col_{}", col + 1));
            let mut name = base.clone();
            // Resume from the last suffix tried for this base: names are never freed,
            // so every smaller one is still taken, and a row of identical headers is
            // named in linear time.
            let k = next_suffix.entry(base.clone()).or_insert(2usize);
            while taken.contains(&name) {
                name = format!("{base}_{k}");
                *k += 1;
            }
            taken.insert(name.clone());
            name
        })
        .collect()
}

fn sheet_error(name: &str, e: impl std::fmt::Display) -> PluginError {
    PluginError::NonRetryable(format!("failed to read sheet {name:?}: {e}"))
}

/// Why a workbook cannot be opened.
fn unreadable(e: impl std::fmt::Display) -> PluginError {
    PluginError::NonRetryable(format!("failed to open spreadsheet: {e}"))
}

/// Refuse a workbook that lists the same few sheets again and again.
fn shared_records() -> PluginError {
    PluginError::InvalidInput(format!(
        "{NAME}: the sheets of this workbook share the same records; save the file again \
         from a spreadsheet application"
    ))
}

/// Memory of one field besides its value: its key.
const KEY_BYTES: u64 = size_of::<String>() as u64;

/// A workbook ready to be read sheet by sheet.
enum Workbook<'a> {
    Calamine(Box<Sheets<Cursor<Cow<'a, [u8]>>>>),
    /// `.ods`: read whole by [`ods`], in sheet order.
    Ods(Vec<(String, SheetCells)>),
}

/// Open the workbook in `data`, whatever its name or MIME type says it is. The memory
/// calamine takes to hold it is taken from the step's first, and comes with it: drop it
/// after the workbook.
fn open<'a>(
    ctx: &ActivityContext,
    data: &'a [u8],
    cfg: &Config,
    budget: &mut DecodeBudget,
) -> Result<(Workbook<'a>, Held), PluginError> {
    let mut held = Held::new(ctx.memory().clone());
    if data.starts_with(xls::MAGIC) {
        let prepared = xls::prepare(data, budget)?;
        held.add(budget, prepared.grid_bytes)?;
        let workbook = Xls::new(Cursor::new(prepared.file.into())).map_err(unreadable)?;
        return Ok((Workbook::Calamine(Box::new(Sheets::Xls(workbook))), held));
    }
    // The formats in the order `open_workbook_auto` tries them.
    if let Some(mut parts) = ooxml::Parts::new(data) {
        ooxml::hold_xlsx(&mut parts, budget, &mut held, |name| cfg.wants(name))?;
        if let Ok(workbook) = Xlsx::new(Cursor::new(data.into())) {
            return Ok((Workbook::Calamine(Box::new(Sheets::Xlsx(workbook))), held));
        }
        held = Held::new(ctx.memory().clone());
        ooxml::hold_xlsb(&mut parts, budget, &mut held, |name| cfg.wants(name))?;
        let xlsb = ooxml::without_names(&mut parts, budget, &mut held)?;
        let xlsb = xlsb.map_or(Cow::Borrowed(data), Cow::Owned);
        if let Ok(workbook) = Xlsb::new(Cursor::new(xlsb)) {
            return Ok((Workbook::Calamine(Box::new(Sheets::Xlsb(workbook))), held));
        }
    }
    held = Held::new(ctx.memory().clone());
    let sheets = ods::read(ctx, data, budget, |name| cfg.new_sheet(name))?;
    Ok((Workbook::Ods(sheets), held))
}

/// Read the non-empty cells of `sheet`.
///
/// `.xlsx`/`.xlsm` and `.xlsb` sheets are streamed cell by cell, so no dense grid is
/// ever built for them. calamine has no such reader for `.xls`: it builds its grids
/// while opening the workbook (see [`xls`]), so they are read from that range.
fn read_sheet<RS: std::io::Read + std::io::Seek>(
    ctx: &ActivityContext,
    workbook: &mut Sheets<RS>,
    sheet: &str,
    mut cells: SheetCells,
    budget: &mut DecodeBudget,
) -> Result<SheetCells, PluginError> {
    // A sheet can take many seconds, more of them when most of its cells are empty.
    let mut read = 0usize;
    let mut check_cancelled = || {
        read += 1;
        if read.is_multiple_of(CANCEL_EVERY) {
            ctx.check_cancelled()?;
        }
        Ok::<_, PluginError>(())
    };
    match workbook {
        Sheets::Xlsx(xlsx) => {
            let mut reader = match xlsx.worksheet_cells_reader(sheet) {
                Ok(reader) => reader,
                // Chart sheets and other non-worksheet parts hold no cells, as with
                // `worksheet_range`.
                Err(calamine::XlsxError::NotAWorksheet(_)) => return Ok(cells),
                Err(e) => return Err(sheet_error(sheet, e)),
            };
            while let Some(cell) = reader.next_cell().map_err(|e| sheet_error(sheet, e))? {
                check_cancelled()?;
                cells.push(budget, sheet, cell.get_position(), cell.get_value())?;
            }
        }
        Sheets::Xlsb(xlsb) => {
            let mut reader = xlsb
                .worksheet_cells_reader(sheet)
                .map_err(|e| sheet_error(sheet, e))?;
            while let Some(cell) = reader.next_cell().map_err(|e| sheet_error(sheet, e))? {
                check_cancelled()?;
                cells.push(budget, sheet, cell.get_position(), cell.get_value())?;
            }
        }
        Sheets::Xls(_) | Sheets::Ods(_) => {
            let range = workbook
                .worksheet_range(sheet)
                .map_err(|e| sheet_error(sheet, e))?;
            let (row0, col0) = range.start().unwrap_or((0, 0));
            for (row, col, cell) in range.used_cells() {
                check_cancelled()?;
                let (row, col) = (row0 + row as u32, col0 + col as u32);
                cells.insert_rows(budget, row..row + 1, &[(col..col + 1, cell)])?;
            }
        }
    }
    Ok(cells)
}

/// The names of the columns, from the header row when there is one (taken out of
/// `cells`). Several copies of the header texts are made to tell them apart.
fn read_names(
    cfg: &Config,
    cells: &mut SheetCells,
    budget: &mut DecodeBudget,
) -> Result<Vec<String>, PluginError> {
    let mut headers = Vec::new();
    if cfg.has_headers
        && let Some((_, row)) = cells.rows.pop_first()
    {
        for (col, cell) in row {
            if let Some(value) = cell_value(cell) {
                let text = value_text(value);
                budget.add_bytes(3 * text.len() as u64)?;
                headers.resize((col - cells.first_col()) as usize, String::new());
                headers.push(text);
            }
        }
    }
    let width = cells.width();
    budget.add_bytes(2 * KEY_BYTES * width as u64)?;
    Ok(column_names(&headers, width))
}

/// What the documents of one sheet share.
struct SheetInfo<'a> {
    /// Id of the workbook.
    base: &'a str,
    name: &'a str,
    /// Metadata of the workbook, and the sheet's name and number.
    meta: DocumentMeta,
}

impl SheetInfo<'_> {
    /// Bytes of the id and metadata each document of the sheet copies.
    fn document_bytes(&self) -> u64 {
        // The id adds the row number, and separators, to these two names.
        let id = self.base.len() + name_id_part(self.name).len() + 24;
        let meta = &self.meta;
        let texts = [&meta.source, &meta.filename, &meta.mime, &meta.section];
        let texts: usize = texts.into_iter().flatten().map(String::len).sum();
        (id + texts) as u64
    }
}

/// How many times over the budget draws each byte it counts from the step's memory.
const POOL_FACTOR: u64 = 2;

/// The step's memory is not locked for every document.
const LEASE_STEP: u64 = 1024 * 1024;

/// Memory `doc`, a row of a sheet, really takes.
fn memory(doc: &Document) -> u64 {
    let meta = &doc.meta;
    let texts = [&meta.source, &meta.filename, &meta.mime, &meta.section];
    let texts = texts.into_iter().flatten().chain([&doc.id, &doc.content]);
    let fields = doc.fields.iter().map(|(name, value)| {
        let text = value.as_str().map_or(0, |text| block(text.len() as u64));
        block(name.len() as u64) + text
    });
    document_memory(doc.fields.len() as u64)
        + texts.map(|text| block(text.len() as u64)).sum::<u64>()
        + fields.sum::<u64>()
}

/// Fail if the documents of `cells` will not fit `budget`, before any is built next to
/// the cells: what [`extract_rows`] counts, less the texts of numbers.
fn check_documents(
    cells: &SheetCells,
    names: &[String],
    document_bytes: u64,
    budget: &DecodeBudget,
) -> Result<(), PluginError> {
    let first_col = cells.first_col();
    let mut bytes = 0;
    for row in cells.rows.values() {
        let mut fields = 0;
        for (col, cell) in row {
            // The text of a cell that makes no field is not counted either.
            let text = match cell {
                Data::Empty | Data::Error(_) => continue,
                Data::String(s) if s.trim().is_empty() => continue,
                Data::String(s) => s.trim().len(),
                _ => 0,
            };
            let name = &names[(col - first_col) as usize];
            fields += KEY_BYTES + (name.len() + text + 1) as u64;
        }
        if fields > 0 {
            bytes += document_bytes + fields;
        }
        budget.check_bytes(bytes)?;
    }
    Ok(())
}

/// Add the documents of one sheet in row mode to `docs`, freeing each row as it goes.
fn extract_rows(
    ctx: &ActivityContext,
    cfg: &Config,
    info: &SheetInfo<'_>,
    mut cells: SheetCells,
    budget: &mut DecodeBudget,
    docs: &mut Vec<Document>,
) -> Result<(), PluginError> {
    let first_row = cells.first_row() as usize;
    let first_col = cells.first_col();
    let names = read_names(cfg, &mut cells, budget)?;
    let header_offset = usize::from(cfg.has_headers);
    let sheet_id = name_id_part(info.name);
    let row_field = KEY_BYTES + "_row".len() as u64 + NODE_BYTES;
    let document_bytes = info.document_bytes() + row_field;

    check_documents(&cells, &names, document_bytes, budget)?;
    // Memory the documents take past what the budget draws from the step's.
    let mut uncounted = 0;
    // Growing by doubling would hold up to three times the documents.
    docs.reserve(cells.rows.len());
    for (read, (row, row_cells)) in cells.rows.into_iter().enumerate() {
        ctx.check_cancelled()?;
        // Blank rows hold no cells but still count towards `max_rows`.
        let i = row as usize - first_row - header_offset;
        if cfg.max_rows.is_some_and(|max| i >= max) {
            break;
        }
        let row_number = row as usize + 1;
        if read > 0 && read.is_multiple_of(HEARTBEAT_EVERY) {
            ctx.heartbeat(format!("{} row {row_number}", info.name));
        }
        let mut fields = serde_json::Map::new();
        let mut content = String::new();
        let before = budget.bytes();
        let mut cell_bytes = DOCUMENT_BYTES;
        for (col, cell) in row_cells {
            cell_bytes += NODE_BYTES + text_len(&cell);
            let Some(value) = cell_value(cell) else {
                continue;
            };
            let name = &names[(col - first_col) as usize];
            let number;
            let text = match &value {
                serde_json::Value::String(s) => s.as_str(),
                other => {
                    number = other.to_string();
                    number.as_str()
                }
            };
            // The value was charged when its cell was read.
            budget.add_bytes(KEY_BYTES + (name.len() + text.len() + 1) as u64)?;
            if !fields.is_empty() {
                content.push(' ');
            }
            content.push_str(text);
            fields.insert(name.clone(), value);
        }
        if fields.is_empty() {
            continue;
        }
        budget.add_rows(1)?;
        budget.add_bytes(document_bytes)?;
        content.shrink_to_fit();
        fields.insert("_row".into(), serde_json::Value::from(row_number));
        let mut doc = Document::with_id(format!("{}_{sheet_id}_r{row_number}", info.base), content);
        doc.fields = fields;
        doc.meta = info.meta.clone();
        let counted = POOL_FACTOR * (budget.bytes() - before + cell_bytes);
        uncounted += memory(&doc).saturating_sub(counted);
        if uncounted >= LEASE_STEP {
            ctx.memory().grow_blocking(uncounted)?;
            uncounted = 0;
        }
        docs.push(doc);
    }
    Ok(())
}

/// Build the single document for one sheet in sheet mode.
fn extract_sheet(
    ctx: &ActivityContext,
    cfg: &Config,
    info: &SheetInfo<'_>,
    cells: SheetCells,
    budget: &mut DecodeBudget,
) -> Result<Option<Document>, PluginError> {
    let first_row = cells.first_row() as usize;
    let first_col = cells.first_col();
    let mut content = String::new();
    let mut lines = 0usize;
    for (read, (row, row_cells)) in cells.rows.into_iter().enumerate() {
        ctx.check_cancelled()?;
        // Blank rows hold no cells but still count towards `max_rows`.
        let i = row as usize - first_row;
        if cfg.max_rows.is_some_and(|max| i >= max) {
            break;
        }
        if read > 0 && read.is_multiple_of(HEARTBEAT_EVERY) {
            ctx.heartbeat(format!("{} row {i}", info.name));
        }
        // Gaps become empty cells; rows shorter than the sheet have no dangling tabs.
        let mut line_col = None;
        for (col, cell) in row_cells {
            let text = cell_value(cell).map(value_text).unwrap_or_default();
            if text.is_empty() {
                continue;
            }
            let tabs = col - line_col.unwrap_or(first_col);
            // One stray cell in the last column takes 16 KB of tabs.
            budget.add_bytes(u64::from(tabs) + text.len() as u64 + 1)?;
            if line_col.is_none() {
                if lines > 0 {
                    content.push('\n');
                }
                lines += 1;
            }
            content.extend(std::iter::repeat_n('\t', tabs as usize));
            content.push_str(&text);
            line_col = Some(col);
        }
    }
    if lines == 0 {
        return Ok(None);
    }
    budget.add_rows(1)?;
    let sheet_id = name_id_part(info.name);
    let mut doc = Document::with_id(format!("{}_{sheet_id}", info.base), content);
    doc.title = Some(info.name.to_owned());
    doc.fields
        .insert("_rows".into(), serde_json::Value::from(lines));
    doc.meta = info.meta.clone();
    Ok(Some(doc))
}

/// Whole synchronous extraction: open the workbook, read the selected sheets, build
/// the documents. Runs inside [`run_blocking`] because zip inflation and sheet XML
/// parsing are CPU-bound, and the budget may wait for memory other steps hold.
fn extract(
    ctx: &ActivityContext,
    blob: Blob,
    cfg: &Config,
    limits: DecodeLimits,
) -> Result<Vec<Document>, PluginError> {
    let base = base_id(&blob);
    let meta = base_meta(&blob);
    let mut budget = DecodeBudget::new(limits, NAME).with_memory(ctx.memory().clone());

    // `.xls` is not a zip and passes through: `open` bounds it.
    zip_budget::check(&blob.data, "spreadsheet", &LIMITS)?;
    let (mut workbook, held) = open(ctx, &blob.data, cfg, &mut budget)?;
    let names: Vec<String> = match &workbook {
        Workbook::Calamine(workbook) => workbook.sheet_names(),
        Workbook::Ods(sheets) => sheets.iter().map(|(name, _)| name.clone()).collect(),
    };

    let mut docs = Vec::new();
    for (sheet_index, sheet) in names.iter().enumerate() {
        ctx.check_cancelled()?;
        if !cfg.wants(sheet) {
            continue;
        }
        let cells = match &mut workbook {
            Workbook::Calamine(workbook) => {
                read_sheet(ctx, workbook, sheet, cfg.new_sheet(sheet), &mut budget)?
            }
            Workbook::Ods(sheets) => std::mem::take(&mut sheets[sheet_index].1),
        };
        let info = SheetInfo {
            base: &base,
            name: sheet,
            meta: DocumentMeta {
                section: Some(sheet.clone()),
                page: u32::try_from(sheet_index + 1).ok(),
                ..meta.clone()
            },
        };
        match cfg.mode {
            Mode::Row => extract_rows(ctx, cfg, &info, cells, &mut budget, &mut docs)?,
            Mode::Sheet => docs.extend(extract_sheet(ctx, cfg, &info, cells, &mut budget)?),
        }
        ctx.heartbeat(format!("sheet {sheet} done"));
    }
    drop(workbook);
    drop(held);
    Ok(docs)
}

#[async_trait]
impl Plugin for XlsxExtractorPlugin {
    fn manifest(&self) -> PluginManifest {
        PluginManifest::new(NAME, env!("CARGO_PKG_VERSION"))
            .description(
                "Extracts spreadsheets (xlsx, xlsm, xlsb, xls, ods): one document per row \
                 with header-named fields, or one document per sheet.",
            )
            .accepts([InputKind::Bytes])
            .produces(OutputKind::Documents)
            .content_types([
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                "application/vnd.ms-excel",
                "application/vnd.ms-excel.sheet.macroEnabled.12",
                "application/vnd.ms-excel.sheet.binary.macroEnabled.12",
                "application/vnd.oasis.opendocument.spreadsheet",
            ])
            .config_schema(serde_json::json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "mode": {
                        "type": "string",
                        "enum": ["row", "sheet"],
                        "default": "row",
                        "description": "`row`: one document per data row; `sheet`: one document per sheet."
                    },
                    "has_headers": {
                        "type": "boolean",
                        "default": true,
                        "description": "Use the first row of each sheet as field names (row mode)."
                    },
                    "sheets": {
                        "type": ["array", "null"],
                        "items": {"type": "string"},
                        "default": null,
                        "description": "Only extract these sheet names."
                    },
                    "max_rows": {
                        "type": ["integer", "null"],
                        "minimum": 0,
                        "default": null,
                        "description": "Maximum number of rows to read per sheet."
                    }
                }
            }))
    }

    async fn execute(
        &self,
        ctx: &ActivityContext,
        input: PluginInput,
        config: serde_json::Value,
    ) -> Result<PluginOutput, PluginError> {
        let cfg = parse_config(config)?;
        let blob = input.into_bytes()?;

        let limits = self.limits;
        let ctx = ctx.clone();
        let docs = run_blocking(move || extract(&ctx, blob, &cfg, limits)).await??;

        tracing::debug!(
            plugin = NAME,
            documents = docs.len(),
            "extracted spreadsheet"
        );
        Ok(PluginOutput::Documents(docs))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_xlsxwriter::Workbook;

    const XLSX_MIME: &str = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet";

    /// Two sheets: `People` (name/age/active + a blank row) and `Notes` (single column).
    fn make_xlsx() -> Vec<u8> {
        let mut wb = Workbook::new();
        let ws = wb.add_worksheet();
        ws.set_name("People").unwrap();
        ws.write_string(0, 0, "name").unwrap();
        ws.write_string(0, 1, "age").unwrap();
        ws.write_string(0, 2, "active").unwrap();
        ws.write_string(0, 3, "score").unwrap();
        ws.write_string(1, 0, "Alice").unwrap();
        ws.write_number(1, 1, 30).unwrap();
        ws.write_boolean(1, 2, true).unwrap();
        ws.write_number(1, 3, 4.5).unwrap();
        // row 3 (index 2) intentionally blank
        ws.write_string(3, 0, "Bob").unwrap();
        ws.write_number(3, 1, 41).unwrap();
        ws.write_boolean(3, 2, false).unwrap();
        let ws2 = wb.add_worksheet();
        ws2.set_name("Notes").unwrap();
        ws2.write_string(0, 0, "note").unwrap();
        ws2.write_string(1, 0, "hello world").unwrap();
        wb.save_to_buffer().unwrap()
    }

    fn input(bytes: Vec<u8>) -> PluginInput {
        PluginInput::Bytes(Blob::new(
            bytes,
            XLSX_MIME,
            Some("data/Team Roster.xlsx".into()),
        ))
    }

    #[test]
    fn a_row_of_one_repeated_header_is_named_in_linear_time() {
        // The widest sheet a spreadsheet format allows, every header the same.
        let headers = vec!["n".to_string(); 16_384];
        let started = std::time::Instant::now();
        let names = column_names(&headers, headers.len());
        assert!(started.elapsed() < std::time::Duration::from_secs(2));
        assert_eq!(names[0], "n");
        assert_eq!(names[1], "n_2");
        assert_eq!(names[16_383], "n_16384");
        let unique: HashSet<&String> = names.iter().collect();
        assert_eq!(unique.len(), names.len());
    }

    #[test]
    fn a_cancelled_step_stops_inside_a_sheet() {
        let mut wb = Workbook::new();
        let ws = wb.add_worksheet();
        for row in 0..CANCEL_EVERY as u32 {
            ws.write_number(row, 0, 1).unwrap();
        }
        let bytes = wb.save_to_buffer().unwrap();
        let ctx = ActivityContext::noop();
        let mut budget = DecodeBudget::new(DecodeLimits::default(), NAME);
        let cfg = Config::default();
        let (workbook, _held) = open(&ctx, &bytes, &cfg, &mut budget).unwrap();
        let super::Workbook::Calamine(mut workbook) = workbook else {
            panic!("an .xlsx is read by calamine");
        };
        let mut read = || {
            let cells = cfg.new_sheet("Sheet1");
            read_sheet(&ctx, &mut workbook, "Sheet1", cells, &mut budget)
        };
        assert_eq!(read().unwrap().rows.len(), CANCEL_EVERY);
        ctx.cancellation_flag()
            .store(true, std::sync::atomic::Ordering::Relaxed);
        assert!(matches!(read(), Err(PluginError::Cancelled)));
    }

    #[test]
    fn manifest_is_well_formed() {
        let m = XlsxExtractorPlugin::new().manifest();
        assert_eq!(m.name, NAME);
        assert!(m.accepts_kind(InputKind::Bytes));
        assert_eq!(m.produces, OutputKind::Documents);
        assert!(m.content_types.iter().any(|c| c == XLSX_MIME));
        for key in ["mode", "has_headers", "sheets", "max_rows"] {
            assert!(
                m.config_schema["properties"][key].is_object(),
                "missing {key}"
            );
        }
    }

    #[tokio::test]
    async fn row_mode_produces_one_document_per_row() {
        let out = XlsxExtractorPlugin::new()
            .execute(
                &ActivityContext::noop(),
                input(make_xlsx()),
                serde_json::json!({}),
            )
            .await
            .unwrap();
        let docs = out.into_documents().unwrap();
        assert_eq!(docs.len(), 3, "{docs:#?}");

        let alice = &docs[0];
        assert_eq!(alice.id, "data_Team_Roster_People_r2");
        assert_eq!(alice.fields["name"], "Alice");
        assert_eq!(alice.fields["age"], 30);
        assert_eq!(alice.fields["active"], true);
        assert_eq!(alice.fields["score"], 4.5);
        assert_eq!(alice.fields["_row"], 2);
        assert_eq!(alice.content, "Alice 30 true 4.5");
        assert_eq!(alice.meta.section.as_deref(), Some("People"));
        assert_eq!(alice.meta.page, Some(1));
        assert_eq!(
            alice.meta.filename.as_deref(),
            Some("data/Team Roster.xlsx")
        );
        assert_eq!(alice.meta.mime.as_deref(), Some(XLSX_MIME));

        let bob = &docs[1];
        assert_eq!(bob.id, "data_Team_Roster_People_r4");
        assert_eq!(bob.fields["_row"], 4);
        assert!(!bob.fields.contains_key("score"), "empty cells are skipped");

        let note = &docs[2];
        assert_eq!(note.id, "data_Team_Roster_Notes_r2");
        assert_eq!(note.fields["note"], "hello world");
        assert_eq!(note.meta.page, Some(2));
    }

    #[tokio::test]
    async fn sheets_with_non_ascii_names_get_distinct_ids() {
        let mut wb = Workbook::new();
        for name in ["売上", "在庫"] {
            let ws = wb.add_worksheet();
            ws.set_name(name).unwrap();
            ws.write_string(0, 0, "item").unwrap();
            ws.write_string(1, 0, name).unwrap();
        }
        let bytes = wb.save_to_buffer().unwrap();
        for mode in ["row", "sheet"] {
            let docs = XlsxExtractorPlugin::new()
                .execute(
                    &ActivityContext::noop(),
                    input(bytes.clone()),
                    serde_json::json!({ "mode": mode }),
                )
                .await
                .unwrap()
                .into_documents()
                .unwrap();
            assert_eq!(docs.len(), 2, "{mode}");
            assert_ne!(docs[0].id, docs[1].id, "{mode}");
            let tag = origin_tag("売上");
            assert!(docs[0].id.contains(&tag), "{mode}: {}", docs[0].id);
        }
    }

    #[tokio::test]
    async fn sheet_mode_filters_and_limits() {
        let plugin = XlsxExtractorPlugin::new();
        let ctx = ActivityContext::noop();

        let out = plugin
            .execute(
                &ctx,
                input(make_xlsx()),
                serde_json::json!({"mode": "sheet"}),
            )
            .await
            .unwrap();
        let docs = out.into_documents().unwrap();
        assert_eq!(docs.len(), 2);
        assert_eq!(docs[0].id, "data_Team_Roster_People");
        assert_eq!(docs[0].title.as_deref(), Some("People"));
        assert_eq!(
            docs[0].content,
            "name\tage\tactive\tscore\nAlice\t30\ttrue\t4.5\nBob\t41\tfalse"
        );
        assert_eq!(docs[0].fields["_rows"], 3);
        assert_eq!(docs[1].content, "note\nhello world");

        let out = plugin
            .execute(
                &ctx,
                input(make_xlsx()),
                serde_json::json!({"sheets": ["Notes"]}),
            )
            .await
            .unwrap();
        let docs = out.into_documents().unwrap();
        assert_eq!(docs.len(), 1);
        assert_eq!(docs[0].meta.section.as_deref(), Some("Notes"));

        let out = plugin
            .execute(&ctx, input(make_xlsx()), serde_json::json!({"max_rows": 1}))
            .await
            .unwrap();
        let docs = out.into_documents().unwrap();
        assert_eq!(
            docs.iter().map(|d| d.id.as_str()).collect::<Vec<_>>(),
            vec!["data_Team_Roster_People_r2", "data_Team_Roster_Notes_r2"]
        );

        let out = plugin
            .execute(
                &ctx,
                input(make_xlsx()),
                serde_json::json!({"has_headers": false, "sheets": ["Notes"]}),
            )
            .await
            .unwrap();
        let docs = out.into_documents().unwrap();
        assert_eq!(docs.len(), 2);
        assert_eq!(docs[0].fields["col_1"], "note");
        assert_eq!(docs[0].fields["_row"], 1);
    }

    /// The sheet parse runs off the async runtime: on a single-threaded runtime a
    /// sibling task keeps getting polled while a large sheet is being read.
    #[tokio::test(flavor = "current_thread")]
    async fn sheet_parsing_does_not_block_the_runtime() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
        use std::time::Instant;

        let mut wb = Workbook::new();
        let ws = wb.add_worksheet();
        for col in 0..4u16 {
            ws.write_string(0, col, format!("h{col}")).unwrap();
        }
        for row in 1..4_000u32 {
            for col in 0..4u16 {
                ws.write_number(row, col, f64::from(row) + f64::from(col))
                    .unwrap();
            }
        }
        let bytes = wb.save_to_buffer().unwrap();

        let done = Arc::new(AtomicBool::new(false));
        let max_gap_us = Arc::new(AtomicU64::new(0));
        let ticker = tokio::spawn({
            let done = done.clone();
            let max_gap_us = max_gap_us.clone();
            async move {
                let mut last = Instant::now();
                while !done.load(Ordering::Relaxed) {
                    tokio::task::yield_now().await;
                    let now = Instant::now();
                    let gap = now.duration_since(last).as_micros() as u64;
                    max_gap_us.fetch_max(gap, Ordering::Relaxed);
                    last = now;
                }
            }
        });
        tokio::task::yield_now().await;

        let started = Instant::now();
        let out = XlsxExtractorPlugin::new()
            .execute(
                &ActivityContext::noop(),
                input(bytes),
                serde_json::json!({}),
            )
            .await
            .unwrap();
        let total_us = started.elapsed().as_micros() as u64;
        done.store(true, Ordering::Relaxed);
        ticker.await.unwrap();

        assert_eq!(out.into_documents().unwrap().len(), 3_999);
        let max_gap_us = max_gap_us.load(Ordering::Relaxed);
        assert!(
            max_gap_us * 4 < total_us,
            "the runtime was blocked for {max_gap_us} us of a {total_us} us extraction"
        );
    }

    #[tokio::test]
    async fn repeated_headers_get_distinct_field_names() {
        let mut wb = Workbook::new();
        let ws = wb.add_worksheet();
        // Name | Notes | Notes | Notes_2 | (empty) | col_5
        for (col, header) in [(0, "Name"), (1, "Notes"), (2, "Notes"), (3, "Notes_2")] {
            ws.write_string(0, col, header).unwrap();
        }
        ws.write_string(0, 5, "col_5").unwrap();
        for (col, value) in [
            "Ada", "first", "second", "third", "fourth", "fifth", "sixth",
        ]
        .into_iter()
        .enumerate()
        {
            ws.write_string(1, col as u16, value).unwrap();
        }
        let bytes = wb.save_to_buffer().unwrap();

        let out = XlsxExtractorPlugin::new()
            .execute(
                &ActivityContext::noop(),
                input(bytes),
                serde_json::json!({}),
            )
            .await
            .unwrap();
        let docs = out.into_documents().unwrap();
        assert_eq!(docs.len(), 1, "{docs:#?}");
        let fields = &docs[0].fields;
        assert_eq!(fields["Name"], "Ada");
        assert_eq!(fields["Notes"], "first");
        assert_eq!(fields["Notes_3"], "second");
        assert_eq!(fields["Notes_2"], "third");
        assert_eq!(fields["col_5_2"], "fourth");
        assert_eq!(fields["col_5"], "fifth");
        // Wider than the header row: the fallback name is free here.
        assert_eq!(fields["col_7"], "sixth");
        assert_eq!(fields.len(), 8, "{fields:#?}");
    }

    /// A zipped workbook whose extra part declares more than [`MAX_PART_BYTES`] is
    /// refused before calamine opens it. (The declared size is forged on a small part
    /// so the fixture stays cheap; `zip_budget` tests cover parts that really inflate
    /// past the limit, with or without an honest header.)
    #[tokio::test]
    async fn rejects_a_zip_bomb_instead_of_decompressing_it() {
        use std::io::Write;
        let mut source = zip::ZipArchive::new(Cursor::new(make_xlsx())).unwrap();
        let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
        for i in 0..source.len() {
            writer.raw_copy_file(source.by_index(i).unwrap()).unwrap();
        }
        writer
            .start_file("xl/bomb.xml", zip::write::SimpleFileOptions::default())
            .unwrap();
        writer.write_all(b"<bomb/>").unwrap();
        let mut bytes = writer.finish().unwrap().into_inner();

        // Rewrite the uncompressed size of `xl/bomb.xml` in its local header and its
        // central directory entry.
        let declared = u32::try_from(MAX_PART_BYTES + 1).unwrap().to_le_bytes();
        let mut patched = 0;
        for at in 0..bytes.len() - 4 {
            let (offset, name_at) = match &bytes[at..at + 4] {
                [0x50, 0x4b, 0x03, 0x04] => (22, 30),
                [0x50, 0x4b, 0x01, 0x02] => (24, 46),
                _ => continue,
            };
            if bytes[at + name_at..].starts_with(b"xl/bomb.xml") {
                bytes[at + offset..at + offset + 4].copy_from_slice(&declared);
                patched += 1;
            }
        }
        assert_eq!(patched, 2);

        let err = XlsxExtractorPlugin::new()
            .execute(
                &ActivityContext::noop(),
                input(bytes),
                serde_json::json!({}),
            )
            .await
            .expect_err("a zip bomb must be rejected");
        match err {
            PluginError::NonRetryable(m) => assert!(
                m.contains("xl/bomb.xml") && m.contains("zip bomb"),
                "unexpected message: {m}"
            ),
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[tokio::test]
    async fn invalid_config_is_rejected() {
        let err = XlsxExtractorPlugin::new()
            .execute(
                &ActivityContext::noop(),
                input(make_xlsx()),
                serde_json::json!({"mode": "column"}),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::InvalidConfig(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn wrong_input_kind_is_invalid_input() {
        let err = XlsxExtractorPlugin::new()
            .execute(
                &ActivityContext::noop(),
                PluginInput::Empty,
                serde_json::json!({}),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::InvalidInput(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn corrupt_workbook_is_non_retryable() {
        let err = XlsxExtractorPlugin::new()
            .execute(
                &ActivityContext::noop(),
                input(b"definitely not a spreadsheet".to_vec()),
                serde_json::json!({}),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::NonRetryable(_)), "got {err:?}");
    }
}
