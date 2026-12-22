//! Small workbooks that decode to far more than their size: refused by the worker's
//! limits before the memory is allocated, whatever the format. Regular workbooks of the
//! same formats still read.
//!
//! This binary installs a counting global allocator so it can assert on the peak
//! memory an extraction needs. Limits are small, so that nothing here allocates much
//! even when a check is missing.

use std::alloc::{GlobalAlloc, Layout, System};
use std::io::{Cursor, Write};
use std::sync::atomic::{AtomicUsize, Ordering};

use meili_ingest_plugin_sdk::prelude::*;
use meili_ingest_plugin_sdk::{DecodeLimits, MemoryPool};
use meili_ingest_plugin_xlsx::XlsxExtractorPlugin;
use rust_xlsxwriter::Workbook;
use serde_json::json;

struct Counting;

/// What glibc's allocator, the one workers run on, takes for a layout.
fn block(layout: Layout) -> usize {
    (layout.size() + 8).next_multiple_of(16).max(32)
}

static CURRENT: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            let now = CURRENT.fetch_add(block(layout), Ordering::Relaxed) + block(layout);
            PEAK.fetch_max(now, Ordering::Relaxed);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        CURRENT.fetch_sub(block(layout), Ordering::Relaxed);
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

/// Tests in this binary share the allocator counters: each holds this from its start,
/// so that building its workbook does not count in another's peak.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const MB: usize = 1024 * 1024;

/// Extract `bytes`, always named and typed as an `.xlsx`: the content decides.
async fn extract(
    bytes: Vec<u8>,
    limits: DecodeLimits,
    config: serde_json::Value,
) -> (Result<Vec<Document>, PluginError>, usize) {
    let mime = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet";
    let input = PluginInput::Bytes(Blob::new(bytes, mime, Some("book.xlsx".into())));
    let before = CURRENT.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    let out = XlsxExtractorPlugin::with_limits(limits)
        .execute(&ActivityContext::noop(), input, config)
        .await
        .map(|out| out.into_documents().unwrap());
    (out, PEAK.load(Ordering::Relaxed).saturating_sub(before))
}

/// Limits that let a step hold `mb` MB.
fn memory_mb(mb: usize) -> DecodeLimits {
    let limits = DecodeLimits {
        max_decoded_bytes: (mb * MB * 2).div_ceil(5) as u64,
        ..DecodeLimits::default()
    };
    assert_eq!(limits.max_memory() as usize / MB, mb);
    limits
}

#[track_caller]
fn assert_refused(result: Result<Vec<Document>, PluginError>, why: &str) {
    match result {
        Err(PluginError::InvalidInput(m)) if m.contains(why) => {}
        Err(e) => panic!("unexpected error: {e}"),
        Ok(docs) => panic!("read {} documents", docs.len()),
    }
}

async fn read(bytes: Vec<u8>) -> Vec<Document> {
    extract(bytes, DecodeLimits::default(), json!({}))
        .await
        .0
        .unwrap()
}

// ---------------------------------------------------------------------------
// .xlsx
// ---------------------------------------------------------------------------

/// `rows` rows of `cols` cells all holding the same `text`, under short headers.
fn repeated_string(rows: u32, cols: u16, text: &str) -> Vec<u8> {
    let mut wb = Workbook::new();
    let ws = wb.add_worksheet();
    for col in 0..cols {
        ws.write_string(0, col, format!("h{col}")).unwrap();
        for row in 1..=rows {
            ws.write_string(row, col, text).unwrap();
        }
    }
    wb.save_to_buffer().unwrap()
}

#[tokio::test]
async fn a_shared_string_repeated_in_every_cell_is_refused() {
    let _guard = SERIAL.lock().await;
    // 5,000 references to one 10 KB string: 50 MB per copy.
    let bytes = repeated_string(500, 10, &"x".repeat(10_000));
    assert!(bytes.len() < MB / 8, "{} bytes", bytes.len());
    for mode in ["row", "sheet"] {
        let (out, peak) = extract(bytes.clone(), memory_mb(8), json!({ "mode": mode })).await;
        assert_refused(out, "PARSER_MAX_DECODED_MB");
        assert!(peak < 16 * MB, "{mode}: peaked at {peak} bytes");
    }
}

#[tokio::test]
async fn rows_past_max_rows_are_not_kept() {
    let _guard = SERIAL.lock().await;
    let bytes = repeated_string(500, 10, &"x".repeat(10_000));
    for (mode, content) in [("row", 100_009), ("sheet", 29)] {
        let config = json!({ "mode": mode, "max_rows": 1 });
        let (out, peak) = extract(bytes.clone(), memory_mb(8), config).await;
        let docs = out.unwrap();
        assert_eq!(docs.len(), 1);
        assert_eq!(docs[0].content.len(), content);
        assert!(peak < 8 * MB, "{mode}: peaked at {peak} bytes");
    }
}

#[tokio::test]
async fn long_headers_repeated_in_every_row_are_refused() {
    let _guard = SERIAL.lock().await;
    // 20 headers of 10 KB, copied as field names by 500 rows of small numbers.
    let mut wb = Workbook::new();
    let ws = wb.add_worksheet();
    for col in 0..20u16 {
        ws.write_string(0, col, format!("{col}{}", "h".repeat(10_000)))
            .unwrap();
        for row in 1..=500 {
            ws.write_number(row, col, 1).unwrap();
        }
    }
    let bytes = wb.save_to_buffer().unwrap();
    let (out, peak) = extract(bytes, memory_mb(8), json!({})).await;
    assert_refused(out, "PARSER_MAX_DECODED_MB");
    assert!(peak < 24 * MB, "peaked at {peak} bytes");
}

#[tokio::test]
async fn tabs_up_to_a_stray_last_column_are_counted_in_sheet_mode() {
    let _guard = SERIAL.lock().await;
    let mut wb = Workbook::new();
    let ws = wb.add_worksheet();
    ws.write_number(0, 0, 1).unwrap();
    for row in 0..2_000 {
        ws.write_number(row, 16_383, 1).unwrap();
    }
    let bytes = wb.save_to_buffer().unwrap();
    let (out, _) = extract(bytes, memory_mb(8), json!({"mode": "sheet"})).await;
    assert_refused(out, "PARSER_MAX_DECODED_MB");
}

#[tokio::test]
async fn the_worker_row_limit_applies_across_sheets() {
    let _guard = SERIAL.lock().await;
    let mut wb = Workbook::new();
    for _ in 0..2 {
        let ws = wb.add_worksheet();
        for row in 0..3 {
            ws.write_number(row, 0, 1).unwrap();
        }
    }
    let bytes = wb.save_to_buffer().unwrap();
    let limit = |max_rows| DecodeLimits {
        max_rows,
        ..DecodeLimits::default()
    };
    let (out, _) = extract(bytes.clone(), limit(4), json!({})).await;
    assert_eq!(out.unwrap().len(), 4);
    let (out, _) = extract(bytes, limit(3), json!({})).await;
    assert_refused(out, "PARSER_MAX_ROWS");
}

#[tokio::test]
async fn the_cells_are_drawn_from_the_memory_steps_share() {
    let _guard = SERIAL.lock().await;
    let bytes = repeated_string(100, 10, &"x".repeat(1_000));
    let pool = MemoryPool::new(64 * MB as u64);
    let ctx = ActivityContext::noop().with_memory(pool.lease(Default::default()));
    let input = PluginInput::Bytes(Blob::new(bytes, "x", None));
    XlsxExtractorPlugin::new()
        .execute(&ctx, input, json!({}))
        .await
        .unwrap();
    // A MB of values, another of content.
    assert!(pool.used() >= 2 * 1_000_000, "{} bytes", pool.used());
}

#[tokio::test]
async fn cell_formats_that_repeat_a_long_font_name_are_refused() {
    let _guard = SERIAL.lock().await;
    let mut source = zip::ZipArchive::new(Cursor::new(repeated_string(1, 1, "v"))).unwrap();
    let mut out = zip::ZipWriter::new(Cursor::new(Vec::new()));
    for i in 0..source.len() {
        let entry = source.by_index(i).unwrap();
        if entry.name().unwrap() != "xl/styles.xml" {
            out.raw_copy_file(entry).unwrap();
        }
    }
    let styles = format!(
        "<styleSheet><fonts><font><name val=\"{}\"/></font></fonts><cellXfs>{}</cellXfs></styleSheet>",
        "f".repeat(10_000),
        "<xf fontId=\"0\"/>".repeat(5_000)
    );
    out.start_file("xl/styles.xml", zip::write::SimpleFileOptions::default())
        .unwrap();
    out.write_all(styles.as_bytes()).unwrap();
    let bytes = out.finish().unwrap().into_inner();
    let (out, peak) = extract(bytes, memory_mb(8), json!({})).await;
    assert_refused(out, "PARSER_MAX_DECODED_MB");
    assert!(peak < 8 * MB, "peaked at {peak} bytes");
}

/// An `.xlsx` of `sheets` sheets that all name the same part, of two rows then `cells`.
/// The other parts hold `styles`, `strings` and `names`.
fn xlsx(styles: &str, strings: &str, names: &str, sheets: usize, cells: &str) -> Vec<u8> {
    let listed: String = (0..sheets)
        .map(|i| format!("<sheet name=\"S{i}\" r:id=\"r1\"/>"))
        .collect();
    let workbook = format!(
        "<workbook><sheets>{listed}</sheets><definedNames>{names}</definedNames></workbook>"
    );
    let sheet = format!(
        "<worksheet><sheetData><row r=\"1\"><c r=\"A1\"><v>1</v></c></row><row r=\"2\">\
         <c r=\"A2\"><v>2</v></c>{cells}</row></sheetData></worksheet>"
    );
    zipped(&[
        (
            "_rels/.rels",
            b"<Relationships><Relationship Id=\"r0\" Type=\"x/relationships/officeDocument\" \
              Target=\"xl/workbook.xml\"/></Relationships>",
        ),
        (
            "xl/_rels/workbook.xml.rels",
            b"<Relationships><Relationship Id=\"r1\" Type=\"x/worksheet\" \
              Target=\"worksheets/sheet1.xml\"/></Relationships>",
        ),
        ("xl/workbook.xml", workbook.as_bytes()),
        (
            "xl/styles.xml",
            format!("<styleSheet>{styles}</styleSheet>").as_bytes(),
        ),
        (
            "xl/sharedStrings.xml",
            format!("<sst>{strings}</sst>").as_bytes(),
        ),
        ("xl/worksheets/sheet1.xml", sheet.as_bytes()),
    ])
}

/// `n` elements inside `<tag>`.
fn many(tag: &str, element: &str, n: usize) -> String {
    format!("<{tag}>{}</{tag}>", element.repeat(n))
}

#[tokio::test]
async fn every_object_an_xlsx_makes_of_an_empty_element_is_counted() {
    let _guard = SERIAL.lock().await;
    let formats: String = (0..60_000)
        .map(|i| format!("<numFmt numFmtId=\"{i}\" formatCode=\"\"/>"))
        .collect();
    let styles = |styles: &str| xlsx(styles, "", "", 1, "");
    let workbooks = [
        ("font", styles(&many("fonts", "<font/>", 100_000))),
        ("fill", styles(&many("fills", "<fill/>", 500_000))),
        ("border", styles(&many("borders", "<border/>", 150_000))),
        ("xf", styles(&many("cellXfs", "<xf/>", 30_000))),
        ("numFmt", styles(&many("numFmts", &formats, 1))),
        ("si", xlsx("", &"<si/>".repeat(150_000), "", 1, "")),
        (
            "definedName",
            xlsx("", "", &"<definedName name=\"\"/>".repeat(80_000), 1, ""),
        ),
        ("sheet", xlsx("", "", "", 40_000, "")),
        ("BrtSSTItem", xlsb_strings("", 150_000)),
    ];
    for (kind, bytes) in workbooks {
        let (out, peak) = extract(bytes, memory_mb(8), json!({})).await;
        match out {
            Err(PluginError::InvalidInput(m)) if m.contains("PARSER_MAX_DECODED_MB") => {}
            other => panic!("{kind}: {:?}", other.map(|docs| docs.len())),
        }
        assert!(peak < 8 * MB, "{kind}: peaked at {peak} bytes");
    }
}

#[tokio::test]
async fn an_xlsb_string_copied_by_empty_records_is_counted() {
    let _guard = SERIAL.lock().await;
    let bytes = xlsb_strings(&"x".repeat(10_000), 1_000);
    let (out, peak) = extract(bytes, memory_mb(8), json!({})).await;
    assert_refused(out, "PARSER_MAX_DECODED_MB");
    assert!(peak < 8 * MB, "peaked at {peak} bytes");
}

#[tokio::test]
async fn a_long_part_name_copied_by_every_sheet_is_counted() {
    let _guard = SERIAL.lock().await;
    let mut source = zip::ZipArchive::new(Cursor::new(xlsx("", "", "", 2_000, ""))).unwrap();
    let mut out = zip::ZipWriter::new(Cursor::new(Vec::new()));
    for i in 0..source.len() {
        let entry = source.by_index(i).unwrap();
        if entry.name().unwrap() != "xl/_rels/workbook.xml.rels" {
            out.raw_copy_file(entry).unwrap();
        }
    }
    let rels = format!(
        "<Relationships><Relationship Id=\"r1\" Type=\"x/worksheet\" Target=\"{}\"/></Relationships>",
        "p".repeat(10_000)
    );
    out.start_file(
        "xl/_rels/workbook.xml.rels",
        zip::write::SimpleFileOptions::default(),
    )
    .unwrap();
    out.write_all(rels.as_bytes()).unwrap();
    let bytes = out.finish().unwrap().into_inner();
    let (out, peak) = extract(bytes, memory_mb(8), json!({})).await;
    assert_refused(out, "PARSER_MAX_DECODED_MB");
    assert!(peak < 8 * MB, "peaked at {peak} bytes");
}

/// Extract with 20 MB already held by the step, in a pool of 100 MB where another large
/// step may be running (`crowded`). Returns what the step holds in the end.
async fn extract_next_to_others(
    bytes: Vec<u8>,
    crowded: bool,
) -> (Result<Vec<Document>, PluginError>, usize) {
    let wait = std::time::Duration::from_millis(20);
    let pool = MemoryPool::with_wait(100 * MB as u64, wait);
    let others = pool.lease(Default::default());
    let lease = pool.lease(Default::default());
    // Within the part of the pool steps share, so this step is not yet the large one.
    lease.grow(20 * MB as u64).await.unwrap();
    if crowded {
        others.grow(60 * MB as u64).await.unwrap();
    }
    let ctx = ActivityContext::noop().with_memory(lease);
    let input = PluginInput::Bytes(Blob::new(bytes, "x", Some("book".into())));
    let out = XlsxExtractorPlugin::new()
        .execute(&ctx, input, json!({}))
        .await
        .map(|out| out.into_documents().unwrap());
    (out, ctx.memory().held() as usize)
}

#[tokio::test]
async fn an_open_workbook_is_drawn_from_the_shared_memory_and_only_it_is_given_back() {
    let _guard = SERIAL.lock().await;
    // About 14 MB each: the fonts of one, the grid of the other.
    let fonts = xlsx(&many("fonts", "<font/>", 100_000), "", "", 1, "");
    let grid = xls(
        &[],
        &[],
        &[sheet(&[number(0, 0, 1.0), number(999, 199, 2.0)])],
        1,
    );
    for (kind, bytes) in [("xlsx", fonts), ("xls", grid)] {
        let (out, _) = extract_next_to_others(bytes.clone(), true).await;
        assert!(
            matches!(&out, Err(PluginError::Retryable(m)) if m.contains("WORKER_MEMORY_BUDGET_MB")),
            "{kind}: {:?}",
            out.map(|docs| docs.len())
        );
        let (out, held) = extract_next_to_others(bytes, false).await;
        assert_eq!(out.unwrap().len(), 1, "{kind}");
        let documents = held as i64 - 20 * MB as i64;
        assert!(
            (1..4 * MB as i64).contains(&documents),
            "{kind}: {documents}"
        );
    }
}

#[tokio::test]
async fn the_shared_memory_counts_what_short_rows_really_take() {
    let _guard = SERIAL.lock().await;
    // The map of a document's fields takes room for 11 of them.
    let bytes = repeated_string(10_000, 1, "v");
    let pool = MemoryPool::new(1024 * MB as u64);
    let ctx = ActivityContext::noop().with_memory(pool.lease(Default::default()));
    let before = CURRENT.load(Ordering::Relaxed);
    let input = PluginInput::Bytes(Blob::new(bytes, "x", None));
    let docs = XlsxExtractorPlugin::new()
        .execute(&ctx, input, json!({}))
        .await
        .unwrap()
        .into_documents()
        .unwrap();
    let taken = CURRENT.load(Ordering::Relaxed) - before;
    assert_eq!(docs.len(), 10_000);
    let held = ctx.memory().held() as usize;
    assert!(held + MB >= taken, "{taken} bytes taken, {held} held");
    assert!(held < taken * 3 / 2, "{taken} bytes taken, {held} held");
}

#[tokio::test]
async fn sheets_that_share_a_large_part_are_refused() {
    let _guard = SERIAL.lock().await;
    // 40 MB of empty cells in a part of 40 KB: 14 readings are past what a whole
    // workbook may hold.
    let cells = "<c/>".repeat(10 * MB);
    let started = std::time::Instant::now();
    let (out, _) = extract(
        xlsx("", "", "", 14, &cells),
        DecodeLimits::default(),
        json!({}),
    )
    .await;
    assert_refused(out, "share the same records");
    assert!(started.elapsed().as_secs() < 60);

    // Reading only one of them, or small ones, works as before.
    let few = xlsx("", "", "", 14, "");
    assert_eq!(read(few.clone()).await.len(), 14);
    let config = json!({"sheets": ["S3"]});
    let (out, _) = extract(few, DecodeLimits::default(), config).await;
    assert_eq!(out.unwrap()[0].id, "book_S3_r2");
}

// ---------------------------------------------------------------------------
// .ods
// ---------------------------------------------------------------------------

fn zipped(parts: &[(&str, &[u8])]) -> Vec<u8> {
    let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
    for (name, data) in parts {
        zip.start_file(*name, zip::write::SimpleFileOptions::default())
            .unwrap();
        zip.write_all(data).unwrap();
    }
    zip.finish().unwrap().into_inner()
}

fn ods(rows: &str) -> Vec<u8> {
    let content = format!("<table:table table:name=\"S\">{rows}</table:table>");
    zipped(&[
        (
            "mimetype",
            b"application/vnd.oasis.opendocument.spreadsheet",
        ),
        ("META-INF/manifest.xml", b"<manifest:manifest/>"),
        ("content.xml", content.as_bytes()),
    ])
}

fn ods_row(rows: u32, cols: u32, text: &str) -> String {
    format!(
        "<table:table-row table:number-rows-repeated=\"{rows}\"><table:table-cell \
         table:number-columns-repeated=\"{cols}\" office:value-type=\"string\">\
         <text:p>{text}</text:p></table:table-cell></table:table-row>"
    )
}

#[tokio::test]
async fn an_ods_grid_of_repeated_cells_is_refused_without_being_built() {
    let _guard = SERIAL.lock().await;
    // A million cells of 24 bytes and more, in a file of under a KB.
    let bytes = ods(&ods_row(1_000, 1_000, "v"));
    assert!(bytes.len() < 1024, "{} bytes", bytes.len());
    let (out, peak) = extract(bytes.clone(), memory_mb(8), json!({})).await;
    assert_refused(out, "PARSER_MAX_DECODED_MB");
    assert!(peak < 32 * MB, "peaked at {peak} bytes");

    let (out, peak) = extract(bytes, memory_mb(8), json!({"max_rows": 1})).await;
    assert_eq!(out.unwrap().len(), 1);
    assert!(peak < 8 * MB, "peaked at {peak} bytes");
}

#[tokio::test]
async fn an_ods_repeat_is_measured_as_the_documents_it_makes() {
    let _guard = SERIAL.lock().await;
    // 16,000 rows of one cell: 9 MB in the budget's measure, of which the cells are 6.
    let bytes = ods(&ods_row(16_000, 1, "v"));
    let (out, peak) = extract(bytes.clone(), memory_mb(8), json!({})).await;
    assert_refused(out, "PARSER_MAX_DECODED_MB");
    assert!(peak < MB, "peaked at {peak} bytes");
    // One document is made of all of them, or few of them are kept.
    for config in [json!({"mode": "sheet"}), json!({"max_rows": 100})] {
        let (out, _) = extract(bytes.clone(), memory_mb(8), config).await;
        out.unwrap();
    }
}

#[tokio::test]
async fn ods_repeats_split_over_several_rows_or_sheets_are_refused_together() {
    let _guard = SERIAL.lock().await;
    // 200,000 cells whose documents take 32 MB, 4 MB for each row of the file.
    let rows = ods_row(25, 1_000, "v");
    let split = ods(&rows.repeat(8));
    let sheets = ods(&[rows.as_str(); 8].join("</table:table><table:table table:name=\"T\">"));
    for bytes in [split, sheets] {
        assert!(bytes.len() < 1024, "{} bytes", bytes.len());
        let (out, peak) = extract(bytes.clone(), memory_mb(24), json!({})).await;
        assert_refused(out, "PARSER_MAX_DECODED_MB");
        assert!(peak < 20 * MB, "peaked at {peak} bytes");
        // They fit in what they are measured to take.
        let (out, peak) = extract(bytes, memory_mb(48), json!({})).await;
        assert!(out.unwrap().len() > 190);
        assert!(peak < 48 * MB, "peaked at {peak} bytes");
    }
}

#[tokio::test]
async fn documents_that_will_not_fit_are_refused_before_any_is_built() {
    let _guard = SERIAL.lock().await;
    // No row is repeated enough to be refused alone. The cells fit, not the documents.
    let bytes = ods(&ods_row(1, 1_000, "v").repeat(150));
    let (out, peak) = extract(bytes.clone(), memory_mb(16), json!({})).await;
    assert_refused(out, "PARSER_MAX_DECODED_MB");
    let (sheet, cells) = extract(bytes, memory_mb(16), json!({"mode": "sheet"})).await;
    sheet.unwrap();
    assert!(
        peak < cells + MB,
        "peaked at {peak} bytes, {cells} with the cells"
    );
}

#[tokio::test]
async fn an_ods_formatted_to_the_last_row_and_column_is_read() {
    let _guard = SERIAL.lock().await;
    // LibreOffice writes this for a sheet whose empty cells are formatted.
    let empty = "<table:table-row table:number-rows-repeated=\"524286\"><table:table-cell \
                 table:number-columns-repeated=\"16384\"/></table:table-row>";
    let rows = [
        ods_row(1, 1, "name"),
        ods_row(2, 1, "Ada"),
        empty.into(),
        ods_row(1, 1, "last"),
    ];
    let (out, peak) = extract(ods(&rows.concat()), memory_mb(8), json!({})).await;
    let docs = out.unwrap();
    let rows: Vec<_> = docs.iter().map(|d| d.fields["_row"].clone()).collect();
    assert_eq!(rows, [2, 3, 524_290]);
    assert_eq!(docs[1].fields["name"], "Ada");
    assert!(peak < 8 * MB, "peaked at {peak} bytes");
}

// ---------------------------------------------------------------------------
// .xls
// ---------------------------------------------------------------------------

fn record(typ: u16, data: &[u8]) -> Vec<u8> {
    let mut out = typ.to_le_bytes().to_vec();
    out.extend((data.len() as u16).to_le_bytes());
    out.extend(data);
    out
}

fn bof(kind: u16) -> Vec<u8> {
    record(
        0x0809,
        &[0x0600u16.to_le_bytes(), kind.to_le_bytes()].concat(),
    )
}

/// Row, column and format index, the start of every cell record.
fn at(row: u16, col: u16) -> Vec<u8> {
    [row, col, 0].iter().flat_map(|n| n.to_le_bytes()).collect()
}

fn number(row: u16, col: u16, value: f64) -> Vec<u8> {
    record(
        0x0203,
        &[at(row, col), value.to_le_bytes().to_vec()].concat(),
    )
}

fn shared(row: u16, col: u16, index: u32) -> Vec<u8> {
    record(
        0x00FD,
        &[at(row, col), index.to_le_bytes().to_vec()].concat(),
    )
}

/// A formula cell with its cached `value` and its `tokens`.
fn formula(row: u16, col: u16, value: [u8; 8], tokens: &[u8]) -> Vec<u8> {
    let mut data = at(row, col);
    data.extend(value);
    data.extend([0; 6]);
    data.extend((tokens.len() as u16).to_le_bytes());
    data.extend(tokens);
    record(0x0006, &data)
}

/// A workbook with those shared strings, extra global records and sheets; a sheet is
/// listed `copies` times.
fn xls(strings: &[&str], globals: &[u8], sheets: &[Vec<u8>], copies: usize) -> Vec<u8> {
    let mut sst = [0u8; 8].to_vec();
    for s in strings {
        sst.extend((s.encode_utf16().count() as u16).to_le_bytes());
        if s.is_ascii() {
            sst.push(0);
            sst.extend(s.as_bytes());
        } else {
            sst.push(1);
            sst.extend(s.encode_utf16().flat_map(u16::to_le_bytes));
        }
    }
    let mut pieces = sst.chunks(8_000);
    let mut head = bof(5);
    head.extend(globals);
    head.extend(record(0x00FC, pieces.next().unwrap()));
    for piece in pieces {
        // Every string cut here is one byte a character: so is the rest of it.
        head.extend(record(0x003C, &[&[0][..], piece].concat()));
    }
    let eof = record(0x000A, &[]);
    let bound = |pos: usize, name: &str| {
        let mut data = (pos as u32).to_le_bytes().to_vec();
        data.extend([0, 0, name.len() as u8, 0]);
        data.extend(name.as_bytes());
        record(0x0085, &data)
    };
    let names: Vec<_> = (0..sheets.len() * copies)
        .map(|i| format!("S{i:03}"))
        .collect();
    let listed: usize = names.iter().map(|n| bound(0, n).len()).sum();
    let mut body = Vec::new();
    let base = head.len() + listed + eof.len();
    for (i, name) in names.iter().enumerate() {
        if i % copies == 0 {
            body.push(sheets[i / copies].clone());
        }
        let pos = base + body[..body.len() - 1].iter().map(Vec::len).sum::<usize>();
        head.extend(bound(pos, name));
    }
    head.extend(eof);
    head.extend(body.concat());

    let mut file = cfb::CompoundFile::create(Cursor::new(Vec::new())).unwrap();
    let mut stream = file.create_stream("Workbook").unwrap();
    stream.write_all(&head).unwrap();
    stream.flush().unwrap();
    drop(stream);
    file.into_inner().into_inner()
}

fn sheet(records: &[Vec<u8>]) -> Vec<u8> {
    [bof(0x10), records.concat(), record(0x000A, &[])].concat()
}

/// Two cells in opposite corners of a grid of 2,000 rows and 200 columns.
fn corners() -> Vec<u8> {
    sheet(&[number(0, 0, 1.0), number(1_999, 199, 2.0)])
}

#[tokio::test]
async fn a_regular_xls_is_read() {
    let _guard = SERIAL.lock().await;
    let text = [0, 0, 0, 0, 0, 0, 0xFF, 0xFF];
    let people = sheet(&[
        shared(0, 0, 0),
        shared(0, 1, 1),
        shared(0, 2, 2),
        shared(1, 0, 3),
        number(1, 1, 36.0),
        // Formulas: a number, then a text whose value is in the next record.
        formula(2, 1, 41.5f64.to_le_bytes(), &[0x1E, 1, 0]),
        formula(2, 2, text, &[0x17, 1, 0, b'x']),
        record(0x0207, &[2, 0, 0, b'o', b'k']),
    ]);
    let docs = read(xls(&["name", "age", "note", "Zoé 売"], &[], &[people], 1)).await;
    assert_eq!(docs.len(), 2, "{docs:#?}");
    assert_eq!(docs[0].content, "Zoé 売 36");
    assert_eq!(docs[0].fields["age"], 36);
    assert_eq!(docs[1].fields["age"], 41.5);
    assert_eq!(docs[1].fields["note"], "ok");
    assert_eq!(docs[1].meta.section.as_deref(), Some("S000"));
}

#[tokio::test]
async fn an_xls_grid_is_measured_before_it_is_built() {
    let _guard = SERIAL.lock().await;
    // 400,000 cells per grid: 13 MB each, and calamine keeps one per sheet.
    let one = xls(&[], &[], &[corners()], 1);
    let (out, _) = extract(one, memory_mb(32), json!({})).await;
    assert_eq!(out.unwrap().len(), 1);
    let eight = xls(&[], &[], &[corners()], 8);
    let (out, peak) = extract(eight, memory_mb(32), json!({})).await;
    assert_refused(out, "PARSER_MAX_DECODED_MB");
    assert!(peak < 8 * MB, "peaked at {peak} bytes");
}

#[tokio::test]
async fn an_xls_with_a_stray_last_cell_is_refused_by_name() {
    let _guard = SERIAL.lock().await;
    let stray = sheet(&[
        number(0, 0, 1.0),
        number(1, 0, 2.0),
        number(65_535, 255, 3.0),
    ]);
    let regular = sheet(&[number(0, 0, 1.0), number(1, 0, 2.0)]);
    let bytes = xls(&[], &[], &[regular, stray], 1);
    let (out, _) = extract(bytes, memory_mb(512), json!({})).await;
    let Err(PluginError::InvalidInput(m)) = out else {
        panic!("{:?}", out.map(|docs| docs.len()));
    };
    for part in [
        "\"S001\"",
        "IV65536",
        "PARSER_MAX_DECODED_MB",
        "save the file as .xlsx",
    ] {
        assert!(m.contains(part), "{part} is not in: {m}");
    }
}

#[tokio::test]
async fn an_xls_that_repeats_a_shared_string_is_refused() {
    let _guard = SERIAL.lock().await;
    // The string spans several records.
    let long = "x".repeat(20_000);
    let cells: Vec<_> = (0..2_000).map(|row| shared(row, 0, 1)).collect();
    let bytes = xls(&["short", &long], &[], &[sheet(&cells)], 1);
    assert!(bytes.len() < MB / 8, "{} bytes", bytes.len());
    let (out, peak) = extract(bytes, memory_mb(8), json!({})).await;
    assert_refused(out, "PARSER_MAX_DECODED_MB");
    assert!(peak < 8 * MB, "peaked at {peak} bytes");
}

#[tokio::test]
async fn xls_formulas_are_not_written_out() {
    let _guard = SERIAL.lock().await;
    // 1,000 cells whose formula adds up a name of 255 characters 500 times: 128 MB of text
    // that nothing reads.
    let mut name = vec![0, 0, 0, 255, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    name.extend([b'n'; 255]);
    let name_token = [0x23, 1, 0, 0, 0];
    let plus_name = [&name_token[..], &[0x03]].concat();
    let tokens = [name_token.to_vec(), plus_name.repeat(499)].concat();
    let cells: Vec<_> = (0..1_000)
        .map(|row| formula(row, 0, 7f64.to_le_bytes(), &tokens))
        .collect();
    let bytes = xls(&[], &record(0x0018, &name), &[sheet(&cells)], 1);
    let (out, peak) = extract(bytes, memory_mb(8), json!({"has_headers": false})).await;
    let docs = out.unwrap();
    assert_eq!(docs.len(), 1_000);
    assert_eq!(docs[999].fields["col_1"], 7);
    assert!(peak < 32 * MB, "peaked at {peak} bytes");
}

#[tokio::test]
async fn xls_sheets_that_share_their_records_are_not_read_for_ever() {
    let _guard = SERIAL.lock().await;
    // Blank cells cost calamine no memory, only time.
    let blanks: Vec<_> = (0..500).map(|row| record(0x0201, &at(row, 0))).collect();
    let bytes = xls(&[], &[], &[sheet(&blanks)], 500);
    let (out, _) = extract(bytes, DecodeLimits::default(), json!({})).await;
    assert_refused(out, "share the same records");
}

// ---------------------------------------------------------------------------
// .xlsb
// ---------------------------------------------------------------------------

/// One `.xlsb` record: a type and a length of 7 bits a byte, then the body.
fn brt(typ: u16, body: &[u8]) -> Vec<u8> {
    let mut out = vec![typ as u8 & 0x7F];
    if typ > 0x7F {
        out[0] |= 0x80;
        out.push((typ >> 7) as u8);
    }
    let mut len = body.len();
    loop {
        let more = len > 0x7F;
        out.push((len & 0x7F) as u8 | if more { 0x80 } else { 0 });
        len >>= 7;
        if !more {
            break;
        }
    }
    out.extend(body);
    out
}

fn wide(s: &str) -> Vec<u8> {
    let mut out = (s.len() as u32).to_le_bytes().to_vec();
    out.extend(s.encode_utf16().flat_map(u16::to_le_bytes));
    out
}

/// An `.xlsb` with no cell, whose shared strings are `text`, then `empty` records of no
/// bytes.
fn xlsb_strings(text: &str, empty: usize) -> Vec<u8> {
    let bundle = [vec![0, 0, 0, 0, 1, 0, 0, 0], wide("r1"), wide("Data")].concat();
    let count = [0u32, empty as u32 + 1].map(u32::to_le_bytes).concat();
    zipped(&[
        (
            "xl/_rels/workbook.bin.rels",
            b"<Relationships><Relationship Id=\"r1\" Target=\"worksheets/sheet1.bin\"/></Relationships>",
        ),
        (
            "xl/workbook.bin",
            &[brt(0x009C, &bundle), brt(0x0090, &[]), brt(0x009D, &[])].concat(),
        ),
        (
            "xl/sharedStrings.bin",
            &[
                brt(0x009F, &count),
                brt(0x0013, &[vec![0], wide(text)].concat()),
                brt(0x0013, &[]).repeat(empty),
            ]
            .concat(),
        ),
        (
            "xl/worksheets/sheet1.bin",
            &[brt(0x0094, &[0; 16]), brt(0x0091, &[]), brt(0x0092, &[])].concat(),
        ),
    ])
}

/// A one-sheet workbook with a text in `A1` and in column `col` of the second row.
fn xlsb(names: &[Vec<u8>], col: u32) -> Vec<u8> {
    let bundle = [vec![0, 0, 0, 0, 1, 0, 0, 0], wide("r1"), wide("Data")].concat();
    let workbook = [
        brt(0x009C, &bundle),
        brt(0x0090, &[]),
        names.concat(),
        brt(0x009D, &[]),
    ]
    .concat();
    let text = |col: u32, s: &str| {
        brt(
            0x0006,
            &[col.to_le_bytes().to_vec(), vec![0; 4], wide(s)].concat(),
        )
    };
    let sheet = [
        brt(0x0094, &[0; 16]),
        brt(0x0091, &[]),
        brt(0x0000, &0u32.to_le_bytes()),
        text(0, "name"),
        brt(0x0000, &1u32.to_le_bytes()),
        text(col, "Ada"),
        brt(0x0092, &[]),
    ]
    .concat();
    zipped(&[
        (
            "xl/_rels/workbook.bin.rels",
            b"<Relationships><Relationship Id=\"r1\" Target=\"worksheets/sheet1.bin\"/></Relationships>",
        ),
        ("xl/workbook.bin", &workbook),
        ("xl/worksheets/sheet1.bin", &sheet),
    ])
}

#[tokio::test]
async fn an_xlsb_name_nested_in_itself_does_not_overflow_the_stack() {
    let _guard = SERIAL.lock().await;
    // Each token holds the next one: 16,000 levels, in 48 KB. Without the fix this
    // overflows the stack, which aborts the test process.
    let mut tokens = Vec::new();
    for level in (0..16_000u16).rev() {
        tokens.push(0x29);
        tokens.extend((level * 3).to_le_bytes());
    }
    let mut name = vec![0; 9];
    name.extend(wide("n"));
    name.extend((tokens.len() as u32).to_le_bytes());
    name.extend(tokens);
    let docs = read(xlsb(&[brt(0x0027, &name)], 0)).await;
    assert_eq!(docs.len(), 1);
    assert_eq!(docs[0].fields["name"], "Ada");
    assert_eq!(docs[0].id, "book_Data_r2");
}

#[tokio::test]
async fn an_xlsb_column_past_the_last_one_is_refused() {
    let _guard = SERIAL.lock().await;
    // One field name was made for every column up to it.
    let (out, _) = extract(xlsb(&[], 1_000_000), memory_mb(64), json!({})).await;
    assert_refused(out, "column 1000001");
    assert_eq!(read(xlsb(&[], 16_383)).await[0].fields["col_16384"], "Ada");
}
