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

static CURRENT: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            let now = CURRENT.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
            PEAK.fetch_max(now, Ordering::Relaxed);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        CURRENT.fetch_sub(layout.size(), Ordering::Relaxed);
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

fn decoded_mb(mb: usize) -> DecodeLimits {
    DecodeLimits {
        max_decoded_bytes: (mb * MB) as u64,
        ..DecodeLimits::default()
    }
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
        let (out, peak) = extract(bytes.clone(), decoded_mb(8), json!({ "mode": mode })).await;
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
        let (out, peak) = extract(bytes.clone(), decoded_mb(8), config).await;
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
    let (out, peak) = extract(bytes, decoded_mb(8), json!({})).await;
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
    let (out, _) = extract(bytes, decoded_mb(8), json!({"mode": "sheet"})).await;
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
    // A MB of values, another of content, and the pool counts each twice.
    assert!(pool.used() >= 4 * 1_000_000, "{} bytes", pool.used());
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
    let (out, peak) = extract(bytes, decoded_mb(8), json!({})).await;
    assert_refused(out, "PARSER_MAX_DECODED_MB");
    assert!(peak < 8 * MB, "peaked at {peak} bytes");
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
    let (out, peak) = extract(bytes.clone(), decoded_mb(8), json!({})).await;
    assert_refused(out, "PARSER_MAX_DECODED_MB");
    assert!(peak < 32 * MB, "peaked at {peak} bytes");

    let (out, peak) = extract(bytes, decoded_mb(8), json!({"max_rows": 1})).await;
    assert_eq!(out.unwrap().len(), 1);
    assert!(peak < 8 * MB, "peaked at {peak} bytes");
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
    let (out, peak) = extract(ods(&rows.concat()), decoded_mb(8), json!({})).await;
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
    let (out, _) = extract(one, decoded_mb(32), json!({})).await;
    assert_eq!(out.unwrap().len(), 1);
    let eight = xls(&[], &[], &[corners()], 8);
    let (out, peak) = extract(eight, decoded_mb(32), json!({})).await;
    assert_refused(out, "PARSER_MAX_DECODED_MB");
    assert!(peak < 8 * MB, "peaked at {peak} bytes");
}

#[tokio::test]
async fn an_xls_that_repeats_a_shared_string_is_refused() {
    let _guard = SERIAL.lock().await;
    // The string spans several records.
    let long = "x".repeat(20_000);
    let cells: Vec<_> = (0..2_000).map(|row| shared(row, 0, 1)).collect();
    let bytes = xls(&["short", &long], &[], &[sheet(&cells)], 1);
    assert!(bytes.len() < MB / 8, "{} bytes", bytes.len());
    let (out, peak) = extract(bytes, decoded_mb(8), json!({})).await;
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
    let (out, peak) = extract(bytes, decoded_mb(8), json!({"has_headers": false})).await;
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
    let (out, _) = extract(xlsb(&[], 1_000_000), decoded_mb(64), json!({})).await;
    assert_refused(out, "column 1000001");
    assert_eq!(read(xlsb(&[], 16_383)).await[0].fields["col_16384"], "Ada");
}
