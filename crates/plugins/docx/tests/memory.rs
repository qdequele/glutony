//! A long table: what the step leases must be what it really takes, or ordinary documents
//! are refused. This binary counts every allocation of the process.

use std::alloc::{GlobalAlloc, Layout, System};
use std::io::Cursor;
use std::sync::atomic::{AtomicUsize, Ordering};

use docx_rs::{Docx, Paragraph, Run, Table, TableCell, TableRow};
use meili_ingest_plugin_docx::DocxExtractorPlugin;
use meili_ingest_plugin_sdk::MemoryPool;
use meili_ingest_plugin_sdk::prelude::*;

struct Counting;

/// What glibc's allocator, the one workers run on, takes for a layout.
fn block(layout: Layout) -> usize {
    (layout.size() + 8).next_multiple_of(16).max(32)
}

static CURRENT: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every call forwards to `System` unchanged; the counters only read the sizes.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: same contract as the caller's.
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            let now = CURRENT.fetch_add(block(layout), Ordering::Relaxed) + block(layout);
            PEAK.fetch_max(now, Ordering::Relaxed);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: same contract as the caller's.
        unsafe { System.dealloc(ptr, layout) };
        CURRENT.fetch_sub(block(layout), Ordering::Relaxed);
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

fn table(rows: usize, columns: usize) -> Vec<u8> {
    let cell = |row: usize, column: usize| {
        let text = Run::new().add_text(format!("cell {row} {column}"));
        TableCell::new().add_paragraph(Paragraph::new().add_run(text))
    };
    let rows = (0..rows).map(|r| TableRow::new((0..columns).map(|c| cell(r, c)).collect()));
    let mut out = Cursor::new(Vec::new());
    Docx::new()
        .add_table(Table::new(rows.collect()))
        .build()
        .pack(&mut out)
        .unwrap();
    out.into_inner()
}

#[tokio::test]
async fn a_long_table_leases_what_it_takes() {
    let data = table(1500, 10);
    let size = data.len();
    let pool = MemoryPool::new(1 << 30);
    let ctx = ActivityContext::noop().with_memory(pool.lease(Default::default()));
    let mime = "application/vnd.openxmlformats-officedocument.wordprocessingml.document";
    let input = PluginInput::Bytes(Blob::new(data, mime, None));
    let before = CURRENT.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    DocxExtractorPlugin::new()
        .execute(&ctx, input, serde_json::json!({}))
        .await
        .unwrap();
    let taken = PEAK.load(Ordering::Relaxed) - before;
    // The worker leases the input itself.
    let leased = ctx.memory().held() as usize + size;
    assert!(leased * 12 / 10 >= taken, "{taken} taken, {leased} leased");
    assert!(leased <= taken * 12 / 10, "{taken} taken, {leased} leased");
}
