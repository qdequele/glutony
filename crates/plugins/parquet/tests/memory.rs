//! Many small records and large arrays: what the step leases must be what they really take, so that the
//! worker's memory pool holds. This binary counts every allocation of the process.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use std::sync::Arc;

use arrow_array::{
    ArrayRef, Float64Array, Int64Array, ListArray, RecordBatch, StringArray, StructArray,
    types::{Float64Type, Int64Type},
};
use meili_ingest_plugin_parquet::ParquetParserPlugin;
use meili_ingest_plugin_sdk::MemoryPool;
use meili_ingest_plugin_sdk::prelude::*;
use parquet::arrow::ArrowWriter;
use serde_json::{Value, json};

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

/// A column of `rows` times `value`.
fn column(value: &Value, rows: usize) -> ArrayRef {
    match value {
        Value::String(s) => Arc::new(StringArray::from(vec![s.as_str(); rows])),
        Value::Number(n) => match n.as_i64() {
            Some(n) => Arc::new(Int64Array::from(vec![n; rows])),
            None => Arc::new(Float64Array::from(vec![n.as_f64(); rows])),
        },
        Value::Array(items) => {
            if items[0].is_i64() {
                let items: Vec<_> = items.iter().map(Value::as_i64).collect();
                let rows = vec![Some(items); rows];
                Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(rows))
            } else {
                let items: Vec<_> = items.iter().map(Value::as_f64).collect();
                let rows = vec![Some(items); rows];
                Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>(rows))
            }
        }
        Value::Object(_) => Arc::new(StructArray::from(table(value, rows))),
        other => panic!("{other}"),
    }
}

fn table(record: &Value, rows: usize) -> RecordBatch {
    let fields = record.as_object().unwrap().iter();
    RecordBatch::try_from_iter(fields.map(|(name, value)| (name, column(value, rows)))).unwrap()
}

fn file(records: &[Value]) -> Vec<u8> {
    let table = table(&records[0], records.len());
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, table.schema(), None).unwrap();
    writer.write(&table).unwrap();
    writer.close().unwrap();
    out
}

/// Parse `records` times `record`, of whose memory `untouched` bytes are never written to:
/// the lease must be within a fifth of what the step took.
async fn check(shape: &str, record: Value, records: usize, untouched: usize) {
    let data = file(&vec![record; records]);
    let size = data.len();
    let pool = MemoryPool::new(1 << 30);
    let ctx = ActivityContext::noop().with_memory(pool.lease(Default::default()));
    let input = PluginInput::Bytes(Blob::new(data, "application/vnd.apache.parquet", None));
    let before = CURRENT.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    let docs = ParquetParserPlugin::new()
        .execute(&ctx, input, json!({}))
        .await
        .unwrap()
        .into_documents()
        .unwrap();
    // The input was there before.
    let taken = PEAK.load(Ordering::Relaxed) - before + size;
    assert_eq!(docs.len(), records);
    // The worker leases the input itself.
    let leased = ctx.memory().held() as usize + size;
    // The list of documents doubles as it grows, which a real step pays in address
    // space only.
    let slack = 2 * records.next_power_of_two() * size_of::<Document>() + untouched;
    assert!(
        leased * 12 / 10 + slack >= taken,
        "{shape}: {taken} taken, {leased} leased"
    );
    assert!(
        leased < taken * 12 / 10 + (1 << 20),
        "{shape}: {taken} taken, {leased} leased"
    );
}

/// In one test: the counters are the whole process's.
#[tokio::test]
async fn records_lease_what_they_take() {
    let shapes = [
        ("one field", json!({"a": 1})),
        ("nested", json!({"a": {"b": 1}})),
        ("nested twice", json!({"a": {"b": {"c": 1}}})),
        ("array", json!({"a": [1]})),
        (
            "ordinary",
            json!({"id": 7, "name": "a product", "price": 1.5, "stock": 3}),
        ),
    ];
    for (shape, record) in shapes {
        check(shape, record, 20_000, 0).await;
    }
    for len in [768_usize, 1_024, 1_025, 1_100, 1_536, 2_049, 3_072, 20_000] {
        let records = 1_000_000 / len;
        // These arrays double as they are read. About 512 items past the end of a large one
        // are resident, the rest is not.
        let spare = len.next_power_of_two() - len;
        let untouched = records * spare.saturating_sub(512) * size_of::<Value>();
        let ints: Vec<usize> = (0..len).map(|i| i % 10).collect();
        let floats: Vec<f64> = (0..len).map(|i| (i % 499) as f64 / 997.0 + 0.1).collect();
        for (kind, array) in [("integers", json!(ints)), ("floats", json!(floats))] {
            let shape = format!("{len} {kind}");
            check(&shape, json!({"a": array}), records, untouched).await;
        }
    }
}
