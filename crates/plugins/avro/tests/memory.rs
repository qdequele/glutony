//! Many small records and large arrays: what the step leases must be what they really take, so that the
//! worker's memory pool holds. This binary counts every allocation of the process.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use apache_avro::types::Value as Avro;
use apache_avro::{Schema, Writer};
use meili_ingest_plugin_avro::AvroParserPlugin;
use meili_ingest_plugin_sdk::MemoryPool;
use meili_ingest_plugin_sdk::prelude::*;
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

/// The schema of `value`, and the value; `name` makes the names of its records unique.
fn avro(value: &Value, name: &str) -> (Value, Avro) {
    match value {
        Value::String(s) => (json!("string"), Avro::String(s.clone())),
        Value::Number(n) => match n.as_i64() {
            Some(n) => (json!("long"), Avro::Long(n)),
            None => (json!("double"), Avro::Double(n.as_f64().unwrap())),
        },
        Value::Array(items) => {
            let (types, values): (Vec<_>, Vec<_>) = items.iter().map(|v| avro(v, name)).unzip();
            (
                json!({"type": "array", "items": types[0]}),
                Avro::Array(values),
            )
        }
        Value::Object(map) => {
            let (mut fields, mut values) = (Vec::new(), Vec::new());
            for (key, value) in map {
                let (schema, value) = avro(value, &format!("{name}{key}"));
                fields.push(json!({"name": key, "type": schema}));
                values.push((key.clone(), value));
            }
            (
                json!({"type": "record", "name": name, "fields": fields}),
                Avro::Record(values),
            )
        }
        other => panic!("{other}"),
    }
}

fn file(records: &[Value]) -> Vec<u8> {
    let (schema, _) = avro(&records[0], "R");
    let schema = Schema::parse_str(&schema.to_string()).unwrap();
    let mut writer = Writer::new(&schema, Vec::new()).unwrap();
    for record in records {
        writer.append_value(avro(record, "R").1).unwrap();
    }
    writer.into_inner().unwrap()
}

/// Parse `records` times `record`, of whose memory `untouched` bytes are never written to:
/// the lease must be within a fifth of what the step took.
async fn check(shape: &str, record: Value, records: usize, untouched: usize) {
    let data = file(&vec![record; records]);
    let size = data.len();
    let pool = MemoryPool::new(1 << 30);
    let ctx = ActivityContext::noop().with_memory(pool.lease(Default::default()));
    let input = PluginInput::Bytes(Blob::new(data, "application/vnd.apache.avro", None));
    let before = CURRENT.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    let docs = AvroParserPlugin::new()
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
        let untouched = 0;
        let ints: Vec<usize> = (0..len).map(|i| i % 10).collect();
        let floats: Vec<f64> = (0..len).map(|i| (i % 499) as f64 / 997.0 + 0.1).collect();
        for (kind, array) in [("integers", json!(ints)), ("floats", json!(floats))] {
            let shape = format!("{len} {kind}");
            check(&shape, json!({"a": array}), records, untouched).await;
        }
    }
}
