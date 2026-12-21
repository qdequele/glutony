//! What an ingest body takes of the heap, against what the gateway counts for it: a raw
//! body is held once, and `JsonBudget` covers what parsing a JSON one takes.
//!
//! The allocator is counted for the whole process, so the tests take turns.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use meili_ingest_gateway::body::read_body;
use meili_ingest_gateway::extract::{Extracted, IngestPayload, payload_from_json};
use meili_ingest_gateway::json_body::JsonBudget;

static LIVE: AtomicU64 = AtomicU64::new(0);
static PEAK: AtomicU64 = AtomicU64::new(0);

struct Counting;

// SAFETY: every call is passed on to `System` unchanged.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let size = layout.size() as u64;
        PEAK.fetch_max(LIVE.fetch_add(size, SeqCst) + size, SeqCst);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size() as u64, SeqCst);
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

static TURN: Mutex<()> = Mutex::new(());

/// Send a raw body over a socket and read it as the ingest routes do; the most heap the
/// process took meanwhile.
async fn receive(len: usize, chunked: bool) -> u64 {
    let limit = len + 1024 * 1024;
    let app = axum::Router::new().route(
        "/",
        axum::routing::post(async move |req: axum::extract::Request| {
            let declared = (!chunked).then_some(len as u64);
            let body = read_body(req.into_body(), declared, limit).await;
            body.map(|b| b.len().to_string())
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await });

    let before = LIVE.load(SeqCst);
    PEAK.store(before, SeqCst);
    let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();
    let framing = if chunked {
        "transfer-encoding: chunked".to_string()
    } else {
        format!("content-length: {len}")
    };
    let head = format!("POST / HTTP/1.1\r\nhost: x\r\nconnection: close\r\n{framing}\r\n\r\n");
    socket.write_all(head.as_bytes()).await.unwrap();
    let block = [b'a'; 64 * 1024];
    for _ in 0..len / block.len() {
        if chunked {
            socket.write_all(b"10000\r\n").await.unwrap();
        }
        socket.write_all(&block).await.unwrap();
        if chunked {
            socket.write_all(b"\r\n").await.unwrap();
        }
    }
    if chunked {
        socket.write_all(b"0\r\n\r\n").await.unwrap();
    }
    let mut answer = String::new();
    socket.read_to_string(&mut answer).await.unwrap();
    server.abort();
    assert!(answer.contains(&len.to_string()), "{answer}");
    PEAK.load(SeqCst) - before
}

#[test]
fn a_raw_body_is_held_once() {
    let _turn = TURN.lock().unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Runtime::new().unwrap();
    let len = 32 * 1024 * 1024;
    for chunked in [false, true] {
        let peak = rt.block_on(receive(len, chunked));
        // The buffer, up to the limit when the length is unknown, and the connection's.
        let most = len as u64 + 3 * 1024 * 1024;
        assert!(peak <= most, "chunked {chunked}: {len} bytes took {peak}");
    }
}

/// Parse and convert `text` within `cap`, as the ingest routes do; the outcome, and the
/// most heap it took.
fn run(text: &str, cap: u64) -> (bool, u64) {
    let before = LIVE.load(SeqCst);
    PEAK.store(before, SeqCst);
    let mut budget = JsonBudget::new(cap, None);
    let parsed: Result<Extracted, _> = budget
        .parse(text.as_bytes())
        .and_then(|value| payload_from_json(value, &mut budget));
    let peak = PEAK.load(SeqCst) - before;
    let fits = match parsed {
        Ok(e) => {
            assert!(matches!(
                e.payload,
                IngestPayload::Documents(_) | IngestPayload::Batch(_)
            ));
            true
        }
        Err(_) => false,
    };
    (fits, peak)
}

#[test]
fn the_json_budget_covers_the_heap_and_stays_close_to_it() {
    let _turn = TURN.lock().unwrap_or_else(|e| e.into_inner());
    let list = |item: &str, n: usize| format!("[{}]", vec![item; n].join(","));
    let record = r#"{"id":123456,"title":"A reasonably long product title","description":"Some text that says what the product is, in a sentence or two, as a catalogue would.","price":19.99,"brand":"Acme","tags":["one","two","three"],"stock":42,"url":"https://shop.example/p/123456","in_stock":true}"#;
    let wide = format!(
        "{{{}}}",
        (0..300)
            .map(|i| format!("\"key{i:03}\":{i}"))
            .collect::<Vec<_>>()
            .join(",")
    );
    let shapes = [
        ("empty objects", list("{}", 20_000)),
        (
            "numbers",
            list(&format!("{{\"v\":{}}}", list("0", 50_000)), 4),
        ),
        (
            "nested arrays",
            list(&format!("{{\"v\":{}}}", list("[0]", 20_000)), 4),
        ),
        ("small objects", list(r#"{"a":1}"#, 20_000)),
        ("nested objects", list(r#"{"a":{"b":{"c":1}}}"#, 10_000)),
        ("wide objects", list(&wide, 200)),
        ("short strings", list(r#"{"a":"x","b":"y"}"#, 20_000)),
        (
            "one long string",
            format!("[{{\"content\":\"{}\"}}]", "x".repeat(2_000_000)),
        ),
        (
            "long joined text",
            format!("[{{\"a\":\"{}\"}}]", "x".repeat(2_000_000)),
        ),
        (
            "object title",
            list(&format!("{{\"title\":{}}}", list("0", 50_000)), 4),
        ),
        (
            "batch items",
            format!("{{\"items\":{}}}", list(r#"{"documents":[{}]}"#, 10_000)),
        ),
        ("records", list(record, 5_000)),
    ];
    for (name, text) in &shapes {
        // The least cap the body passes under is what was charged for it.
        let (mut low, mut high) = (0, 1 << 30);
        while high - low > 4096 {
            let cap = (low + high) / 2;
            if run(text, cap).0 {
                high = cap
            } else {
                low = cap
            }
        }
        let (fits, peak) = run(text, high);
        assert!(fits, "{name}");
        assert!(
            peak <= high + 4096,
            "{name}: heap {peak}, charged only {high}"
        );
        assert!(
            peak * 2 >= high,
            "{name}: heap {peak}, charged as much as {high}"
        );

        if *name == "records" {
            // A 100 MB export of ordinary records fits the default MAX_JSON_DECODED_MB.
            assert!(high * 100_000_000 / (text.len() as u64) < 768 * 1024 * 1024);
        }

        // Past the cap it stops there, however much would follow.
        let cap = high / 4;
        let (fits, peak) = run(text, cap);
        assert!(!fits, "{name}");
        assert!(
            peak <= cap + 4096,
            "{name}: heap {peak} under a cap of {cap}"
        );
    }
}
