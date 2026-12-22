//! Operator-level bounds on what one parsing step may decode.
//!
//! Parsers turn compact input into values and documents held in the worker's memory,
//! which every activity on the task queue shares. A few-KB Parquet file with one
//! run-length encoded column can hold a billion rows, and an 11 KB workbook can repeat
//! one long string into gigabytes, so the upload size bounds nothing. [`DecodeLimits`] caps
//! the rows a step may produce and the memory its decoded values may take. The
//! worker sets them from `PARSER_MAX_ROWS` and `PARSER_MAX_DECODED_MB`; a pipeline
//! cannot raise them (its `max_rows` / `max_records` only lower the row count, and
//! keep their meaning: truncate). Going over a limit fails the step as
//! [`PluginError::InvalidInput`]: nothing is truncated, so nothing is silently lost.

use std::fmt::Write as _;

use serde_json::{Number, Value};

use crate::memory::MemoryLease;
use crate::{Document, PluginError};

/// Default of `PARSER_MAX_ROWS`.
pub const DEFAULT_MAX_ROWS: u64 = 1_000_000;

/// Default of `PARSER_MAX_DECODED_MB`, in bytes (704 MiB). A step may then hold 1,760 MiB
/// of real memory ([`DecodeLimits::max_memory`]), the most a 2 GiB worker has room for.
pub const DEFAULT_MAX_DECODED_BYTES: u64 = 704 * 1024 * 1024;

/// Bounds on one decode. See the [module docs](self).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecodeLimits {
    /// Most rows (records, documents) one step may produce (`PARSER_MAX_ROWS`).
    pub max_rows: u64,
    /// Most decoded data of one step, in the unit of [`decoded_size`]: text and value
    /// nodes, without what the allocator adds (`PARSER_MAX_DECODED_MB`). What is measured
    /// in real memory instead has its own limit, [`DecodeLimits::max_memory`].
    pub max_decoded_bytes: u64,
}

impl DecodeLimits {
    /// Most real memory one step may hold: two and a half times
    /// [`DecodeLimits::max_decoded_bytes`].
    ///
    /// The two units are kept apart because no factor turns one into the other: a record
    /// of one number takes ten times its decoded size, a long text takes just its size. In
    /// one unit, either the first would pass far over the worker's memory, or the second
    /// would be refused with most of it free.
    pub fn max_memory(&self) -> u64 {
        self.max_decoded_bytes.saturating_mul(5) / 2
    }
}

impl Default for DecodeLimits {
    fn default() -> Self {
        Self {
            max_rows: DEFAULT_MAX_ROWS,
            max_decoded_bytes: DEFAULT_MAX_DECODED_BYTES,
        }
    }
}

/// Memory one decoded value node takes before its heap data.
pub const NODE_BYTES: u64 = std::mem::size_of::<Value>() as u64;

/// Size of a decoded [`Value`]: one [`NODE_BYTES`] per node, plus the text of strings
/// and object keys. It is what [`DecodeLimits::max_decoded_bytes`] is measured in.
///
/// Not what the allocator hands out: maps are allocated by the node and texts by the
/// block (see [`map_memory`], [`text_memory`]). [`DecodeBudget::add_bytes`] draws twice
/// this size from the worker's memory, which suits texts and wide objects but is several
/// times too little for small records: count those with [`DecodeBudget::hold`] and
/// [`DecodeBudget::hold_document`].
pub fn decoded_size(value: &Value) -> u64 {
    match value {
        Value::String(s) => NODE_BYTES + s.len() as u64,
        Value::Array(items) => NODE_BYTES + items.iter().map(decoded_size).sum::<u64>(),
        Value::Object(map) => {
            NODE_BYTES
                + map
                    .iter()
                    .map(|(k, v)| {
                        std::mem::size_of::<String>() as u64 + k.len() as u64 + decoded_size(v)
                    })
                    .sum::<u64>()
        }
        _ => NODE_BYTES,
    }
}

/// Memory the heap block of a text of `len` bytes takes: malloc adds a header of 8 bytes
/// and hands out multiples of 16, 32 at least.
pub fn text_memory(len: usize) -> u64 {
    if len == 0 {
        return 0;
    }
    (len as u64)
        .saturating_add(8)
        .checked_next_multiple_of(16)
        .map_or(u64::MAX, |n| n.max(32))
}

/// Memory the nodes of a JSON object of `entries` entries take, without the texts and
/// nested values they point to.
///
/// The map is a B-tree whose nodes have room for eleven entries, all allocated at once:
/// an object of one key takes as much as one of eleven. Entries come in order (a file's
/// columns, the keys of a spilled output), and a full node is then split seven entries
/// after the last split, so larger objects have about seven entries per node.
pub fn map_memory(entries: usize) -> u64 {
    const FULL: u64 = 11;
    const LEAF: u64 =
        FULL * (std::mem::size_of::<String>() + std::mem::size_of::<Value>()) as u64 + 24;
    const INNER: u64 = LEAF + (FULL + 1) * std::mem::size_of::<usize>() as u64;
    match entries as u64 {
        0 => 0,
        n if n <= FULL => LEAF,
        n => {
            let leaves = 1 + (n - FULL).div_ceil(7);
            leaves * LEAF + leaves.div_ceil(7) * INNER
        }
    }
}

/// Memory one more entry adds to a map of `entries` entries.
pub fn map_growth(entries: usize) -> u64 {
    match entries {
        0 => map_memory(1),
        1..11 => 0,
        n => map_memory(n + 1) - map_memory(n),
    }
}

/// Memory of an array of `len` values allocated at its size.
pub fn array_memory(len: usize) -> u64 {
    room_memory::<Value>(len, len)
}

/// Memory of an array of `len` values filled one by one, as `serde_json` reads it.
pub fn grown_array_memory(len: usize) -> u64 {
    grown_vec_memory::<Value>(len)
}

/// Memory of a [`Vec`] of `len` items filled one by one: it starts with room for four and
/// doubles.
pub fn grown_vec_memory<T>(len: usize) -> u64 {
    match len {
        0 => 0,
        // Past the largest power of two, no such vector exists.
        _ => room_memory::<T>(len, len.checked_next_power_of_two().unwrap_or(len).max(4)),
    }
}

/// Memory of a [`Vec`] of `len` items with room for `capacity`.
///
/// Most of the unused end of a large one is never touched. What is resident of it was
/// measured with glibc, over many JSON arrays of 1,025 to 300,000 items: about 512 items.
fn room_memory<T>(len: usize, capacity: usize) -> u64 {
    const TOUCHED: usize = 512;
    let items = capacity.min(len.saturating_add(TOUCHED));
    text_memory(items.saturating_mul(std::mem::size_of::<T>()))
}

/// Memory of `items` as they are allocated.
fn kept_array_memory(items: &Vec<Value>) -> u64 {
    room_memory::<Value>(items.len(), items.capacity())
}

/// How the memory of an array is counted, before the heap data of its items.
type ArrayMemory = fn(&Vec<Value>) -> u64;

/// Heap memory `value` takes beside its own node, with the spare room of its arrays.
pub fn value_memory(value: &Value) -> u64 {
    value_memory_with(value, kept_array_memory)
}

fn value_memory_with(value: &Value, array: ArrayMemory) -> u64 {
    match value {
        Value::String(s) => text_memory(s.len()),
        Value::Array(items) => {
            let nested = items.iter().map(|v| value_memory_with(v, array));
            array(items) + nested.sum::<u64>()
        }
        Value::Object(map) => fields_memory(map.len(), map.iter(), array),
        _ => 0,
    }
}

/// [`object_memory`] with the spare room of arrays, as in [`value_memory`].
fn fields_memory<'a>(
    len: usize,
    entries: impl Iterator<Item = (&'a String, &'a Value)>,
    array: ArrayMemory,
) -> u64 {
    let texts = entries.map(|(k, v)| text_memory(k.len()) + value_memory_with(v, array));
    map_memory(len) + texts.sum::<u64>()
}

/// About how long the JSON of `value` is.
fn json_len(value: &Value) -> u64 {
    match value {
        Value::Null | Value::Bool(_) => 5,
        Value::Number(n) => number_json_len(n),
        Value::String(s) => s.len() as u64 + 3,
        Value::Array(items) => 2 + items.iter().map(json_len).sum::<u64>(),
        Value::Object(map) => fields_json_len(map.iter()),
    }
}

/// How long a number and the comma after it are. A large array is mostly numbers, so a guess
/// for all of them would be far off: `7,`, `0.0065342459,` or `0.4242424242424242,`.
fn number_json_len(n: &Number) -> u64 {
    /// Counts what is written to it.
    struct Length(u64);
    impl std::fmt::Write for Length {
        fn write_str(&mut self, text: &str) -> std::fmt::Result {
            self.0 += text.len() as u64;
            Ok(())
        }
    }
    let digits = |n: u64| u64::from(n.checked_ilog10().unwrap_or(0)) + 2;
    if let Some(n) = n.as_u64() {
        return digits(n);
    }
    if let Some(n) = n.as_i64() {
        return digits(n.unsigned_abs()) + 1;
    }
    // Only writing a float tells how many digits it takes. Nothing is allocated, and
    // `Length` never fails.
    let mut length = Length(1);
    let _ = write!(length, "{n}");
    length.0
}

fn fields_json_len<'a>(entries: impl Iterator<Item = (&'a String, &'a Value)>) -> u64 {
    2 + entries
        .map(|(k, v)| k.len() as u64 + 4 + json_len(v))
        .sum::<u64>()
}

/// Heap memory `value` takes beside its own node.
fn heap_memory(value: &Value) -> u64 {
    match value {
        Value::String(s) => text_memory(s.len()),
        Value::Array(items) => items.iter().map(|v| NODE_BYTES + heap_memory(v)).sum(),
        Value::Object(map) => object_memory(map.len(), map.iter()),
        _ => 0,
    }
}

/// Heap memory a map of `len` `entries` takes.
fn object_memory<'a>(len: usize, entries: impl Iterator<Item = (&'a String, &'a Value)>) -> u64 {
    let texts = entries.map(|(k, v)| text_memory(k.len()) + heap_memory(v));
    map_memory(len) + texts.sum::<u64>()
}

/// Memory a [`Document`] takes, as the allocator hands it out: the struct, its texts, its
/// fields and its metadata.
pub fn document_size(doc: &Document) -> u64 {
    let meta = &doc.meta;
    DOCUMENT_BYTES
        + document_texts(doc)
            .map(|t| text_memory(t.len()))
            .sum::<u64>()
        + object_memory(doc.fields.len(), doc.fields.iter())
        + object_memory(meta.extra.len(), meta.extra.iter())
}

/// The texts of a document beside its fields and extra metadata.
fn document_texts(doc: &Document) -> impl Iterator<Item = &String> {
    let meta = &doc.meta;
    let texts = [
        &doc.title,
        &meta.source,
        &meta.filename,
        &meta.mime,
        &meta.section,
        &meta.parent_id,
        &meta.language,
    ];
    texts.into_iter().flatten().chain([&doc.id, &doc.content])
}

/// [`document_size`] with the spare room of the arrays in its fields
/// ([`value_memory`]), which many small arrays make most of the document.
pub fn document_memory(doc: &Document) -> u64 {
    document_memory_with(doc, kept_array_memory)
}

/// [`document_memory`] of `doc` once read back from its JSON.
fn read_document_memory(doc: &Document) -> u64 {
    document_memory_with(doc, |items| grown_array_memory(items.len()))
}

fn document_memory_with(doc: &Document, array: ArrayMemory) -> u64 {
    DOCUMENT_BYTES
        + document_texts(doc)
            .map(|t| text_memory(t.len()))
            .sum::<u64>()
        + fields_memory(doc.fields.len(), doc.fields.iter(), array)
        + fields_memory(doc.meta.extra.len(), doc.meta.extra.iter(), array)
}

/// About how long the JSON of a document is before its texts and fields: the names around
/// them.
pub const DOCUMENT_JSON_BYTES: u64 = 90;

/// About how long the JSON of `doc` is.
fn document_json_len(doc: &Document) -> u64 {
    DOCUMENT_JSON_BYTES
        + document_texts(doc).map(|t| t.len() as u64).sum::<u64>()
        + fields_json_len(doc.fields.iter())
        + fields_json_len(doc.meta.extra.iter())
}

/// Memory one [`Document`] takes before its heap data.
pub const DOCUMENT_BYTES: u64 = std::mem::size_of::<Document>() as u64;

/// How much of the worker's memory pool one byte of [`DecodeBudget::add_bytes`] takes:
/// map nodes are half empty, small texts take a whole block, and the input is still held
/// next to what is built from it.
const POOL_FACTOR: u64 = 2;

/// The memory lease grows by at least this much at a time, so a decode loop does not
/// take the pool's lock for every value.
const LEASE_STEP: u64 = 1024 * 1024;

/// Least growth of a small decode, which doubles up to [`LEASE_STEP`]: a few rows must
/// not ask for more than the share every step has
/// ([`crate::MemoryPool::small_share`]).
const FIRST_LEASE_STEP: u64 = 64 * 1024;

/// The running tally of one decode against its [`DecodeLimits`] and, inside a worker,
/// against the memory all its steps share.
///
/// It counts in one of two units. [`DecodeBudget::add_bytes`] counts decoded data, which
/// only grows, against `PARSER_MAX_DECODED_MB`, and draws twice that from the pool.
/// [`DecodeBudget::hold`], [`DecodeBudget::release`] and [`DecodeBudget::hold_document`]
/// follow the memory the step really holds, against [`DecodeLimits::max_memory`], and draw
/// just that: what record formats use, whose small records are mostly map nodes.
#[derive(Debug)]
pub struct DecodeBudget {
    limits: DecodeLimits,
    label: &'static str,
    rows: u64,
    bytes: u64,
    /// Memory held now.
    held: u64,
    /// Memory the documents built take when the next step reads them back.
    read_back: u64,
    memory: MemoryLease,
    /// The most `held` has been, rounded up: what was drawn from the pool. It is not
    /// given back when `held` goes down, for the allocator seldom gives it back either.
    leased: u64,
}

impl DecodeBudget {
    /// A fresh tally. `label` (the plugin name) prefixes the errors.
    pub fn new(limits: DecodeLimits, label: &'static str) -> Self {
        Self {
            limits,
            label,
            rows: 0,
            bytes: 0,
            held: 0,
            read_back: 0,
            memory: MemoryLease::unlimited(),
            leased: 0,
        }
    }

    /// Also draw the decoded bytes from the step's share of the worker's memory
    /// ([`crate::ActivityContext::memory`]). [`DecodeBudget::add_bytes`] may then block
    /// while other steps hold it, so decode inside [`crate::run_blocking`].
    pub fn with_memory(mut self, memory: MemoryLease) -> Self {
        self.memory = memory;
        self
    }

    /// Fail unless a payload of `rows` rows in total stays within the row limit.
    /// Does not count them: for an up-front check against a declared row count.
    pub fn check_rows(&self, rows: u64) -> Result<(), PluginError> {
        if rows > self.limits.max_rows {
            return Err(self.too_many_rows());
        }
        Ok(())
    }

    /// Count `n` more rows, failing past the row limit.
    pub fn add_rows(&mut self, n: u64) -> Result<(), PluginError> {
        self.rows = self.rows.saturating_add(n);
        if self.rows > self.limits.max_rows {
            return Err(self.too_many_rows());
        }
        Ok(())
    }

    /// Fail unless `n` more bytes would still fit. Does not count them: for a cheap
    /// lower bound checked before the expensive decode.
    pub fn check_bytes(&self, n: u64) -> Result<(), PluginError> {
        if self.bytes.saturating_add(n) > self.limits.max_decoded_bytes {
            return Err(self.too_large());
        }
        Ok(())
    }

    /// Count `n` more decoded bytes, failing past the size limit.
    pub fn add_bytes(&mut self, n: u64) -> Result<(), PluginError> {
        self.bytes = self.bytes.saturating_add(n);
        if self.bytes > self.limits.max_decoded_bytes {
            return Err(self.too_large());
        }
        self.hold(n.saturating_mul(POOL_FACTOR))
    }

    /// Fail unless `n` more bytes of real memory would still fit. Does not count them.
    pub fn check_memory(&self, n: u64) -> Result<(), PluginError> {
        if self.held.saturating_add(n) > self.limits.max_memory() {
            return Err(self.too_much_memory());
        }
        Ok(())
    }

    /// Count `n` bytes of real memory the step is about to hold, failing past what one
    /// step may ([`DecodeLimits::max_memory`]).
    pub fn hold(&mut self, n: u64) -> Result<(), PluginError> {
        self.check_memory(n)?;
        self.held += n;
        if self.held > self.leased {
            let least = self.leased.clamp(FIRST_LEASE_STEP, LEASE_STEP);
            let more = (self.held - self.leased).max(least);
            self.memory.grow_blocking(more)?;
            self.leased = self.leased.saturating_add(more);
        }
        Ok(())
    }

    /// Count `n` bytes the step holds and has already drawn from the pool, such as its
    /// input. Once released, what comes next takes their place.
    pub fn hold_leased(&mut self, n: u64) -> Result<(), PluginError> {
        self.leased = self.leased.saturating_add(n);
        self.hold(n)
    }

    /// `n` bytes counted by [`DecodeBudget::hold`] were freed.
    pub fn release(&mut self, n: u64) {
        self.held = self.held.saturating_sub(n);
    }

    /// Memory held now.
    pub fn held(&self) -> u64 {
        self.held
    }

    /// Count the memory of a document built. The next step reads all of them back next to
    /// their JSON, so documents that would not fit there are refused here, where the error
    /// can still say why.
    pub fn hold_document(&mut self, doc: &Document) -> Result<(), PluginError> {
        let read_back = read_document_memory(doc).saturating_add(document_json_len(doc));
        self.check_documents(read_back)?;
        self.read_back = self.read_back.saturating_add(read_back);
        self.hold(document_memory(doc))
    }

    /// Fail unless documents that take `n` more bytes, their JSON included, could still be
    /// built. Does not count them.
    pub fn check_documents(&self, n: u64) -> Result<(), PluginError> {
        if self.read_back.saturating_add(n) > self.limits.max_memory() {
            return Err(self.too_much_memory());
        }
        Ok(())
    }

    /// Count one more document: a row, and the memory it takes ([`document_size`]).
    pub fn add_document(&mut self, doc: &Document) -> Result<(), PluginError> {
        self.add_rows(1)?;
        self.add_bytes(document_size(doc))
    }

    /// Bytes counted so far.
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Rows counted so far.
    pub fn rows(&self) -> u64 {
        self.rows
    }

    fn too_many_rows(&self) -> PluginError {
        PluginError::InvalidInput(format!(
            "{}: the payload holds more than {} rows, the most this worker decodes in one \
             step (PARSER_MAX_ROWS); nothing was indexed. Split the file, or ask the \
             operator to raise the limit",
            self.label, self.limits.max_rows
        ))
    }

    fn too_large(&self) -> PluginError {
        PluginError::InvalidInput(format!(
            "{}: the payload takes more than {} MiB once decoded, the most this worker \
             decodes in one step (PARSER_MAX_DECODED_MB); nothing was indexed. Split the \
             file, or ask the operator to raise the limit",
            self.label,
            self.limits.max_decoded_bytes.div_ceil(1024 * 1024)
        ))
    }

    fn too_much_memory(&self) -> PluginError {
        PluginError::InvalidInput(format!(
            "{}: the payload takes more than {} MiB of memory once decoded, the most this \
             worker gives one step (2.5 times PARSER_MAX_DECODED_MB); nothing was indexed. \
             Split the file, or ask the operator to raise the limit",
            self.label,
            self.limits.max_memory().div_ceil(1024 * 1024)
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn decoded_size_counts_nodes_and_text() {
        assert_eq!(decoded_size(&json!(null)), NODE_BYTES);
        assert_eq!(decoded_size(&json!("abc")), NODE_BYTES + 3);
        assert_eq!(decoded_size(&json!([1, 2])), 3 * NODE_BYTES);
        let string = std::mem::size_of::<String>() as u64;
        assert_eq!(
            decoded_size(&json!({"ab": "c"})),
            NODE_BYTES + string + 2 + NODE_BYTES + 1
        );
    }

    #[test]
    fn a_document_counts_its_texts_fields_and_metadata() {
        let empty = document_size(&Document::default());
        assert_eq!(empty, DOCUMENT_BYTES);
        let mut doc = Document {
            title: Some("abc".into()),
            content: "x".repeat(100),
            ..Default::default()
        };
        doc.fields.insert("k".into(), json!("vv"));
        doc.meta.section = Some("four".into());
        // Four short texts of one 32-byte block each, a longer one, and one map node.
        assert_eq!(
            document_size(&doc),
            DOCUMENT_BYTES + 4 * 32 + 112 + map_memory(1)
        );
        doc.meta.extra.insert("k".into(), json!({"a": [1, 2]}));
        assert_eq!(
            document_size(&doc),
            DOCUMENT_BYTES + 6 * 32 + 112 + 3 * map_memory(1) + 2 * NODE_BYTES
        );
    }

    #[test]
    fn an_object_takes_whole_map_nodes() {
        assert_eq!(map_memory(0), 0);
        // Eleven entries of 56 bytes and the node's own fields, in a 640-byte block.
        assert_eq!(map_memory(1), 640);
        assert_eq!(map_memory(11), 640);
        // The twelfth splits the node in two, under a parent with twelve edges.
        assert_eq!(map_memory(12), 2 * 640 + 736);
        // Splits at 12, 19 and 26 entries.
        assert_eq!(map_memory(30), 4 * 640 + 736);
    }

    #[test]
    fn a_text_takes_a_whole_block() {
        for (len, memory) in [(0, 0), (1, 32), (24, 32), (25, 48), (1000, 1008)] {
            assert_eq!(text_memory(len), memory, "{len}");
        }
    }

    #[test]
    fn a_budget_leases_the_most_it_held_at_once() {
        use crate::memory::MemoryPool;
        const MIB: u64 = 1024 * 1024;
        let lease = MemoryPool::new(1 << 40).lease(Default::default());
        let limits = DecodeLimits {
            max_decoded_bytes: 40 * MIB,
            ..DecodeLimits::default()
        };
        let mut budget = DecodeBudget::new(limits, "p").with_memory(lease.clone());
        // Leased by the worker already: it only counts towards the limit.
        budget.hold_leased(30 * MIB).unwrap();
        assert_eq!(lease.held(), 0);
        budget.hold(50 * MIB).unwrap();
        budget.release(50 * MIB);
        budget.hold(40 * MIB).unwrap();
        assert!((50 * MIB..52 * MIB).contains(&lease.held()));
        // 2.5 times the limit on what is decoded.
        assert_eq!(limits.max_memory(), 100 * MIB);
        budget.check_memory(30 * MIB).unwrap();
        for refused in [budget.check_memory(31 * MIB), budget.hold(31 * MIB)] {
            let message = refused.unwrap_err().to_string();
            assert!(message.contains("PARSER_MAX_DECODED_MB"), "{message}");
        }
    }

    #[test]
    fn documents_must_fit_next_to_their_json() {
        const MIB: u64 = 1024 * 1024;
        let limits = DecodeLimits {
            max_decoded_bytes: 4 * MIB,
            ..DecodeLimits::default()
        };
        let doc = Document {
            content: "x".repeat(MIB as usize),
            ..Default::default()
        };
        let mut budget = DecodeBudget::new(limits, "p");
        // Ten MiB hold ten of them alone, and four with their JSON.
        for _ in 0..4 {
            budget.hold_document(&doc).unwrap();
        }
        assert!(budget.held() < 5 * MIB);
        assert!(budget.hold_document(&doc).is_err());
    }

    #[test]
    fn a_growing_array_counts_the_room_it_keeps() {
        let read = |len: usize| -> Value {
            let array = vec![json!(1); len];
            serde_json::from_str(&json!(array).to_string()).unwrap()
        };
        // Items counted for arrays read one item at a time: all the room of a small one, and
        // the part of a large one that is resident.
        for (len, items) in [
            (1, 4),
            (9, 16),
            (1_024, 1_024),
            (1_025, 1_537),
            (1_100, 1_612),
            (1_536, 2_048),
            (2_049, 2_561),
            (20_000, 20_512),
        ] {
            let memory = value_memory(&read(len));
            assert_eq!(memory, grown_array_memory(len), "{len} items");
            assert_eq!(memory, text_memory(items * 32), "{len} items");
            // Allocated at its size, an array takes nothing more.
            let mut exact = Vec::with_capacity(len);
            exact.resize(len, json!(1));
            assert_eq!(value_memory(&Value::Array(exact)), array_memory(len));
        }
        assert_eq!(value_memory(&json!([])), 0);
    }

    #[test]
    fn documents_with_large_arrays_count_what_reading_them_back_takes() {
        // Allocated at its size here, the array doubles in the next step.
        let mut array = Vec::with_capacity(1_100);
        array.resize(1_100, json!(0.123_456_789_012_345_6));
        let mut doc = Document::default();
        doc.fields.insert("a".into(), Value::Array(array));
        let back = read_document_memory(&doc);
        assert!(back >= document_memory(&doc) + 512 * 32);
        let json = serde_json::to_string(&doc).unwrap().len() as u64;
        let counted = document_json_len(&doc);
        assert!(
            counted >= json && counted < json + json / 5,
            "{counted} {json}"
        );
    }

    #[test]
    fn numbers_count_the_length_they_are_written_with() {
        for number in [
            "0",
            "10",
            "-7",
            "18446744073709551615",
            "-9223372036854775808",
            "0.5",
            "-0.0",
            "-0.042499324",
            "0.1234567890123456",
            "1e-7",
            "1.5e300",
        ] {
            let n: Number = serde_json::from_str(number).unwrap();
            let written = serde_json::to_string(&n).unwrap().len() as u64;
            assert_eq!(number_json_len(&n), written + 1, "{number}");
        }
        // Embeddings, as models print them: eight significant digits.
        for len in [768, 1_536] {
            let numbers = (1..=len).map(|i| {
                let x = f64::from(i * 7_919 % 10_007) / 100_070.0 - 0.05;
                format!("{x:.9}").parse::<f64>().unwrap()
            });
            let mut doc = Document::default();
            doc.fields.insert("a".into(), numbers.collect());
            let json = serde_json::to_string(&doc).unwrap().len() as u64;
            let counted = document_json_len(&doc);
            assert!(counted.abs_diff(json) < json / 20, "{counted} {json}");
        }
    }

    #[test]
    fn a_budget_draws_from_the_shared_pool_and_a_neighbour_is_held_back() {
        use crate::memory::MemoryPool;
        use std::sync::Arc;
        let pool = MemoryPool::with_wait(4 * LEASE_STEP, std::time::Duration::from_millis(5));
        let lease = || pool.lease(Arc::default());
        let mut a = DecodeBudget::new(DecodeLimits::default(), "a").with_memory(lease());
        a.add_bytes(LEASE_STEP * 3 / 2).unwrap();
        assert_eq!(pool.used(), 3 * LEASE_STEP);
        let mut b = DecodeBudget::new(DecodeLimits::default(), "b").with_memory(lease());
        b.add_bytes(10).unwrap();
        let err = b.add_bytes(LEASE_STEP).unwrap_err();
        assert!(err.is_retryable(), "{err}");
        drop(a);
        b.add_bytes(1).unwrap();
    }

    #[test]
    fn a_small_decode_keeps_to_the_small_share() {
        use crate::memory::MemoryPool;
        use std::sync::Arc;
        let pool =
            MemoryPool::with_wait(8 * LEASE_STEP, std::time::Duration::ZERO).with_concurrency(4);
        let large = pool.lease(Arc::default());
        large.grow_blocking(pool.capacity()).unwrap();
        let mut b =
            DecodeBudget::new(DecodeLimits::default(), "b").with_memory(pool.lease(Arc::default()));
        for _ in 0..100 {
            b.add_bytes(1_000).unwrap();
        }
    }

    #[test]
    fn the_budget_fails_past_each_limit_and_not_at_it() {
        let limits = DecodeLimits {
            max_rows: 2,
            max_decoded_bytes: 10,
        };
        let mut b = DecodeBudget::new(limits, "x");
        b.add_rows(2).unwrap();
        assert!(
            matches!(b.add_rows(1), Err(PluginError::InvalidInput(m)) if m.contains("PARSER_MAX_ROWS"))
        );
        let mut b = DecodeBudget::new(limits, "x");
        b.check_rows(2).unwrap();
        assert!(b.check_rows(3).is_err());
        b.add_bytes(10).unwrap();
        assert!(b.check_bytes(1).is_err());
        assert!(
            matches!(b.add_bytes(1), Err(PluginError::InvalidInput(m)) if m.contains("PARSER_MAX_DECODED_MB"))
        );
    }
}
