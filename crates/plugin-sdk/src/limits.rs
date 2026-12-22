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

use serde_json::Value;

use crate::memory::MemoryLease;
use crate::{Document, PluginError};

/// Default of `PARSER_MAX_ROWS`.
pub const DEFAULT_MAX_ROWS: u64 = 1_000_000;

/// Default of `PARSER_MAX_DECODED_MB`, in bytes (640 MiB): a plain CSV of
/// [`DEFAULT_MAX_ROWS`] rows and three columns takes about 600. The documents built from
/// the values and the step output that carries them roughly double that at peak, which
/// keeps one step inside a 2 GiB worker.
pub const DEFAULT_MAX_DECODED_BYTES: u64 = 640 * 1024 * 1024;

/// Bounds on one decode. See the [module docs](self).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecodeLimits {
    /// Most rows (records, documents) one step may produce (`PARSER_MAX_ROWS`).
    pub max_rows: u64,
    /// Most memory the decoded values of one step may take, as estimated by
    /// [`decoded_size`] (`PARSER_MAX_DECODED_MB`).
    pub max_decoded_bytes: u64,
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

/// Estimated memory a decoded [`Value`] takes: one [`NODE_BYTES`] per node, plus
/// the text of strings and object keys. It is what [`DecodeLimits::max_decoded_bytes`]
/// is measured in.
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

/// Estimated memory a [`Document`] takes: the struct, its texts, its fields and its
/// metadata.
pub fn document_size(doc: &Document) -> u64 {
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
    let pair = |(k, v): (&String, &Value)| {
        std::mem::size_of::<String>() as u64 + k.len() as u64 + decoded_size(v)
    };
    DOCUMENT_BYTES
        + (doc.id.len() + doc.content.len()) as u64
        + texts
            .into_iter()
            .flatten()
            .map(|t| t.len() as u64)
            .sum::<u64>()
        + doc.fields.iter().map(pair).sum::<u64>()
        + meta.extra.iter().map(pair).sum::<u64>()
}

/// Memory one [`Document`] takes before its heap data.
pub const DOCUMENT_BYTES: u64 = std::mem::size_of::<Document>() as u64;

/// How much of the worker's memory pool one decoded byte takes: the values, then the
/// documents and the serialized output built from them (see
/// [`DEFAULT_MAX_DECODED_BYTES`]).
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
#[derive(Debug)]
pub struct DecodeBudget {
    limits: DecodeLimits,
    label: &'static str,
    rows: u64,
    bytes: u64,
    memory: MemoryLease,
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
        let wanted = self.bytes.saturating_mul(POOL_FACTOR);
        if wanted > self.leased {
            let least = self.leased.clamp(FIRST_LEASE_STEP, LEASE_STEP);
            let more = (wanted - self.leased).max(least);
            self.memory.grow_blocking(more)?;
            self.leased = self.leased.saturating_add(more);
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
        let string = std::mem::size_of::<String>() as u64;
        assert_eq!(
            document_size(&doc),
            DOCUMENT_BYTES + 3 + 100 + 4 + (string + 1 + NODE_BYTES + 2)
        );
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
