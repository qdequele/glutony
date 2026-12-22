//! # `msgpack_parser` — MessagePack to flat documents
//!
//! Built-in `meili-ingest` plugin for MessagePack payloads. MessagePack is JSON
//! with a binary encoding, so this plugin decodes the payload to JSON values and
//! then hands them to the shared flattening rules of
//! [`json_flattener`](meili_ingest_plugin_json) — same dotted keys, same
//! id/title/content selection, same wrapper-key lookup.
//!
//! A payload may hold one value or several concatenated ones (the NDJSON analog):
//! * a single value → the `json_flattener` selection rules apply (top-level array
//!   → one document per element, wrapper object → its array, otherwise one document);
//! * several concatenated values → one document per value.
//!
//! Type mapping beyond the obvious: `bin` becomes a base64 string, map keys that
//! are not strings are stringified, and the standard timestamp extension (type
//! `-1`) becomes an RFC 3339 string. Any other extension becomes a base64 string.
//!
//! Configuration (all keys optional):
//!
//! | key              | default | meaning |
//! |------------------|---------|---------|
//! | `id_field`       | `id`    | flattened key holding the document id; generated as `<stem>_<index>` when absent |
//! | `content_fields` | all string leaves | flattened keys joined by a space into `content` (removed from `fields`) |
//! | `title_field`    | none    | flattened key mapped onto `title` (removed from `fields`) |
//! | `flatten_arrays` | `false` | flatten arrays of objects into `a.0.b` keys instead of keeping them as JSON arrays |
//! | `max_depth`      | `8`     | nesting depth beyond which objects are kept as-is |
//! | `max_records`    | none    | stop after this many documents (truncates) |
//!
//! Whatever the step says, the worker's [`DecodeLimits`] (`PARSER_MAX_ROWS`,
//! `PARSER_MAX_DECODED_MB`) bound what one payload may decode: a payload over either
//! fails the step as invalid input instead of being truncated. Each record is
//! measured by walking its bytes before it is decoded, so a record too large to fit
//! is refused before any of it is allocated, and becomes a document before the next
//! one is decoded.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::DateTime;
use std::sync::atomic::{AtomicBool, Ordering};

use meili_ingest_plugin_json::limits::{
    array_memory, grown_vec_memory, map_memory, text_memory, value_memory,
};
use meili_ingest_plugin_json::{
    DecodeBudget, DecodeLimits, DocumentBuilder, FlattenConfig, UniqueKeys, WRAPPER_KEYS, id_stem,
};
use meili_ingest_plugin_sdk::prelude::*;
use rmpv::Utf8String;
use rmpv::Value as Mp;
use serde::Deserialize;
use serde_json::{Map, Value};

/// Plugin name referenced by `steps[].plugin`.
pub const NAME: &str = "msgpack_parser";

/// The MessagePack extension type reserved for timestamps.
const EXT_TIMESTAMP: i8 = -1;

/// The MessagePack parser plugin. Construct with [`MsgpackParserPlugin::new`].
#[derive(Debug, Clone, Default)]
pub struct MsgpackParserPlugin {
    limits: DecodeLimits,
}

impl MsgpackParserPlugin {
    /// Create the plugin with the default [`DecodeLimits`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Create the plugin with the worker's [`DecodeLimits`].
    pub fn with_limits(limits: DecodeLimits) -> Self {
        Self { limits }
    }
}

/// Step configuration. Mirrors `json_flattener` plus `max_records`.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Config {
    id_field: String,
    content_fields: Option<Vec<String>>,
    title_field: Option<String>,
    flatten_arrays: bool,
    max_depth: usize,
    max_records: Option<usize>,
}

impl Default for Config {
    fn default() -> Self {
        let f = FlattenConfig::default();
        Self {
            id_field: f.id_field,
            content_fields: f.content_fields,
            title_field: f.title_field,
            flatten_arrays: f.flatten_arrays,
            max_depth: f.max_depth,
            max_records: None,
        }
    }
}

impl Config {
    fn parse(value: Value) -> Result<Self, PluginError> {
        if value.is_null() {
            return Ok(Self::default());
        }
        let cfg: Config = serde_json::from_value(value)
            .map_err(|e| PluginError::InvalidConfig(format!("{NAME}: {e}")))?;
        if cfg.max_records == Some(0) {
            return Err(PluginError::InvalidConfig(format!(
                "{NAME}: `max_records` must be greater than zero when set"
            )));
        }
        Ok(cfg)
    }

    /// The subset handed to the shared flattener, validated by its own rules.
    fn flatten(&self) -> Result<FlattenConfig, PluginError> {
        FlattenConfig::parse(serde_json::json!({
            "id_field": self.id_field,
            "content_fields": self.content_fields,
            "title_field": self.title_field,
            "flatten_arrays": self.flatten_arrays,
            "max_depth": self.max_depth,
        }))
        .map_err(|e| PluginError::InvalidConfig(format!("{NAME}: {e}")))
    }
}

/// Decode the standard timestamp extension into an RFC 3339 string.
///
/// The spec allows three widths: 4 bytes (seconds), 8 bytes (30-bit nanoseconds
/// then 34-bit seconds packed big-endian) and 12 bytes (nanoseconds then a signed
/// 64-bit seconds). Anything else is not a timestamp.
fn decode_timestamp(data: &[u8]) -> Option<String> {
    let (secs, nanos) = match data.len() {
        4 => (u32::from_be_bytes(data.try_into().ok()?) as i64, 0),
        8 => {
            let packed = u64::from_be_bytes(data.try_into().ok()?);
            (
                ((packed & 0x0000_0003_ffff_ffff) as i64),
                (packed >> 34) as u32,
            )
        }
        12 => {
            let nanos = u32::from_be_bytes(data[..4].try_into().ok()?);
            let secs = i64::from_be_bytes(data[4..].try_into().ok()?);
            (secs, nanos)
        }
        _ => return None,
    };
    DateTime::from_timestamp(secs, nanos).map(|dt| dt.to_rfc3339())
}

/// MessagePack `str` is not required to be valid UTF-8, so decode leniently
/// rather than dropping the value.
fn utf8_string(s: Utf8String) -> String {
    match s.as_str() {
        Some(valid) => valid.to_owned(),
        None => String::from_utf8_lossy(s.as_bytes()).into_owned(),
    }
}

/// Render a map key as a string: strings stay as they are, everything else is
/// rendered the way it would read in JSON. A key that then repeats another gets a
/// `_2`, `_3`, … suffix ([`UniqueKeys`]), so no entry is silently dropped.
fn map_key(key: Mp) -> String {
    match key {
        Mp::String(s) => utf8_string(s),
        other => match convert(other) {
            Value::String(s) => s,
            v => v.to_string(),
        },
    }
}

/// Convert a decoded MessagePack value into its JSON equivalent.
fn convert(value: Mp) -> Value {
    match value {
        Mp::Nil => Value::Null,
        Mp::Boolean(b) => Value::Bool(b),
        Mp::Integer(i) => i
            .as_i64()
            .map(Value::from)
            .or_else(|| i.as_u64().map(Value::from))
            .or_else(|| {
                i.as_f64()
                    .and_then(serde_json::Number::from_f64)
                    .map(Value::Number)
            })
            .unwrap_or(Value::Null),
        Mp::F32(f) => serde_json::Number::from_f64(f as f64).map_or(Value::Null, Value::Number),
        Mp::F64(f) => serde_json::Number::from_f64(f).map_or(Value::Null, Value::Number),
        Mp::String(s) => Value::String(utf8_string(s)),
        Mp::Binary(b) => Value::String(BASE64.encode(b)),
        Mp::Array(items) => {
            // `collect` would keep the allocation of `items`, which is larger.
            let mut out = Vec::with_capacity(items.len());
            out.extend(items.into_iter().map(convert));
            Value::Array(out)
        }
        Mp::Map(entries) => {
            let mut out = Map::with_capacity(entries.len());
            let mut keys = UniqueKeys::default();
            for (k, v) in entries {
                // Integer 7 and string "7" both render as "7": keep both.
                keys.insert(&mut out, map_key(k), convert(v));
            }
            Value::Object(out)
        }
        Mp::Ext(tag, data) => {
            if tag == EXT_TIMESTAMP
                && let Some(ts) = decode_timestamp(&data)
            {
                Value::String(ts)
            } else {
                Value::String(BASE64.encode(data))
            }
        }
    }
}

/// Memory of one value read, before its heap data.
const SOURCE_BYTES: u64 = std::mem::size_of::<Mp>() as u64;

/// Value nodes walked between two cancellation checks while measuring.
const CANCEL_EVERY_NODES: u64 = 1 << 16;

/// Base64 length of `n` bytes.
fn base64_len(n: u64) -> u64 {
    n.div_ceil(3) * 4
}

/// Memory of an array of `n` items in the JSON value, and of the spare room of the one
/// read: its items count for themselves.
fn items_memory(n: usize) -> u64 {
    array_memory(n) + grown_vec_memory::<Mp>(n) - n as u64 * SOURCE_BYTES
}

/// A MessagePack value found by [`measure_value`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Measured {
    /// Bytes it takes in the payload.
    len: usize,
    /// Memory of the value read and of the JSON value converted from it, which exist
    /// together: a little more than it really takes.
    memory: u64,
}

/// Find the end of the first MessagePack value of `data` and the memory it takes once
/// decoded, by walking its markers without allocating anything. With a `budget`, fails
/// as soon as the value cannot fit in it, so a huge value is refused before it is
/// decoded. `Ok(None)` when the bytes end before the value does, or hold a marker
/// MessagePack never uses.
fn measure_value(
    data: &[u8],
    budget: Option<&DecodeBudget>,
    cancelled: &AtomicBool,
) -> Result<Option<Measured>, PluginError> {
    let check = |memory| budget.map_or(Ok(()), |b| b.check_memory(memory));
    let mut pos = 0usize;
    // Big-endian length of `width` bytes at `pos`.
    let read_len = |pos: &mut usize, width: usize| -> Option<u64> {
        let bytes = data.get(*pos..*pos + width)?;
        *pos += width;
        Some(bytes.iter().fold(0u64, |acc, b| (acc << 8) | u64::from(*b)))
    };
    let mut pending: u64 = 1;
    let mut memory: u64 = 0;
    let mut nodes: u64 = 0;
    while pending > 0 {
        pending -= 1;
        nodes += 1;
        if nodes.is_multiple_of(CANCEL_EVERY_NODES) {
            if cancelled.load(Ordering::Relaxed) {
                return Err(PluginError::Cancelled);
            }
            check(memory)?;
        }
        let Some(&marker) = data.get(pos) else {
            return Ok(None);
        };
        pos += 1;
        memory += SOURCE_BYTES;
        // Payload bytes to skip, and the decoded text they add.
        let (skip, text): (u64, u64) = match marker {
            0x00..=0x7f | 0xe0..=0xff | 0xc0 | 0xc2 | 0xc3 => (0, 0),
            0x80..=0x8f => {
                let n = marker & 0x0f;
                pending += 2 * u64::from(n);
                memory += map_memory(n.into());
                (0, 0)
            }
            0x90..=0x9f => {
                let n = marker & 0x0f;
                pending += u64::from(n);
                memory += items_memory(n.into());
                (0, 0)
            }
            0xa0..=0xbf => {
                let n = u64::from(marker & 0x1f);
                (n, n)
            }
            0xc4..=0xc6 => {
                let Some(n) = read_len(&mut pos, 1 << (marker - 0xc4)) else {
                    return Ok(None);
                };
                (n, base64_len(n))
            }
            0xc7..=0xc9 => {
                let Some(n) = read_len(&mut pos, 1 << (marker - 0xc7)) else {
                    return Ok(None);
                };
                // The type byte, then the data; rendered as base64 or a timestamp.
                (n + 1, base64_len(n).max(40))
            }
            0xca => (4, 0),
            0xcb => (8, 0),
            0xcc..=0xcf => (1 << (marker - 0xcc), 0),
            0xd0..=0xd3 => (1 << (marker - 0xd0), 0),
            0xd4..=0xd8 => {
                let n = 1u64 << (marker - 0xd4);
                (n + 1, base64_len(n).max(40))
            }
            0xd9..=0xdb => {
                let Some(n) = read_len(&mut pos, 1 << (marker - 0xd9)) else {
                    return Ok(None);
                };
                (n, n)
            }
            0xdc | 0xdd => {
                let Some(n) = read_len(&mut pos, if marker == 0xdc { 2 } else { 4 }) else {
                    return Ok(None);
                };
                // More items than bytes is refused below: the count is a `usize`.
                pending += n;
                memory = memory.saturating_add(items_memory(n as usize));
                (0, 0)
            }
            0xde | 0xdf => {
                let Some(n) = read_len(&mut pos, if marker == 0xde { 2 } else { 4 }) else {
                    return Ok(None);
                };
                pending += 2 * n;
                memory = memory.saturating_add(map_memory(n as usize));
                (0, 0)
            }
            // Never used by MessagePack.
            0xc1 => return Ok(None),
        };
        let Some(end) = usize::try_from(skip).ok().and_then(|s| pos.checked_add(s)) else {
            return Ok(None);
        };
        if end > data.len() {
            return Ok(None);
        }
        pos = end;
        // Once in the value read, once in the value converted.
        memory += text_memory(skip as usize) + text_memory(text as usize);
        // Every pending item takes at least one more byte: a count past the bytes
        // left is a truncated value, not a reason to keep walking.
        if pending > (data.len() - pos) as u64 {
            return Ok(None);
        }
    }
    check(memory)?;
    Ok(Some(Measured { len: pos, memory }))
}

/// Where the records of a payload holding a single value are.
enum Records<'a> {
    /// The items of an array: how many, and the bytes they start at.
    Items(u64, &'a [u8]),
    /// The value itself.
    Value,
}

/// The count in the header of an array or a map, and the bytes after it. `short` is the
/// marker of an empty one, `wide` the marker of a count in two bytes, before that of a
/// count in four.
fn header(data: &[u8], short: u8, wide: u8) -> Option<(u64, &[u8])> {
    let (&marker, rest) = data.split_first()?;
    if marker & 0xf0 == short {
        return Some((u64::from(marker & 0x0f), rest));
    }
    if marker == wide {
        let (n, rest) = rest.split_first_chunk()?;
        return Some((u64::from(u16::from_be_bytes(*n)), rest));
    }
    if marker == wide + 1 {
        let (n, rest) = rest.split_first_chunk()?;
        return Some((u64::from(u32::from_be_bytes(*n)), rest));
    }
    None
}

/// The item count of the array at the start of `data`, and its items.
fn array_items(data: &[u8]) -> Option<(u64, &[u8])> {
    header(data, 0x90, 0xdc)
}

/// Find the records in the single value `data`, already walked once, as
/// [`select_roots`](meili_ingest_plugin_json::select_roots) picks them: a value behaves
/// like a JSON document, where an array or a wrapper object holds the records.
fn find_records<'a>(data: &'a [u8], cancelled: &AtomicBool) -> Result<Records<'a>, PluginError> {
    if let Some((n, items)) = array_items(data) {
        return Ok(Records::Items(n, items));
    }
    let Some((entries, mut rest)) = header(data, 0x80, 0xde) else {
        return Ok(Records::Value);
    };
    // The first entry of each wrapper key: a repeated key gets a suffix.
    let mut found: [Option<&[u8]>; WRAPPER_KEYS.len()] = Default::default();
    for _ in 0..entries {
        let Some(key) = measure_value(rest, None, cancelled)? else {
            return Ok(Records::Value);
        };
        let (key, after) = rest.split_at(key.len);
        let Some(value) = measure_value(after, None, cancelled)? else {
            return Ok(Records::Value);
        };
        // Longer than the wrapper keys, however they are written.
        if key.len() <= 16
            && let Ok(key) = rmpv::decode::read_value(&mut &key[..])
        {
            let key = map_key(key);
            if let Some(i) = WRAPPER_KEYS.iter().position(|k| *k == key) {
                found[i].get_or_insert(after);
            }
        }
        rest = &after[value.len..];
    }
    Ok(found
        .into_iter()
        .flatten()
        .find_map(array_items)
        .map_or(Records::Value, |(n, items)| Records::Items(n, items)))
}

/// Read the concatenated MessagePack values in the payload: all of them, or the
/// first `max_records` when set. Each record is counted against `budget` and measured
/// before it is decoded, then handed to `emit` with its memory
/// ([`value_memory`]) held by the budget.
fn decode_payload(
    data: &[u8],
    max_records: Option<usize>,
    budget: &mut DecodeBudget,
    cancelled: &AtomicBool,
    emit: &mut dyn FnMut(Value, &mut DecodeBudget) -> Result<(), PluginError>,
) -> Result<(), PluginError> {
    if data.is_empty() {
        return Err(PluginError::InvalidInput(format!(
            "{NAME}: payload is empty"
        )));
    }
    let invalid = |count: usize, rest: &[u8], why: &dyn std::fmt::Display| {
        let offset = data.len() - rest.len();
        PluginError::InvalidInput(format!(
            "{NAME}: invalid MessagePack after {count} value(s) at byte {offset}: {why}"
        ))
    };
    const TRUNCATED: &str = "the value is truncated or uses a reserved marker";
    let first =
        measure_value(data, None, cancelled)?.ok_or_else(|| invalid(0, data, &TRUNCATED))?;
    // Several concatenated values are already one record each.
    let (mut rest, mut left) = (data, None);
    if first.len == data.len()
        && let Records::Items(n, items) = find_records(data, cancelled)?
    {
        let wanted = max_records.map_or(n, |max| n.min(max as u64));
        budget.check_rows(wanted)?;
        (rest, left) = (items, Some(n));
    }
    let mut count = 0usize;
    while left.map_or(!rest.is_empty(), |n| (count as u64) < n) {
        if cancelled.load(Ordering::Relaxed) {
            return Err(PluginError::Cancelled);
        }
        if max_records.is_some_and(|max| count >= max) {
            break;
        }
        budget.add_rows(1)?;
        let measured = measure_value(rest, Some(budget), cancelled)?
            .ok_or_else(|| invalid(count, rest, &TRUNCATED))?;
        budget.hold(measured.memory)?;
        let mut after = rest;
        let value = rmpv::decode::read_value(&mut after).map_err(|e| invalid(count, rest, &e))?;
        let value = convert(value);
        budget.release(measured.memory);
        budget.hold(value_memory(&value))?;
        emit(value, budget)?;
        rest = after;
        count += 1;
    }
    Ok(())
}

#[async_trait]
impl Plugin for MsgpackParserPlugin {
    fn manifest(&self) -> PluginManifest {
        PluginManifest::new(NAME, env!("CARGO_PKG_VERSION"))
            .description(
                "Decodes MessagePack payloads (one value, or several concatenated) into \
                 documents with dotted-key fields, using the same rules as json_flattener.",
            )
            .accepts([InputKind::Bytes])
            .produces(OutputKind::Documents)
            .content_types(["application/vnd.msgpack", "application/x-msgpack"])
            .config_schema(serde_json::json!({
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "id_field": {
                        "type": "string",
                        "default": "id",
                        "description": "Flattened key holding the document id. Generated as <filename stem>_<index> when absent."
                    },
                    "content_fields": {
                        "type": ["array", "null"],
                        "items": {"type": "string"},
                        "default": null,
                        "description": "Flattened keys joined by a space into `content` (removed from fields). Defaults to every string leaf."
                    },
                    "title_field": {
                        "type": ["string", "null"],
                        "default": null,
                        "description": "Flattened key mapped onto `title` (removed from fields)."
                    },
                    "flatten_arrays": {
                        "type": "boolean",
                        "default": false,
                        "description": "Flatten arrays of objects into a.0.b keys. Arrays of scalars are always kept as arrays."
                    },
                    "max_depth": {
                        "type": "integer",
                        "minimum": 1,
                        "default": 8,
                        "description": "Nesting depth beyond which objects are kept as JSON values."
                    },
                    "max_records": {
                        "type": ["integer", "null"],
                        "minimum": 1,
                        "default": null,
                        "description": "Stop after this many documents. The worker's PARSER_MAX_ROWS still applies."
                    }
                }
            }))
    }

    async fn execute(
        &self,
        ctx: &ActivityContext,
        input: PluginInput,
        config: Value,
    ) -> Result<PluginOutput, PluginError> {
        let cfg = Config::parse(config)?;
        let flatten = cfg.flatten()?;
        let mut blob = input.into_bytes()?;
        ctx.check_cancelled()?;

        let stem = id_stem(&blob, "msgpack");
        let meta = DocumentMeta {
            source: blob.filename.clone(),
            filename: blob.filename.clone(),
            mime: Some(blob.mime.clone()),
            ..Default::default()
        };
        // Moved, not cloned: nothing below reads the bytes again.
        let data = std::mem::take(&mut blob.data);
        let max_records = cfg.max_records;
        let limits = self.limits;
        let ctx = ctx.clone();
        // Decoding and flattening are CPU-bound: keep them off the async runtime.
        let docs = run_blocking(move || {
            let mut budget = DecodeBudget::new(limits, NAME).with_memory(ctx.memory().clone());
            let cancelled = ctx.cancellation_flag();
            // Already in the step's lease.
            budget.hold_leased(data.len() as u64)?;
            let mut docs = DocumentBuilder::new(&ctx, &flatten, &meta, NAME);
            let mut emit = |value, budget: &mut DecodeBudget| {
                docs.push(value, format!("{stem}_{}", docs.len()), budget)
            };
            decode_payload(&data, max_records, &mut budget, &cancelled, &mut emit)?;
            Ok::<_, PluginError>(docs.finish())
        })
        .await??;
        Ok(PluginOutput::Documents(docs))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Encode a JSON value as MessagePack with string map keys.
    fn pack(value: &Value) -> Vec<u8> {
        rmp_serde::to_vec_named(value).expect("encode")
    }

    /// Encode a raw MessagePack value, for shapes JSON cannot express (bin, ext).
    fn pack_raw(value: &Mp) -> Vec<u8> {
        let mut out = Vec::new();
        rmpv::encode::write_value(&mut out, value).expect("encode");
        out
    }

    fn bytes(data: Vec<u8>, filename: Option<&str>) -> PluginInput {
        PluginInput::Bytes(Blob::new(
            data,
            "application/vnd.msgpack",
            filename.map(str::to_owned),
        ))
    }

    async fn run(data: Vec<u8>, filename: Option<&str>, cfg: Value) -> Vec<Document> {
        match MsgpackParserPlugin::new()
            .execute(&ActivityContext::noop(), bytes(data, filename), cfg)
            .await
            .unwrap()
        {
            PluginOutput::Documents(d) => d,
            other => panic!("expected documents, got {other:?}"),
        }
    }

    #[test]
    fn manifest_is_correct() {
        let m = MsgpackParserPlugin::new().manifest();
        assert_eq!(m.name, NAME);
        assert_eq!(m.accepts, vec![InputKind::Bytes]);
        assert_eq!(m.produces, OutputKind::Documents);
        assert!(
            m.content_types
                .contains(&"application/vnd.msgpack".to_string())
        );
        let props = m.config_schema["properties"].as_object().unwrap();
        for key in [
            "id_field",
            "content_fields",
            "title_field",
            "flatten_arrays",
            "max_depth",
            "max_records",
        ] {
            assert!(props.contains_key(key), "schema missing {key}");
        }
    }

    #[tokio::test]
    async fn decodes_array_with_the_json_flattening_rules() {
        let payload = json!([
            {"id": 7, "name": "Alice", "address": {"city": "Paris"}, "tags": ["a", "b"]},
            {"name": "Bob"}
        ]);
        let docs = run(pack(&payload), Some("users.msgpack"), json!({})).await;
        assert_eq!(docs.len(), 2);
        let a = &docs[0];
        assert_eq!(a.id, "7");
        assert_eq!(a.fields["address.city"], json!("Paris"), "dotted keys");
        assert_eq!(a.fields["tags"], json!(["a", "b"]));
        assert_eq!(a.meta.filename.as_deref(), Some("users.msgpack"));
        assert_eq!(
            docs[1].id, "users_1",
            "missing id falls back to the stem and index"
        );
    }

    #[tokio::test]
    async fn wrapper_keys_apply_to_a_single_value() {
        let payload = json!({"total": 2, "hits": [{"id": "x"}, {"id": "y"}]});
        let docs = run(pack(&payload), None, json!({})).await;
        assert_eq!(
            docs.iter().map(|d| d.id.as_str()).collect::<Vec<_>>(),
            vec!["x", "y"]
        );
    }

    #[tokio::test]
    async fn concatenated_values_are_one_document_each() {
        let mut data = pack(&json!({"id": 1, "t": "one"}));
        data.extend(pack(&json!({"id": 2, "t": "two"})));
        data.extend(pack(&json!({"id": 3, "t": "three"})));
        let docs = run(data.clone(), None, json!({})).await;
        assert_eq!(docs.len(), 3);
        assert_eq!(docs[2].id, "3");
        assert_eq!(docs[2].content, "three");

        let docs = run(data, None, json!({"max_records": 2})).await;
        assert_eq!(docs.len(), 2, "max_records truncates");
    }

    #[tokio::test]
    async fn keys_that_stringify_alike_both_survive() {
        let value = Mp::Map(vec![
            (Mp::Integer(7.into()), Mp::String("by-int".into())),
            (Mp::String("7".into()), Mp::String("by-str".into())),
        ]);
        let docs = run(pack_raw(&value), None, json!({})).await;
        let f = &docs[0].fields;
        assert_eq!(f["7"], json!("by-int"));
        assert_eq!(f["7_2"], json!("by-str"));
    }

    #[tokio::test]
    async fn a_map_of_one_repeated_key_is_converted_in_linear_time() {
        // Each repeat used to search the suffixes from `_2` again: n^2/2 lookups.
        let n = 30_000;
        let value = Mp::Map(
            (0..n)
                .map(|i| (Mp::String("k".into()), Mp::Integer(i.into())))
                .collect(),
        );
        let started = std::time::Instant::now();
        let docs = run(pack_raw(&value), None, json!({})).await;
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "took {elapsed:?}"
        );
        let f = &docs[0].fields;
        assert_eq!(f["k"], json!(0));
        for i in 2..=n {
            assert_eq!(f[&format!("k_{i}")], json!(i - 1), "k_{i}");
        }
    }

    #[tokio::test]
    async fn binary_becomes_base64_and_non_string_keys_are_stringified() {
        let value = Mp::Map(vec![
            (Mp::String("id".into()), Mp::String("b1".into())),
            (Mp::String("blob".into()), Mp::Binary(vec![1, 2, 3])),
            (Mp::Integer(7.into()), Mp::String("by-int-key".into())),
            (Mp::Boolean(true), Mp::String("by-bool-key".into())),
        ]);
        let docs = run(pack_raw(&value), None, json!({})).await;
        let d = &docs[0];
        assert_eq!(d.id, "b1");
        assert_eq!(d.fields["blob"], json!("AQID"), "bin is base64");
        assert_eq!(d.fields["7"], json!("by-int-key"));
        assert_eq!(d.fields["true"], json!("by-bool-key"));
    }

    #[tokio::test]
    async fn timestamp_extension_becomes_rfc3339() {
        // 32-bit form: seconds since the epoch.
        let secs = Mp::Ext(EXT_TIMESTAMP, 1_700_000_000u32.to_be_bytes().to_vec());
        // 96-bit form: nanoseconds then a signed 64-bit seconds.
        let mut wide = 500_000_000u32.to_be_bytes().to_vec();
        wide.extend(1_700_000_000i64.to_be_bytes());
        let value = Mp::Map(vec![
            (Mp::String("id".into()), Mp::String("t1".into())),
            (Mp::String("at".into()), secs),
            (Mp::String("precise".into()), Mp::Ext(EXT_TIMESTAMP, wide)),
            (Mp::String("other".into()), Mp::Ext(42, vec![0xAA])),
        ]);
        let docs = run(pack_raw(&value), None, json!({})).await;
        let d = &docs[0];
        assert_eq!(d.fields["at"], json!("2023-11-14T22:13:20+00:00"));
        assert_eq!(d.fields["precise"], json!("2023-11-14T22:13:20.500+00:00"));
        assert_eq!(
            d.fields["other"],
            json!("qg=="),
            "non-timestamp extensions stay base64"
        );
    }

    #[tokio::test]
    async fn title_and_content_fields_are_honoured() {
        let payload = json!({"id": "doc 1", "headline": "Hello", "body": "World", "n": 3});
        let cfg = json!({"title_field": "headline", "content_fields": ["body", "n"]});
        let docs = run(pack(&payload), None, cfg).await;
        assert_eq!(docs[0].id, "doc_1", "id is sanitized");
        assert_eq!(docs[0].title.as_deref(), Some("Hello"));
        assert_eq!(docs[0].content, "World 3");
    }

    #[tokio::test]
    async fn invalid_input_and_config_are_rejected() {
        let plugin = MsgpackParserPlugin::new();
        let ctx = ActivityContext::noop();

        let err = plugin
            .execute(&ctx, bytes(Vec::new(), None), json!({}))
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::InvalidInput(_)), "{err}");

        // 0x91 opens a one-element array whose element never arrives.
        let err = plugin
            .execute(&ctx, bytes(vec![0x91], None), json!({}))
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::InvalidInput(_)), "{err}");

        // A truncated value must fail rather than yield a partial document.
        let mut truncated = pack(&json!({"id": 1, "name": "Alice"}));
        truncated.truncate(truncated.len() - 3);
        let err = plugin
            .execute(&ctx, bytes(truncated, None), json!({}))
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::InvalidInput(_)), "{err}");

        for bad in [
            json!({"bogus": true}),
            json!({"max_records": 0}),
            json!({"max_depth": 0}),
        ] {
            let err = plugin
                .execute(&ctx, bytes(pack(&json!({})), None), bad.clone())
                .await
                .unwrap_err();
            assert!(matches!(err, PluginError::InvalidConfig(_)), "{bad}: {err}");
        }

        let err = plugin
            .execute(&ctx, PluginInput::Documents(vec![]), json!({}))
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::InvalidInput(_)), "{err}");
    }

    #[tokio::test]
    async fn concatenated_values_over_the_default_row_limit_fail() {
        // One `nil` byte per value.
        let rows = meili_ingest_plugin_json::limits::DEFAULT_MAX_ROWS as usize + 1;
        let err = MsgpackParserPlugin::new()
            .execute(
                &ActivityContext::noop(),
                bytes(vec![0xC0; rows], None),
                Value::Null,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(&err, PluginError::InvalidInput(m) if m.contains("PARSER_MAX_ROWS")),
            "{err}"
        );
    }

    /// The records of `data`, together.
    fn decode(
        data: &[u8],
        max_records: Option<usize>,
        limits: DecodeLimits,
        cancelled: &AtomicBool,
    ) -> Result<Vec<Value>, PluginError> {
        let mut out = Vec::new();
        let mut budget = DecodeBudget::new(limits, NAME);
        decode_payload(data, max_records, &mut budget, cancelled, &mut |v, _| {
            out.push(v);
            Ok(())
        })?;
        Ok(out)
    }

    #[test]
    fn records_are_found_where_the_json_rules_find_them() {
        let entry = |k: &str, v: Mp| (Mp::from(k), v);
        let items = |from: i64, n: i64| Mp::Array((from..from + n).map(Mp::from).collect());
        let values = [
            Mp::Map(vec![
                entry("data", items(1, 2)),
                entry("documents", items(5, 1)),
            ]),
            Mp::Map(vec![
                entry("documents", Mp::from(3)),
                entry("hits", items(5, 3)),
            ]),
            // The second `items` is renamed, so it is not the wrapper.
            Mp::Map(vec![entry("items", Mp::Nil), entry("items", items(1, 2))]),
            Mp::Map(vec![
                entry("items", items(1, 2)),
                entry("items", items(4, 1)),
            ]),
            // A binary key is written in base64: `u\xab\x5a` is `data`.
            Mp::Map(vec![(Mp::Binary(vec![0x75, 0xab, 0x5a]), items(1, 2))]),
            Mp::Map(vec![(Mp::from(1), items(1, 2))]),
            // Counts in two and in four bytes.
            items(0, 20),
            items(0, 70_000),
            Mp::Map(
                (0..70_000)
                    .map(|i| (Mp::from(i), Mp::Nil))
                    .chain([entry("data", items(0, 20))])
                    .collect(),
            ),
            Mp::Map(vec![]),
            Mp::Array(vec![]),
            Mp::from("text"),
        ];
        let never = AtomicBool::new(false);
        for value in values {
            let expected = meili_ingest_plugin_json::select_roots(convert(value.clone()));
            let found = decode(&pack_raw(&value), None, DecodeLimits::default(), &never).unwrap();
            assert!(found == expected, "{value:.100}");
        }
    }

    #[test]
    fn the_worker_limits_bound_records_and_decoded_bytes_before_decoding() {
        let never = AtomicBool::new(false);
        let rows_cap = DecodeLimits {
            max_rows: 3,
            ..DecodeLimits::default()
        };
        // Concatenated values, and the elements of a single array value.
        for data in [vec![0xC0; 4], pack(&json!([1, 2, 3, 4]))] {
            let err = decode(&data, None, rows_cap, &never).unwrap_err();
            assert!(
                matches!(&err, PluginError::InvalidInput(m) if m.contains("PARSER_MAX_ROWS")),
                "{err}"
            );
            // Truncating below the cap is the step's own choice; above it is not.
            assert_eq!(decode(&data, Some(3), rows_cap, &never).unwrap().len(), 3);
            assert!(decode(&data, Some(4), rows_cap, &never).is_err());
        }
        // `max_records` reading only the first value still treats the payload as
        // a concatenation, as before.
        let mut two = pack(&json!([1, 2]));
        two.extend(pack(&json!([3])));
        assert_eq!(
            decode(&two, Some(1), DecodeLimits::default(), &never).unwrap(),
            vec![json!([1, 2])]
        );

        // One map holding an array of a million nils: a ~1 MB value whose decode
        // would take ~32 MB. It is refused before rmpv allocates it.
        let mut data = vec![0x81, 0xA1, b'v', 0xDD];
        data.extend(1_000_000u32.to_be_bytes());
        data.extend(vec![0xC0; 1_000_000]);
        let bytes_cap = DecodeLimits {
            max_decoded_bytes: 1024 * 1024,
            ..DecodeLimits::default()
        };
        let err = decode(&data, None, bytes_cap, &never).unwrap_err();
        assert!(
            matches!(&err, PluginError::InvalidInput(m) if m.contains("PARSER_MAX_DECODED_MB")),
            "{err}"
        );
        assert_eq!(
            decode(&data, None, DecodeLimits::default(), &never)
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn the_measured_size_matches_the_decoded_values() {
        let never = AtomicBool::new(false);
        let value = json!({"id": 1, "name": "Alice", "tags": ["a", "b"], "n": null, "f": 1.5});
        let data = pack(&value);
        let measured = measure_value(&data, None, &never).unwrap().unwrap();
        assert_eq!(measured.len, data.len());
        // The value read is held next to the one converted from it.
        let converted = value_memory(&value);
        assert!(
            measured.memory >= converted && measured.memory < 3 * converted,
            "{measured:?} vs {converted}"
        );
        // Truncated values and the reserved marker are not measured.
        assert_eq!(measure_value(&[0x92, 0xC0], None, &never).unwrap(), None);
        assert_eq!(measure_value(&[0xC1], None, &never).unwrap(), None);
        assert_eq!(
            measure_value(&[0xDD, 0xFF, 0xFF, 0xFF, 0xFF], None, &never).unwrap(),
            None,
            "a count past the bytes left is not walked"
        );
    }

    #[test]
    fn a_cancel_stops_the_decode_loop() {
        let cancelled = AtomicBool::new(true);
        let err = decode(&[0xC0; 10], None, DecodeLimits::default(), &cancelled).unwrap_err();
        assert!(matches!(err, PluginError::Cancelled), "{err}");
    }

    #[tokio::test]
    async fn honours_cancellation() {
        let ctx = ActivityContext::noop();
        ctx.cancellation_flag()
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let err = MsgpackParserPlugin::new()
            .execute(&ctx, bytes(pack(&json!([{"id": 1}])), None), json!({}))
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::Cancelled), "{err}");
    }

    #[tokio::test]
    async fn flattened_keys_count_against_the_worker_limit_and_its_shared_memory() {
        use meili_ingest_plugin_sdk::memory::MemoryPool;
        // One 1,000-byte key over 1,000 leaves: 1 MB once flattened.
        let leaves: Map<String, Value> = (0..1_000).map(|i| (i.to_string(), json!(1))).collect();
        let data = pack(&json!({ "k".repeat(1_000): leaves }));
        let plugin = MsgpackParserPlugin::with_limits(DecodeLimits {
            max_decoded_bytes: 512 * 1024,
            ..DecodeLimits::default()
        });
        let err = plugin
            .execute(
                &ActivityContext::noop(),
                bytes(data.clone(), None),
                json!({}),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(&err, PluginError::InvalidInput(m) if m.contains("PARSER_MAX_DECODED_MB")),
            "{err}"
        );
        let pool = MemoryPool::new(1 << 30);
        let ctx = ActivityContext::noop().with_memory(pool.lease(Default::default()));
        MsgpackParserPlugin::new()
            .execute(&ctx, bytes(data, None), json!({}))
            .await
            .unwrap();
        assert!(pool.used() > 2_000_000, "{}", pool.used());
    }
}
