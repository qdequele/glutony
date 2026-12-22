//! # `json_flattener` — JSON / NDJSON to flat documents
//!
//! Built-in `meili-ingest` plugin that turns JSON payloads into
//! [`Document`]s whose `fields` are flat, dotted-key objects (`a.b.c`).
//!
//! Input can be raw bytes (a JSON value, or NDJSON with one value per line)
//! or documents from a previous step, whose `fields` are re-flattened. Such a
//! document keeps its own `content` unless `content_fields` is set; the default
//! "every string leaf" rule only fills an empty one.
//!
//! Flattened keys are unique: when two values flatten to the same key (`{"a.b": 1,
//! "a": {"b": 2}}`), the later one gets the first free `_2`, `_3`, … suffix, so no
//! value is dropped.
//!
//! Document selection from a single JSON value, when `root` is not set:
//! * top-level array → one document per element;
//! * object with an array under `documents`, `items`, `data`, `results` or
//!   `hits` → one document per element of that array;
//! * anything else → one document.
//!
//! NDJSON lines are never unwrapped that way: each line is one document. `root`
//! replaces the rule: `none` reads the payload as is (a top-level array is one
//! document per element, anything else one document, a one-line NDJSON file like
//! any other), and a JSON Pointer (`/data/orders`) names the array holding the
//! records, in the payload or in each NDJSON line.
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
//! | `root`           | wrapper keys | `none`, or a JSON Pointer to the record array (see above) |
//!
//! Whatever the step says, the worker's [`DecodeLimits`] (`PARSER_MAX_ROWS`,
//! `PARSER_MAX_DECODED_MB`) bound what one payload may turn into: the values are
//! counted while they are parsed, then each document (its texts and its flattened
//! keys) before it is built. A payload over either fails the step as invalid input.

mod parse;

use meili_ingest_plugin_sdk::prelude::*;
use serde::Deserialize;
use serde_json::{Map, Value};
use std::collections::HashMap;

use meili_ingest_plugin_sdk::limits::{DOCUMENT_BYTES, NODE_BYTES, document_memory, document_size};
use meili_ingest_plugin_sdk::limits::{text_memory, value_memory};
use parse::{ParseError, parse_value};

pub use meili_ingest_plugin_sdk::limits::{self, DecodeBudget, DecodeLimits, decoded_size};

/// Plugin name referenced by `steps[].plugin`.
pub const NAME: &str = "json_flattener";

/// Documents between two heartbeats.
const HEARTBEAT_EVERY: usize = 100;

/// Memory one entry of a large object takes in the nodes of its map.
const ENTRY_BYTES: u64 = 96;

/// Wrapper keys that may hold the document array, in lookup order. Public so a format
/// that reads its records one by one finds them where [`select_roots`] would.
pub const WRAPPER_KEYS: [&str; 5] = ["documents", "items", "data", "results", "hits"];

/// The JSON flattener plugin. Stateless; construct with [`JsonFlattenerPlugin::new`].
#[derive(Debug, Clone, Default)]
pub struct JsonFlattenerPlugin {
    limits: DecodeLimits,
}

impl JsonFlattenerPlugin {
    /// Create the plugin.
    pub fn new() -> Self {
        Self::default()
    }

    /// Create the plugin with the worker's [`DecodeLimits`].
    pub fn with_limits(limits: DecodeLimits) -> Self {
        Self { limits }
    }
}

/// How a decoded value is turned into a [`Document`].
///
/// Public because every format that decodes to JSON values — MessagePack, Avro,
/// Parquet — flattens by exactly these rules. Those plugins declare their own
/// serde config (so each keeps `deny_unknown_fields` and its own JSON Schema) and
/// build a `FlattenConfig` from it for their [`DocumentBuilder`].
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FlattenConfig {
    /// Flattened key holding the document id.
    pub id_field: String,
    /// Flattened keys joined into `content`; every string leaf when `None`.
    pub content_fields: Option<Vec<String>>,
    /// Flattened key mapped onto `title`.
    pub title_field: Option<String>,
    /// Flatten arrays of objects into `a.0.b` keys.
    pub flatten_arrays: bool,
    /// Nesting depth beyond which objects are kept as JSON values.
    pub max_depth: usize,
}

impl Default for FlattenConfig {
    fn default() -> Self {
        Self {
            id_field: "id".into(),
            content_fields: None,
            title_field: None,
            flatten_arrays: false,
            max_depth: 8,
        }
    }
}

impl FlattenConfig {
    /// Validate a raw `config:` block. `null` yields the defaults.
    pub fn parse(value: Value) -> Result<Self, PluginError> {
        if value.is_null() {
            return Ok(Self::default());
        }
        let cfg: FlattenConfig = serde_json::from_value(value)
            .map_err(|e| PluginError::InvalidConfig(format!("{NAME}: {e}")))?;
        if cfg.id_field.is_empty() {
            return Err(PluginError::InvalidConfig(format!(
                "{NAME}: `id_field` must not be empty"
            )));
        }
        if cfg.max_depth == 0 {
            return Err(PluginError::InvalidConfig(format!(
                "{NAME}: `max_depth` must be at least 1"
            )));
        }
        Ok(cfg)
    }
}

/// Where the records of a byte payload are (`root`).
#[derive(Debug, Clone, PartialEq, Eq)]
enum Root {
    /// Unset: [`select_roots`] on a single value, NDJSON lines as they are.
    WrapperKeys,
    /// `none`: the value as is; a top-level array is still one record per element.
    AsIs,
    /// A JSON Pointer to the array of records, in the value or in each NDJSON line.
    Pointer(String),
}

impl Root {
    /// Take `root` out of a raw `config:` block, so the rest is a [`FlattenConfig`].
    fn take(config: &mut Value) -> Result<Self, PluginError> {
        match config.as_object_mut().and_then(|o| o.remove("root")) {
            None | Some(Value::Null) => Ok(Self::WrapperKeys),
            Some(Value::String(s)) if s == "none" => Ok(Self::AsIs),
            Some(Value::String(s)) if s.starts_with('/') => Ok(Self::Pointer(s)),
            Some(other) => Err(PluginError::InvalidConfig(format!(
                "{NAME}: `root` must be \"none\" or a JSON Pointer such as \"/data/items\", \
                 got {other}"
            ))),
        }
    }

    /// The records of one parsed value: the whole payload, or one NDJSON line.
    fn select(&self, value: Value, ndjson_line: bool) -> Result<Vec<Value>, PluginError> {
        match self {
            Self::WrapperKeys if ndjson_line => Ok(vec![value]),
            Self::WrapperKeys => Ok(select_roots(value)),
            Self::AsIs if ndjson_line => Ok(vec![value]),
            Self::AsIs => Ok(match value {
                Value::Array(items) => items,
                other => vec![other],
            }),
            Self::Pointer(pointer) => {
                let mut value = value;
                match value.pointer_mut(pointer).map(Value::take) {
                    Some(Value::Array(items)) => Ok(items),
                    Some(other) => Err(PluginError::InvalidInput(format!(
                        "{NAME}: `root` {pointer} holds {}, not an array of records",
                        kind(&other)
                    ))),
                    None => Err(PluginError::InvalidInput(format!(
                        "{NAME}: `root` {pointer} is not in the payload"
                    ))),
                }
            }
        }
    }
}

/// A JSON value's kind, for error messages.
fn kind(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "a boolean",
        Value::Number(_) => "a number",
        Value::String(_) => "a string",
        Value::Array(_) => "an array",
        Value::Object(_) => "an object",
    }
}

/// Parse bytes as a single JSON value, falling back to NDJSON (one value per line),
/// and pick the records by `root`.
///
/// Synchronous and CPU-bound: call it from [`run_blocking`]. The NDJSON pass polls
/// cancellation, since a blocking task cannot be aborted from outside.
///
/// Returns the budget the records were counted against, for the documents to come: it
/// holds the payload and the records.
fn parse_payload(
    ctx: &ActivityContext,
    data: &[u8],
    root: &Root,
    limits: DecodeLimits,
) -> Result<(Vec<Value>, DecodeBudget), PluginError> {
    // The payload is held next to its values, and is already in the step's lease.
    let new_budget = || {
        let mut budget = DecodeBudget::new(limits, NAME).with_memory(ctx.memory().clone());
        budget.hold_leased(data.len() as u64).map(|()| budget)
    };
    let held = ctx.memory().held();
    let mut budget = new_budget()?;
    match parse_value(data, &mut budget) {
        Ok(v) => {
            let whole = value_memory(&v);
            let roots = root.select(v, false)?;
            budget.add_rows(roots.len() as u64)?;
            // What was not selected is freed.
            budget.release(whole);
            budget.hold(roots.iter().map(|v| NODE_BYTES + value_memory(v)).sum())?;
            Ok((roots, budget))
        }
        Err(ParseError::Refused(e)) => Err(e),
        Err(ParseError::Syntax(single_err)) => {
            ctx.check_cancelled()?;
            // What the failed attempt built is freed: start counting again.
            ctx.memory()
                .shrink(ctx.memory().held().saturating_sub(held));
            let mut budget = new_budget()?;
            let text = std::str::from_utf8(data).map_err(|e| {
                PluginError::InvalidInput(format!("{NAME}: payload is not UTF-8: {e}"))
            })?;
            let mut roots = Vec::new();
            let mut lines = 0usize;
            for (i, line) in text.lines().enumerate() {
                if i.is_multiple_of(HEARTBEAT_EVERY) {
                    ctx.check_cancelled()?;
                }
                if line.trim().is_empty() {
                    continue;
                }
                let v = parse_value(line.as_bytes(), &mut budget).map_err(|e| match e {
                    ParseError::Refused(e) => e,
                    ParseError::Syntax(e) => PluginError::InvalidInput(format!(
                        "{NAME}: payload is neither JSON ({single_err}) nor NDJSON (line {}: {e})",
                        i + 1
                    )),
                })?;
                let records = root.select(v, true)?;
                budget.add_rows(records.len() as u64)?;
                budget.hold(records.len() as u64 * NODE_BYTES)?;
                roots.extend(records);
                lines += 1;
            }
            if lines == 0 {
                return Err(PluginError::InvalidInput(format!(
                    "{NAME}: invalid JSON: {single_err}"
                )));
            }
            Ok((roots, budget))
        }
    }
}

/// Apply the selection rules (array / wrapper object / single value).
///
/// Public so binary formats carrying a JSON-shaped payload reuse the same rule.
pub fn select_roots(value: Value) -> Vec<Value> {
    match value {
        Value::Array(items) => items,
        Value::Object(mut obj) => {
            for key in WRAPPER_KEYS {
                if matches!(obj.get(key), Some(Value::Array(_)))
                    && let Some(Value::Array(items)) = obj.remove(key)
                {
                    return items;
                }
            }
            vec![Value::Object(obj)]
        }
        other => vec![other],
    }
}

/// Insert `value` under `key`, or under the first free `<key>_<k>` (`k` from 2)
/// when `key` is taken, so a collision never drops a value: `{"a.b": 1, "a": {"b": 2}}`
/// flattens to `a.b` and `a.b_2`. Public so the binary formats apply the same rule
/// to their own key collisions.
///
/// Each call searches the suffixes from `_2`: to insert many keys into one map,
/// use a [`UniqueKeys`], which picks the same names in amortised constant time.
pub fn insert_unique(out: &mut Map<String, Value>, key: String, value: Value) {
    UniqueKeys::default().insert(out, key, value);
}

/// [`insert_unique`] for many keys into one map: it remembers, per key, the next
/// suffix to try, so `n` repeats of one key cost `O(n)` lookups instead of
/// `O(n^2)`. It picks exactly the names [`insert_unique`] would, as long as no key
/// is removed from the map while it is used (a suffix found taken stays taken).
#[derive(Debug, Default)]
pub struct UniqueKeys {
    next: HashMap<String, usize>,
}

impl UniqueKeys {
    /// Insert `value` under `key`, or under the first free `<key>_<k>` (`k` from 2).
    pub fn insert(&mut self, out: &mut Map<String, Value>, key: String, value: Value) {
        if !out.contains_key(&key) {
            out.insert(key, value);
            return;
        }
        // Every suffix below the remembered one is taken already.
        let mut k = self.next.get(&key).copied().unwrap_or(2);
        let candidate = loop {
            let candidate = format!("{key}_{k}");
            if !out.contains_key(&candidate) {
                break candidate;
            }
            k += 1;
        };
        out.insert(candidate, value);
        self.next.insert(key, k + 1);
    }
}

fn is_scalar(v: &Value) -> bool {
    !matches!(v, Value::Object(_) | Value::Array(_))
}

/// Recursively flatten `value` under `prefix` into `out`.
///
/// Every leaf carries its whole path, so one long key over many leaves is multiplied:
/// what a flattened key takes beyond `counted`, the memory `budget` already holds for the
/// value's own key, is counted before the key is stored.
fn flatten_into(
    prefix: &str,
    counted: u64,
    value: Value,
    depth: usize,
    cfg: &FlattenConfig,
    out: &mut Map<String, Value>,
    budget: &mut DecodeBudget,
) -> Result<(), PluginError> {
    let mut store = |value| {
        budget.hold(own_key(prefix).saturating_sub(counted))?;
        insert_unique(out, prefix.to_owned(), value);
        Ok(())
    };
    let key = |k: &str| {
        if prefix.is_empty() {
            k.to_owned()
        } else {
            format!("{prefix}.{k}")
        }
    };
    match value {
        Value::Object(obj) => {
            if depth >= cfg.max_depth || obj.is_empty() {
                return store(Value::Object(obj));
            }
            for (k, v) in obj {
                let counted = own_key(&k);
                flatten_into(&key(&k), counted, v, depth + 1, cfg, out, budget)?;
            }
            Ok(())
        }
        Value::Array(items) => {
            let all_scalars = items.iter().all(is_scalar);
            if all_scalars || !cfg.flatten_arrays || depth >= cfg.max_depth {
                return store(Value::Array(items));
            }
            for (i, v) in items.into_iter().enumerate() {
                // An array element had no key of its own.
                flatten_into(&key(&i.to_string()), 0, v, depth + 1, cfg, out, budget)?;
            }
            Ok(())
        }
        scalar => store(scalar),
    }
}

/// Memory an object's key takes.
fn own_key(k: &str) -> u64 {
    ENTRY_BYTES + text_memory(k.len())
}

/// Flatten one root value into a fields map. Non-object roots land under `value`.
fn flatten_root(
    root: Value,
    cfg: &FlattenConfig,
    budget: &mut DecodeBudget,
) -> Result<Map<String, Value>, PluginError> {
    let mut out = Map::new();
    match root {
        Value::Object(obj) => {
            for (k, v) in obj {
                flatten_into(&k, own_key(&k), v, 1, cfg, &mut out, budget)?;
            }
        }
        other => flatten_into("value", 0, other, 1, cfg, &mut out, budget)?,
    }
    Ok(out)
}

/// Textual form of a value used for `id`, `title` and `content`.
fn value_text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => String::new(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        Value::Array(items) if items.iter().all(is_scalar) => items
            .iter()
            .map(value_text)
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join(" "),
        other => other.to_string(),
    }
}

/// Collect every string leaf (including strings inside scalar arrays), in key order.
fn string_leaves(fields: &Map<String, Value>) -> Vec<&str> {
    let mut out = Vec::new();
    for v in fields.values() {
        match v {
            Value::String(s) if !s.is_empty() => out.push(s.as_str()),
            Value::Array(items) => out.extend(
                items
                    .iter()
                    .filter_map(|i| i.as_str())
                    .filter(|s| !s.is_empty()),
            ),
            _ => {}
        }
    }
    out
}

/// Fallbacks taken from the previous document when re-flattening `Documents` input.
#[derive(Debug, Default)]
struct Fallback {
    id: Option<String>,
    title: Option<String>,
    content: Option<String>,
    meta: DocumentMeta,
}

fn build_document(
    root: Value,
    cfg: &FlattenConfig,
    generated_id: String,
    fallback: Fallback,
    budget: &mut DecodeBudget,
) -> Result<Document, PluginError> {
    let mut fields = flatten_root(root, cfg, budget)?;

    let id = fields
        .remove(&cfg.id_field)
        .map(|v| value_text(&v))
        .filter(|s| !s.is_empty())
        .map(|s| sanitize_id(&s))
        .or(fallback.id)
        .unwrap_or(generated_id);

    let title = cfg
        .title_field
        .as_ref()
        .and_then(|t| fields.remove(t))
        .map(|v| value_text(&v))
        .filter(|s| !s.is_empty())
        .or(fallback.title);

    // An upstream document's own content wins unless `content_fields` says
    // otherwise: the default "every string leaf" rule only fills an empty one.
    let upstream = fallback.content.filter(|c| !c.is_empty());
    let content = match (&cfg.content_fields, upstream) {
        (Some(keys), upstream) => {
            let joined = keys
                .iter()
                .filter_map(|k| fields.remove(k))
                .map(|v| value_text(&v))
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
                .join(" ");
            if joined.is_empty() {
                upstream.unwrap_or_default()
            } else {
                joined
            }
        }
        (None, Some(upstream)) => upstream,
        (None, None) => {
            let leaves = string_leaves(&fields);
            // A second copy of every text, next to the fields.
            budget.hold(leaves.iter().map(|s| s.len() as u64 + 1).sum())?;
            leaves.join(" ")
        }
    };

    Ok(Document {
        id,
        title,
        content,
        fields,
        meta: fallback.meta,
    })
}

/// Turns decoded records into documents one by one, using the `json_flattener` rules.
///
/// This is the seam the binary-format plugins hang off: decode a record to a [`Value`],
/// count it, and push it with the id to fall back on when it carries no `id_field`. It
/// applies the same flattening, id/title/content selection and cancellation/heartbeat
/// behaviour as `json_flattener` itself. Pushing each record as soon as it is decoded
/// keeps one of them in memory instead of all, which matters for small nested records:
/// their values take several times the memory of their documents.
#[derive(Debug)]
pub struct DocumentBuilder<'a> {
    ctx: &'a ActivityContext,
    cfg: &'a FlattenConfig,
    meta: &'a DocumentMeta,
    label: &'a str,
    docs: Vec<Document>,
    /// Documents to come whose own size is already counted.
    reserved: usize,
}

impl<'a> DocumentBuilder<'a> {
    /// A builder of documents carrying `meta`. `label` prefixes heartbeat messages so the
    /// calling plugin's name shows up in worker logs.
    pub fn new(
        ctx: &'a ActivityContext,
        cfg: &'a FlattenConfig,
        meta: &'a DocumentMeta,
        label: &'a str,
    ) -> Self {
        Self {
            ctx,
            cfg,
            meta,
            label,
            docs: Vec::new(),
            reserved: 0,
        }
    }

    /// Make room for the documents of `records` values that are all in memory. The room
    /// comes on top of them: what freeing small values one by one leaves is only good for
    /// other small values.
    fn reserve(&mut self, records: usize, budget: &mut DecodeBudget) -> Result<(), PluginError> {
        budget.hold(records as u64 * DOCUMENT_BYTES)?;
        self.reserved += records;
        self.docs.reserve_exact(records);
        Ok(())
    }

    /// Documents built so far.
    pub fn len(&self) -> usize {
        self.docs.len()
    }

    /// Whether no document was built yet.
    pub fn is_empty(&self) -> bool {
        self.docs.is_empty()
    }

    /// Build the document of `root`, whose heap memory
    /// ([`value_memory`]) `budget` holds: it is replaced by the document's.
    pub fn push(
        &mut self,
        root: Value,
        generated_id: String,
        budget: &mut DecodeBudget,
    ) -> Result<(), PluginError> {
        let fallback = Fallback {
            meta: self.meta.clone(),
            ..Default::default()
        };
        let freed = value_memory(&root);
        self.add(root, generated_id, fallback, freed, budget)
    }

    /// Build one document from values that free `freed` bytes held by `budget`.
    fn add(
        &mut self,
        root: Value,
        generated_id: String,
        fallback: Fallback,
        freed: u64,
        budget: &mut DecodeBudget,
    ) -> Result<(), PluginError> {
        self.ctx.check_cancelled()?;
        let built = self.docs.len();
        if built > 0 && built.is_multiple_of(HEARTBEAT_EVERY) {
            self.ctx
                .heartbeat(format!("{}: {built} documents", self.label));
        }
        let held = budget.held();
        let doc = build_document(root, self.cfg, generated_id, fallback, budget)?;
        // Counted while it was built, and now as a whole.
        budget.release(budget.held() - held + freed);
        if self.reserved > 0 {
            self.reserved -= 1;
            budget.release(DOCUMENT_BYTES);
        }
        budget.hold_document(&doc)?;
        self.docs.push(doc);
        Ok(())
    }

    /// The documents, in the order of the records.
    pub fn finish(self) -> Vec<Document> {
        self.docs
    }
}

/// Flatten already-decoded values into documents: a [`DocumentBuilder`] for values that
/// are all in memory. They are counted, with the documents, against the default
/// [`DecodeLimits`].
pub fn documents_from_values(
    ctx: &ActivityContext,
    items: Vec<(Value, String)>,
    cfg: &FlattenConfig,
    meta: &DocumentMeta,
    label: &str,
) -> Result<Vec<Document>, PluginError> {
    let mut budget =
        DecodeBudget::new(DecodeLimits::default(), NAME).with_memory(ctx.memory().clone());
    budget.hold(items.iter().map(|(v, _)| value_memory(v)).sum())?;
    let mut docs = DocumentBuilder::new(ctx, cfg, meta, label);
    docs.reserve(items.len(), &mut budget)?;
    for (root, generated_id) in items {
        docs.push(root, generated_id, &mut budget)?;
    }
    Ok(docs.finish())
}

/// Stem used to build generated ids (`<stem>_<index>`): [`Blob::id_stem`].
///
/// `fallback` names the format (`json`, `msgpack`, ...) and is used when there is
/// no filename to derive a stem from. A fetched blob's stem carries its origin tag,
/// so `https://a.example/data.json` and `https://b.example/data.json` never share ids.
pub fn id_stem(blob: &Blob, fallback: &str) -> String {
    blob.id_stem(fallback)
}

#[async_trait]
impl Plugin for JsonFlattenerPlugin {
    fn manifest(&self) -> PluginManifest {
        PluginManifest::new(NAME, env!("CARGO_PKG_VERSION"))
            .description(
                "Flattens JSON or NDJSON payloads (or the fields of upstream documents) into \
                 documents with dotted-key fields; picks id/title/content from configurable keys.",
            )
            .accepts([InputKind::Bytes, InputKind::Documents, InputKind::Many])
            .produces(OutputKind::Documents)
            .content_types(["application/json", "application/x-ndjson"])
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
                        "description": "Flattened keys joined by a space into `content` (removed from fields). Defaults to every string leaf; an upstream document keeps its own non-empty `content` unless this is set."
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
                    "root": {
                        "type": ["string", "null"],
                        "pattern": "^(none|/.*)$",
                        "default": null,
                        "description": "Where the records of a JSON payload are. Unset: a top-level array, or the array under a documents/items/data/results/hits key. \"none\": the payload as is (a top-level array is one document per element, anything else one document). A JSON Pointer such as \"/data/orders\": the array it points to, in the payload or in each NDJSON line."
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
        let mut config = config;
        let root = Root::take(&mut config)?;
        let cfg = FlattenConfig::parse(config)?;
        // Parsing and flattening are CPU-bound: keep them off the async runtime.
        let ctx = ctx.clone();
        let limits = self.limits;
        let docs = run_blocking(move || flatten_input(&ctx, input, &cfg, &root, limits)).await??;
        Ok(PluginOutput::Documents(docs))
    }
}

/// Parse (bytes) or re-flatten (documents) `input`. Synchronous; see [`run_blocking`].
fn flatten_input(
    ctx: &ActivityContext,
    input: PluginInput,
    cfg: &FlattenConfig,
    root: &Root,
    limits: DecodeLimits,
) -> Result<Vec<Document>, PluginError> {
    match input {
        PluginInput::Bytes(blob) => {
            let stem = id_stem(&blob, "json");
            let meta = DocumentMeta {
                source: blob.filename.clone(),
                filename: blob.filename.clone(),
                mime: Some(blob.mime.clone()),
                ..Default::default()
            };
            let (roots, mut budget) = parse_payload(ctx, &blob.data, root, limits)?;
            budget.release(blob.data.len() as u64);
            drop(blob);
            let mut docs = DocumentBuilder::new(ctx, cfg, &meta, NAME);
            docs.reserve(roots.len(), &mut budget)?;
            for (i, v) in roots.into_iter().enumerate() {
                docs.push(v, format!("{stem}_{i}"), &mut budget)?;
            }
            Ok(docs.finish())
        }
        other => {
            let input = other.into_documents()?;
            let mut budget = DecodeBudget::new(limits, NAME).with_memory(ctx.memory().clone());
            // The worker counted the documents when it loaded them, but not the spare room
            // of their arrays.
            let counted = input.iter().map(document_size).sum::<u64>();
            budget.hold_leased(counted)?;
            let memory = input.iter().map(document_memory).sum::<u64>();
            budget.hold(memory.saturating_sub(counted))?;
            let meta = DocumentMeta::default();
            let mut docs = DocumentBuilder::new(ctx, cfg, &meta, NAME);
            docs.reserve(input.len(), &mut budget)?;
            for (i, d) in input.into_iter().enumerate() {
                let generated = format!("{}_{i}", d.id);
                // Its struct stays in the input until the last one is taken out.
                let freed = document_memory(&d) - DOCUMENT_BYTES;
                let fallback = Fallback {
                    id: Some(d.id),
                    title: d.title,
                    content: Some(d.content),
                    meta: d.meta,
                };
                docs.add(
                    Value::Object(d.fields),
                    generated,
                    fallback,
                    freed,
                    &mut budget,
                )?;
            }
            Ok(docs.finish())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn bytes(data: &str, filename: Option<&str>) -> PluginInput {
        PluginInput::Bytes(Blob::new(
            data.as_bytes().to_vec(),
            "application/json",
            filename.map(str::to_owned),
        ))
    }

    async fn run(input: PluginInput, cfg: Value) -> Vec<Document> {
        match JsonFlattenerPlugin::new()
            .execute(&ActivityContext::noop(), input, cfg)
            .await
            .unwrap()
        {
            PluginOutput::Documents(d) => d,
            other => panic!("expected documents, got {other:?}"),
        }
    }

    fn fetched(data: &str, filename: &str, origin: &str) -> PluginInput {
        PluginInput::Bytes(
            Blob::new(
                data.as_bytes().to_vec(),
                "application/json",
                Some(filename.to_owned()),
            )
            .with_origin(Some(origin.to_owned())),
        )
    }

    #[tokio::test]
    async fn two_origins_with_the_same_filename_get_distinct_ids() {
        // Two sources ending in `/data.json` feeding one index used to both write
        // `data_0`, `data_1`, ... and overwrite each other's documents.
        let payload = r#"[{"name": "a"}, {"name": "b"}]"#;
        let a = run(
            fetched(payload, "data.json", "https://a.example/export/data.json"),
            json!({}),
        )
        .await;
        let b = run(
            fetched(payload, "data.json", "https://b.example/v2/data.json"),
            json!({}),
        )
        .await;
        let ids = |d: &[Document]| d.iter().map(|d| d.id.clone()).collect::<Vec<_>>();
        assert!(
            ids(&a).iter().all(|id| !ids(&b).contains(id)),
            "{:?} vs {:?}",
            ids(&a),
            ids(&b)
        );
        let tag = meili_ingest_plugin_sdk::origin_tag("https://a.example/export/data.json");
        assert_eq!(ids(&a), [format!("data_{tag}_0"), format!("data_{tag}_1")]);
    }

    #[tokio::test]
    async fn re_running_the_same_origin_keeps_the_ids() {
        // Idempotent re-runs: the second run replaces the first one's documents.
        let first = run(
            fetched(r#"[{"v": 1}, {"v": 2}]"#, "json", "source:t1/httpbin"),
            json!({}),
        )
        .await;
        let second = run(
            fetched(r#"[{"v": 10}, {"v": 20}]"#, "json", "source:t1/httpbin"),
            json!({}),
        )
        .await;
        let ids = |d: &[Document]| d.iter().map(|d| d.id.clone()).collect::<Vec<_>>();
        assert_eq!(ids(&first), ids(&second));
    }

    #[tokio::test]
    async fn a_documents_own_id_wins_over_the_origin() {
        // The content's primary key is kept as is: fetched or uploaded, `id: 7` is `7`.
        let docs = run(
            fetched(
                r#"[{"id": 7, "v": 1}]"#,
                "data.json",
                "https://a.example/data.json",
            ),
            json!({}),
        )
        .await;
        assert_eq!(docs[0].id, "7");
    }

    #[tokio::test]
    async fn an_upload_keeps_its_filename_ids() {
        let docs = run(bytes(r#"[{"v": 1}]"#, Some("data.json")), json!({})).await;
        assert_eq!(docs[0].id, "data_0");
    }

    #[test]
    fn manifest_is_correct() {
        let m = JsonFlattenerPlugin::new().manifest();
        assert_eq!(m.name, NAME);
        assert_eq!(
            m.accepts,
            vec![InputKind::Bytes, InputKind::Documents, InputKind::Many]
        );
        assert_eq!(m.produces, OutputKind::Documents);
        assert_eq!(
            m.content_types,
            vec!["application/json", "application/x-ndjson"]
        );
        let props = m.config_schema["properties"].as_object().unwrap();
        for key in [
            "id_field",
            "content_fields",
            "title_field",
            "flatten_arrays",
            "max_depth",
            "root",
        ] {
            assert!(props.contains_key(key), "schema missing {key}");
        }
    }

    #[tokio::test]
    async fn top_level_array_is_flattened_with_dotted_keys() {
        let payload = r#"[
            {"id": 7, "name": "Alice", "address": {"city": "Paris", "geo": {"lat": 1.5}}, "tags": ["a", "b"]},
            {"name": "Bob"}
        ]"#;
        let docs = run(bytes(payload, Some("users.json")), json!({})).await;
        assert_eq!(docs.len(), 2);
        let a = &docs[0];
        assert_eq!(a.id, "7");
        assert!(!a.fields.contains_key("id"), "id is removed from fields");
        assert_eq!(a.fields["name"], json!("Alice"));
        assert_eq!(a.fields["address.city"], json!("Paris"));
        assert_eq!(a.fields["address.geo.lat"], json!(1.5));
        assert_eq!(
            a.fields["tags"],
            json!(["a", "b"]),
            "scalar arrays stay arrays"
        );
        let mut words: Vec<&str> = a.content.split(' ').collect();
        words.sort_unstable();
        assert_eq!(
            words,
            vec!["Alice", "Paris", "a", "b"],
            "content is every string leaf"
        );
        assert_eq!(a.meta.filename.as_deref(), Some("users.json"));
        assert_eq!(
            docs[1].id, "users_1",
            "missing id is generated from the stem and index"
        );
    }

    #[tokio::test]
    async fn wrapper_keys_and_ndjson() {
        let docs = run(
            bytes(r#"{"total": 2, "hits": [{"id": "x"}, {"id": "y"}]}"#, None),
            json!({}),
        )
        .await;
        assert_eq!(
            docs.iter().map(|d| d.id.as_str()).collect::<Vec<_>>(),
            vec!["x", "y"]
        );

        let docs = run(
            bytes(
                "{\"id\": 1, \"t\": \"one\"}\n\n{\"id\": 2, \"t\": \"two\"}\n",
                None,
            ),
            json!({}),
        )
        .await;
        assert_eq!(docs.len(), 2);
        assert_eq!(docs[1].id, "2");
        assert_eq!(docs[1].content, "two");

        let docs = run(bytes(r#"{"id": "solo", "v": 1}"#, None), json!({})).await;
        assert_eq!(docs.len(), 1);
        assert_eq!(docs[0].id, "solo");
    }

    #[tokio::test]
    async fn arrays_of_objects_kept_unless_flatten_arrays() {
        let payload = r#"{"id": 1, "items": [{"sku": "a"}, {"sku": "b"}]}"#;
        // `items` is a wrapper key at the top level, so nest it one level down.
        let payload = format!(r#"{{"id": 1, "order": {payload}}}"#);
        let docs = run(bytes(&payload, None), json!({})).await;
        assert_eq!(
            docs[0].fields["order.items"],
            json!([{"sku": "a"}, {"sku": "b"}])
        );
        assert_eq!(docs[0].fields["order.id"], json!(1));

        let docs = run(bytes(&payload, None), json!({"flatten_arrays": true})).await;
        assert_eq!(docs[0].fields["order.items.0.sku"], json!("a"));
        assert_eq!(docs[0].fields["order.items.1.sku"], json!("b"));
    }

    #[tokio::test]
    async fn root_none_keeps_a_record_with_a_wrapper_named_field_whole() {
        let order = r#"{"id":"order-1","customer":"Ada","items":["hat","shoe"]}"#;
        // Unset: today's wrapper-key unwrapping.
        let docs = run(bytes(order, None), json!({})).await;
        assert_eq!(docs.len(), 2);

        let docs = run(bytes(order, None), json!({"root": "none"})).await;
        assert_eq!(docs.len(), 1);
        assert_eq!(docs[0].id, "order-1");
        assert_eq!(docs[0].fields["customer"], json!("Ada"));
        assert_eq!(docs[0].fields["items"], json!(["hat", "shoe"]));

        let empty = r#"{"id":"order-2","items":[]}"#;
        let docs = run(bytes(empty, None), json!({"root": "none"})).await;
        assert_eq!(
            docs.len(),
            1,
            "an empty wrapper-named array is just a field"
        );
        assert_eq!(docs[0].id, "order-2");

        // A one-line NDJSON file is read like the same line in a longer file.
        let one = run(
            bytes("{\"id\":1,\"data\":[1,2]}\n", None),
            json!({"root": "none"}),
        )
        .await;
        let two = run(
            bytes("{\"id\":1,\"data\":[1,2]}\n{\"id\":2}\n", None),
            json!({"root": "none"}),
        )
        .await;
        assert_eq!(one.len(), 1);
        assert_eq!(one[0].fields, two[0].fields);
        assert_eq!(one[0].id, two[0].id);

        // A top-level array is still one document per element.
        let docs = run(
            bytes(r#"[{"id":"a","items":[1]},{"id":"b"}]"#, None),
            json!({"root": "none"}),
        )
        .await;
        assert_eq!(
            docs.iter().map(|d| d.id.as_str()).collect::<Vec<_>>(),
            ["a", "b"]
        );
        assert_eq!(docs[0].fields["items"], json!([1]));
    }

    #[tokio::test]
    async fn root_pointer_selects_the_record_array() {
        let page = r#"{"data": {"orders": [{"id": "x"}, {"id": "y"}]}, "items": [{"id": "z"}]}"#;
        let docs = run(bytes(page, None), json!({"root": "/data/orders"})).await;
        assert_eq!(
            docs.iter().map(|d| d.id.as_str()).collect::<Vec<_>>(),
            ["x", "y"]
        );

        // Each NDJSON line is a page of its own.
        let pages = "{\"r\":[{\"id\":1},{\"id\":2}]}\n{\"r\":[{\"id\":3}]}\n";
        let docs = run(bytes(pages, None), json!({"root": "/r"})).await;
        assert_eq!(
            docs.iter().map(|d| d.id.as_str()).collect::<Vec<_>>(),
            ["1", "2", "3"]
        );

        let docs = run(bytes(r#"{"r": []}"#, None), json!({"root": "/r"})).await;
        assert!(docs.is_empty(), "an empty record array is no records");

        let plugin = JsonFlattenerPlugin::new();
        let ctx = ActivityContext::noop();
        for (payload, root) in [(page, "/missing"), (page, "/data")] {
            let err = plugin
                .execute(&ctx, bytes(payload, None), json!({"root": root}))
                .await
                .unwrap_err();
            assert!(
                matches!(&err, PluginError::InvalidInput(m) if m.contains(root)),
                "{root}: {err}"
            );
        }
        for bad in [
            json!({"root": "data"}),
            json!({"root": 3}),
            json!({"root": "auto"}),
        ] {
            let err = plugin
                .execute(&ctx, bytes(page, None), bad.clone())
                .await
                .unwrap_err();
            assert!(matches!(err, PluginError::InvalidConfig(_)), "{bad}: {err}");
        }
    }

    #[tokio::test]
    async fn colliding_flattened_keys_never_drop_a_value() {
        let docs = run(
            bytes(
                r#"{"a.b": 1, "a": {"b": 2}, "c": [{"x": 3}], "c.0.x": 4}"#,
                None,
            ),
            json!({"flatten_arrays": true}),
        )
        .await;
        let f = &docs[0].fields;
        let mut ab: Vec<Value> = ["a.b", "a.b_2"].iter().map(|k| f[*k].clone()).collect();
        ab.sort_by_key(|v| v.as_i64());
        assert_eq!(ab, [json!(1), json!(2)], "{f:?}");
        let mut cx: Vec<Value> = ["c.0.x", "c.0.x_2"].iter().map(|k| f[*k].clone()).collect();
        cx.sort_by_key(|v| v.as_i64());
        assert_eq!(cx, [json!(3), json!(4)], "{f:?}");
        assert_eq!(f.len(), 4, "{f:?}");
    }

    #[test]
    fn insert_unique_takes_the_first_free_suffix() {
        let mut m = Map::new();
        insert_unique(&mut m, "k".into(), json!(1));
        insert_unique(&mut m, "k_2".into(), json!(2));
        insert_unique(&mut m, "k".into(), json!(3));
        assert_eq!(m["k"], json!(1));
        assert_eq!(m["k_2"], json!(2));
        assert_eq!(m["k_3"], json!(3));
    }

    #[test]
    fn unique_keys_pick_the_names_insert_unique_picks() {
        // Repeats, keys that look like suffixes, and suffixes of suffixes.
        let keys = [
            "k", "k_3", "k", "k", "k_2", "k", "j", "k_2", "k_2", "j", "k_6", "k", "k",
        ];
        let (mut one_by_one, mut shared) = (Map::new(), Map::new());
        let mut unique = UniqueKeys::default();
        for (i, key) in keys.iter().enumerate() {
            insert_unique(&mut one_by_one, (*key).to_owned(), json!(i));
            unique.insert(&mut shared, (*key).to_owned(), json!(i));
        }
        assert_eq!(shared.len(), keys.len(), "no value dropped");
        assert_eq!(shared, one_by_one);
    }

    #[tokio::test]
    async fn title_and_content_fields_are_mapped_and_removed() {
        let payload =
            r#"{"id": "doc 1", "headline": "Hello", "body": "World", "extra": "kept", "n": 3}"#;
        let cfg = json!({"title_field": "headline", "content_fields": ["body", "n"]});
        let docs = run(bytes(payload, None), cfg).await;
        let d = &docs[0];
        assert_eq!(d.id, "doc_1", "id is sanitized");
        assert_eq!(d.title.as_deref(), Some("Hello"));
        assert_eq!(d.content, "World 3");
        assert_eq!(d.fields.len(), 1);
        assert_eq!(d.fields["extra"], json!("kept"));
    }

    #[tokio::test]
    async fn custom_id_field_can_be_nested() {
        let payload = r#"[{"meta": {"key": "K1"}, "v": "a"}]"#;
        let docs = run(bytes(payload, None), json!({"id_field": "meta.key"})).await;
        assert_eq!(docs[0].id, "K1");
        assert!(!docs[0].fields.contains_key("meta.key"));
    }

    #[tokio::test]
    async fn max_depth_keeps_deep_objects_intact() {
        let payload = r#"{"a": {"b": {"c": {"d": 1}}}}"#;
        let docs = run(bytes(payload, None), json!({"max_depth": 2})).await;
        assert_eq!(docs[0].fields["a.b"], json!({"c": {"d": 1}}));
    }

    #[tokio::test]
    async fn reflattens_upstream_documents() {
        let mut d = Document::with_id("parent", "old content");
        d.title = Some("T".into());
        d.meta.page = Some(3);
        d.fields
            .insert("nested".into(), json!({"x": {"y": "deep"}, "list": [1, 2]}));
        let docs = run(PluginInput::Documents(vec![d]), json!({})).await;
        let out = &docs[0];
        assert_eq!(out.id, "parent", "id is kept when no id field is present");
        assert_eq!(out.title.as_deref(), Some("T"));
        assert_eq!(out.fields["nested.x.y"], json!("deep"));
        assert_eq!(out.fields["nested.list"], json!([1, 2]));
        assert_eq!(
            out.content, "old content",
            "an upstream content is kept, not rebuilt from string leaves"
        );
        assert_eq!(out.meta.page, Some(3), "meta is preserved");

        // An empty upstream content is filled from the string leaves.
        let mut d = Document::with_id("p1", "");
        d.fields
            .insert("nested".into(), json!({"x": {"y": "deep"}}));
        let docs = run(PluginInput::Documents(vec![d]), json!({})).await;
        assert_eq!(docs[0].content, "deep");

        // Many input is flattened too, and an upstream `content` survives when nothing else is textual.
        let d = Document::with_id("p2", "keep me");
        let docs = run(
            PluginInput::Many(vec![PluginOutput::Documents(vec![d])]),
            json!({}),
        )
        .await;
        assert_eq!(docs[0].content, "keep me");
    }

    /// Parsing a large payload must not hold the runtime thread: on a
    /// single-threaded runtime, a ticker task keeps running while it parses.
    #[tokio::test(flavor = "current_thread")]
    async fn parsing_runs_off_the_async_runtime() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let ticks = Arc::new(AtomicUsize::new(0));
        let ticker = tokio::spawn({
            let ticks = ticks.clone();
            async move {
                loop {
                    ticks.fetch_add(1, Ordering::Relaxed);
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
            }
        });
        let ndjson: String = (0..20_000)
            .map(|i| format!("{{\"id\": {i}, \"name\": \"row {i}\", \"n\": {{\"v\": {i}}}}}\n"))
            .collect();
        let docs = run(bytes(&ndjson, None), json!({})).await;
        ticker.abort();
        assert_eq!(docs.len(), 20_000);
        assert!(
            ticks.load(Ordering::Relaxed) > 0,
            "the runtime was blocked for the whole parse"
        );
    }

    #[tokio::test]
    async fn upstream_content_is_kept_over_string_fields() {
        // An inline document (or an extractor's output) with a body and other
        // string fields: the body must not be replaced by those fields.
        let mut d = Document::with_id("1", "long body");
        d.fields.insert("author".into(), json!("Ada"));
        let docs = run(PluginInput::Documents(vec![d]), json!({})).await;
        assert_eq!(docs[0].content, "long body");
        assert_eq!(docs[0].fields["author"], json!("Ada"), "fields are kept");

        // An explicit `content_fields` still decides.
        let mut d = Document::with_id("1", "long body");
        d.fields.insert("author".into(), json!("Ada"));
        let docs = run(
            PluginInput::Documents(vec![d]),
            json!({"content_fields": ["author"]}),
        )
        .await;
        assert_eq!(docs[0].content, "Ada");
    }

    #[tokio::test]
    async fn scalar_roots_and_errors() {
        let docs = run(bytes(r#"["hello", 42]"#, Some("vals.json")), json!({})).await;
        assert_eq!(docs[0].id, "vals_0");
        assert_eq!(docs[0].fields["value"], json!("hello"));
        assert_eq!(docs[0].content, "hello");
        assert_eq!(docs[1].fields["value"], json!(42));

        let plugin = JsonFlattenerPlugin::new();
        let ctx = ActivityContext::noop();
        let err = plugin
            .execute(&ctx, bytes("{not json", None), json!({}))
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::InvalidInput(_)), "{err}");
        let err = plugin
            .execute(&ctx, bytes("{}", None), json!({"max_depth": 0}))
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::InvalidConfig(_)), "{err}");
        let err = plugin
            .execute(&ctx, bytes("{}", None), json!({"bogus": true}))
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::InvalidConfig(_)), "{err}");

        ctx.cancellation_flag()
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let err = plugin
            .execute(&ctx, bytes("[1]", None), json!({}))
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::Cancelled));
    }

    fn capped(max_rows: u64, max_decoded_bytes: u64) -> DecodeLimits {
        DecodeLimits {
            max_rows,
            max_decoded_bytes,
        }
    }

    async fn refusal(limits: DecodeLimits, input: PluginInput, cfg: Value) -> String {
        match JsonFlattenerPlugin::with_limits(limits)
            .execute(&ActivityContext::noop(), input, cfg)
            .await
        {
            Err(PluginError::InvalidInput(m)) => m,
            other => panic!("expected InvalidInput, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn records_over_the_row_limit_are_refused_in_an_array_and_in_ndjson() {
        let limits = capped(3, u64::MAX);
        for payload in ["[1,1,1,1]", "1\n1\n1\n1\n", "[{\"a\":1},2,3,4]"] {
            let m = refusal(limits, bytes(payload, None), json!({})).await;
            assert!(m.contains("PARSER_MAX_ROWS"), "{payload}: {m}");
        }
        let lines = "{\"r\":[1,2]}\n{\"r\":[3,4]}";
        let m = refusal(limits, bytes(lines, None), json!({"root": "/r"})).await;
        assert!(m.contains("PARSER_MAX_ROWS"), "{m}");
        let out = JsonFlattenerPlugin::with_limits(limits)
            .execute(&ActivityContext::noop(), bytes("[1,2,3]", None), json!({}))
            .await
            .unwrap();
        assert!(matches!(out, PluginOutput::Documents(d) if d.len() == 3));
    }

    #[test]
    fn values_are_refused_while_they_are_parsed() {
        // 20 KB of `1,` would be 320 KB of nodes; 80 KB of `{"a":1},`, ten thousand maps.
        let ones = format!("[{}1]", "1,".repeat(10_000));
        let maps = format!("[{}1]", "{\"a\":1},".repeat(10_000));
        for payload in [&ones, &maps] {
            let limits = capped(u64::MAX, 64 * 1024);
            let mut budget = DecodeBudget::new(limits, NAME);
            let refused = parse_value(payload.as_bytes(), &mut budget);
            assert!(matches!(
                refused,
                Err(ParseError::Refused(PluginError::InvalidInput(m)))
                    if m.contains("PARSER_MAX_DECODED_MB")
            ));
            // It stopped at the limit instead of counting a finished value.
            assert!(budget.held() <= limits.max_memory(), "{}", budget.held());
        }
        // An object of one key takes a whole map node.
        let mut budget = DecodeBudget::new(DecodeLimits::default(), NAME);
        assert!(parse_value(maps.as_bytes(), &mut budget).is_ok());
        assert!(budget.held() > 10_000 * limits::map_memory(1));
    }

    #[test]
    fn the_counted_parser_reads_what_serde_json_reads() {
        for text in [
            r#"{"a":[1,-2,3.5,1e300,18446744073709551615,99999999999999999999],"b":{"c":null},"a":true}"#,
            r#" "\u00e9\n\ud83d\ude00" "#,
            "[]",
            "{}",
            "nul",
            "[1,]",
            "1 2",
            "",
            "\"\\ud800\"",
        ] {
            let mut budget = DecodeBudget::new(DecodeLimits::default(), NAME);
            match (
                parse_value(text.as_bytes(), &mut budget),
                serde_json::from_str::<Value>(text),
            ) {
                (Ok(a), Ok(b)) => assert_eq!(a, b),
                (Err(ParseError::Syntax(a)), Err(b)) => assert_eq!(a.to_string(), b.to_string()),
                _ => panic!("{text}: one parser accepts what the other refuses"),
            }
        }
        // Nesting stays bounded by serde_json's own recursion limit.
        let deep = "[".repeat(200);
        let mut budget = DecodeBudget::new(DecodeLimits::default(), NAME);
        assert!(matches!(
            parse_value(deep.as_bytes(), &mut budget),
            Err(ParseError::Syntax(e)) if e.to_string().contains("recursion")
        ));
    }

    /// One 1,000-byte key over 1,000 leaves: 10 KB of values, 1 MB of flattened keys.
    fn long_key() -> Value {
        let leaves: Map<String, Value> = (0..1_000).map(|i| (i.to_string(), json!(1))).collect();
        json!({ "k".repeat(1_000): leaves })
    }

    #[tokio::test]
    async fn a_long_key_repeated_over_many_leaves_is_refused() {
        let limits = capped(u64::MAX, 512 * 1024);
        let text = long_key().to_string();
        let m = refusal(limits, bytes(&text, None), json!({})).await;
        assert!(m.contains("PARSER_MAX_DECODED_MB"), "{m}");
        // Same through array indexes, and for the fields of an upstream document.
        let items: Vec<Value> = (0..1_000).map(|_| json!({"a": 1})).collect();
        let arrays = json!({ "k".repeat(1_000): items }).to_string();
        let flat = json!({"flatten_arrays": true});
        let m = refusal(limits, bytes(&arrays, None), flat).await;
        assert!(m.contains("PARSER_MAX_DECODED_MB"), "{m}");
        let doc = Document {
            fields: long_key().as_object().unwrap().clone(),
            ..Document::new("")
        };
        let m = refusal(limits, PluginInput::Documents(vec![doc]), json!({})).await;
        assert!(m.contains("PARSER_MAX_DECODED_MB"), "{m}");
    }

    #[test]
    fn values_of_other_formats_count_their_flattened_keys_on_the_callers_budget() {
        let mut budget = DecodeBudget::new(capped(u64::MAX, 256 * 1024), "x");
        let value = long_key();
        budget.hold(value_memory(&value)).unwrap();
        let (ctx, cfg) = (ActivityContext::noop(), FlattenConfig::default());
        let meta = DocumentMeta::default();
        let mut docs = DocumentBuilder::new(&ctx, &cfg, &meta, "x");
        let err = docs.push(value, "x_0".into(), &mut budget).unwrap_err();
        assert!(matches!(err, PluginError::InvalidInput(_)), "{err}");
    }

    #[tokio::test]
    async fn every_document_counts_even_when_its_value_is_tiny() {
        // 1,000 numbers are 32 KB of values, but 1,000 documents.
        let payload = format!("[{}1]", "1,".repeat(999));
        let limits = capped(u64::MAX, 100 * 1024);
        let m = refusal(limits, bytes(&payload, None), json!({})).await;
        assert!(m.contains("PARSER_MAX_DECODED_MB"), "{m}");
    }

    #[test]
    fn what_a_payload_takes_is_drawn_from_the_shared_memory_once() {
        use meili_ingest_plugin_sdk::memory::MemoryPool;
        let pool = MemoryPool::new(1 << 30);
        let ctx = ActivityContext::noop().with_memory(pool.lease(Default::default()));
        // The first line alone is 2 MB: parsed as a whole payload, then as a line.
        let line = format!("\"{}\"\n", "x".repeat(2 << 20));
        let data = line.repeat(2);
        let (roots, budget) = parse_payload(
            &ctx,
            data.as_bytes(),
            &Root::WrapperKeys,
            DecodeLimits::default(),
        )
        .unwrap();
        assert_eq!(roots.len(), 2);
        // The two texts, without the payload, which the worker already counted.
        assert!(budget.held() >= 2 * data.len() as u64);
        let texts = budget.held() - data.len() as u64;
        assert!(pool.used() >= texts);
        assert!(pool.used() < texts + (2 << 20), "{}", pool.used());
    }
}
