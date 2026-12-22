//! Shared data types: tenant context, documents, plugin I/O, pipeline definitions
//! and workflow payloads. Every public type is `Debug`, `Clone`, `Serialize` and
//! `Deserialize` so it can travel through Temporal payloads unchanged. `Debug` is
//! derived except on [`MeiliContext`], whose own impl redacts the API key.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::PluginError;

// ---------------------------------------------------------------------------
// Tenant context
// ---------------------------------------------------------------------------

/// Tenant context. Resolved once at the gateway from the Envoy-injected `X-Meili-*`
/// headers (or from env vars in standalone mode) and carried immutably through the
/// whole pipeline as part of the workflow input. Workers never read Meilisearch
/// credentials from the environment.
///
/// `host` and `api_key` are optional because a pipeline whose `meili_indexer` step names
/// a Meilisearch **connection** takes its destination from that connection, not from
/// the request — and a scheduled source run has no request at all. The `Option`
/// fields still deserialize the plain strings recorded in older workflow histories.
///
/// `Debug` prints `<redacted>` in place of the API key, here and in every type that
/// carries a context.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MeiliContext {
    /// Tenant id (from `X-Meili-Tenant-Id` or `X-Meili-Project-Id`).
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "project_id")]
    pub tenant_id: Option<String>,
    /// Full Meilisearch host URL (e.g. `https://xxx.us-west.meilisearch.io`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    /// Meilisearch API key with write access.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key: Option<String>,
    /// Target index. Fully resolved before the workflow starts (see index chain in SPEC §3.4).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index: Option<String>,
    /// Region tag for observability.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
}

impl std::fmt::Debug for MeiliContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MeiliContext")
            .field("tenant_id", &self.tenant_id)
            .field("host", &self.host)
            .field("api_key", &self.api_key.as_ref().map(|_| "<redacted>"))
            .field("index", &self.index)
            .field("region", &self.region)
            .finish()
    }
}

impl MeiliContext {
    /// Redacted view for logs: never prints the API key.
    pub fn redacted(&self) -> String {
        format!(
            "MeiliContext{{tenant_id={:?}, host={:?}, index={:?}, region={:?}}}",
            self.tenant_id, self.host, self.index, self.region
        )
    }
}

// ---------------------------------------------------------------------------
// Documents
// ---------------------------------------------------------------------------

/// Provenance and structural metadata attached to every document.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DocumentMeta {
    /// Where the content came from (filename, URL, S3 URI, ...).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    /// Original filename if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filename: Option<String>,
    /// MIME type of the original content.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime: Option<String>,
    /// 1-based page number (PDF, DOCX pages, slides, spreadsheet sheets...).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page: Option<u32>,
    /// Sheet / section / heading name when relevant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub section: Option<String>,
    /// 0-based chunk index, set by the chunker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chunk_index: Option<usize>,
    /// Total chunks produced from the parent document, set by the chunker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chunk_total: Option<usize>,
    /// Id of the document this one was derived from (chunk → parent).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
    /// Detected language (BCP-47) if any step produced it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub language: Option<String>,
    /// Free-form extra metadata.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub extra: BTreeMap<String, serde_json::Value>,
}

/// The unit of data flowing between steps and into Meilisearch.
///
/// `fields` carries arbitrary structured attributes (CSV columns, JSON keys, LLM
/// extractions). When indexed, the document is flattened as
/// `{ id, title?, content, ...fields, _meta: { ... } }`, with `_meta` left out
/// when the document carries no metadata.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Document {
    /// Stable identifier. Must be Meilisearch-safe (`[a-zA-Z0-9_-]`, ≤ 511 bytes).
    pub id: String,
    /// Optional title.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Main textual content.
    #[serde(default)]
    pub content: String,
    /// Structured attributes.
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub fields: serde_json::Map<String, serde_json::Value>,
    /// Provenance metadata.
    #[serde(default)]
    pub meta: DocumentMeta,
}

impl Document {
    /// Create a document with content and a fresh UUID id.
    pub fn new(content: impl Into<String>) -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            content: content.into(),
            ..Default::default()
        }
    }

    /// Create a document with an explicit id.
    pub fn with_id(id: impl Into<String>, content: impl Into<String>) -> Self {
        Self {
            id: sanitize_id(&id.into()),
            content: content.into(),
            ..Default::default()
        }
    }

    /// Flatten into the JSON object sent to Meilisearch.
    pub fn to_index_json(&self) -> serde_json::Value {
        self.clone().into_index_json()
    }

    /// [`Document::to_index_json`], moving the document's strings and fields into the
    /// result instead of copying them.
    pub fn into_index_json(self) -> serde_json::Value {
        let mut obj = serde_json::Map::new();
        obj.insert("id".into(), serde_json::Value::String(self.id));
        if let Some(t) = self.title {
            obj.insert("title".into(), serde_json::Value::String(t));
        }
        obj.insert("content".into(), serde_json::Value::String(self.content));
        for (k, v) in self.fields {
            if k != "id" && k != "content" && k != "_meta" {
                obj.insert(k, v);
            }
        }
        // No provenance at all (e.g. JSON records) → no `_meta` key, rather than an
        // empty `_meta: {}` on every document.
        if self.meta != DocumentMeta::default()
            && let Ok(meta) = serde_json::to_value(&self.meta)
        {
            obj.insert("_meta".into(), meta);
        }
        serde_json::Value::Object(obj)
    }
}

/// The stem a document id is built from: the filename without its extension, with
/// its folders kept (`reports/eu/a.pdf` → `reports_eu_a`), made id-safe by
/// [`name_id_part`]: sanitized like [`sanitize_id`], plus a short hash of the path when
/// it has non-ASCII characters (`報告.pdf` → `___<hash>`), so that two non-Latin
/// names never share a stem. Files of the same name in different folders of an archive thus get
/// different ids, while a plain filename gives the stem it always did. A Windows
/// path sent by an old browser (`C:\\docs\\a.pdf`) keeps only its last part.
/// `None` when nothing is left.
///
/// A stem longer than 400 bytes (a deeply nested archive member) is cut and ends with
/// a short hash of the whole path instead, so the `_<index>` / `_p<page>` suffix a
/// plugin appends always fits in an id and two long paths never share a stem.
pub fn filename_id_stem(filename: Option<&str>) -> Option<String> {
    let name = filename?;
    let name = name
        .rsplit('\\')
        .next()
        .unwrap_or(name)
        .trim_start_matches('/');
    let (dir, base) = match name.rsplit_once('/') {
        Some((dir, base)) => (dir, base),
        None => ("", name),
    };
    let stem = base
        .rsplit_once('.')
        .map(|(s, _)| s)
        .filter(|s| !s.is_empty())
        .unwrap_or(base);
    let joined = match (dir.is_empty(), stem.is_empty()) {
        (_, true) => return None,
        (true, false) => stem.to_string(),
        (false, false) => format!("{dir}/{stem}"),
    };
    Some(bound_stem(name_id_part(&joined), &joined))
}

/// A name (a filename stem, a sheet name) made into a part of a generated document
/// id: [`sanitize_id`] of it, followed by `_` and a short hash of the original
/// ([`origin_tag`]) when it has non-ASCII characters. [`sanitize_id`] turns each of
/// those into `_`, so `売上` and `在庫` would otherwise both become `__` and their
/// documents overwrite each other. An ASCII name gives exactly [`sanitize_id`]'s
/// result, so its ids stay what they always were.
///
/// Use it for names that ids are generated from, not for ids a user picked (an
/// `id_field` value), which must stay as given.
pub fn name_id_part(raw: &str) -> String {
    let mut part = sanitize_id(raw);
    if !raw.is_ascii() {
        truncate_at_char_boundary(&mut part, MAX_ID_LEN - ORIGIN_TAG_LEN - 1);
        part.push('_');
        part.push_str(&origin_tag(raw));
    }
    part
}

/// Make an arbitrary string a valid Meilisearch document id
/// (only `a-zA-Z0-9`, `-` and `_`; max 511 bytes).
pub fn sanitize_id(raw: &str) -> String {
    let mut out: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if out.is_empty() {
        out = Uuid::new_v4().to_string();
    }
    truncate_at_char_boundary(&mut out, MAX_ID_LEN);
    out
}

/// Longest stem of a generated id, so that an origin tag and the plugin's `_<index>` /
/// `_p<page>` / `_<sheet>_r<row>` suffixes always fit in Meilisearch's 511 bytes.
const MAX_STEM_LEN: usize = 400;

/// `raw` sanitized like [`sanitize_id`] and at most [`MAX_STEM_LEN`] bytes long. A
/// stem within the bound is returned as [`sanitize_id`] gives it; a longer one is cut
/// and ends with a short hash of the whole of `raw`, so that long stems sharing a
/// prefix stay distinct.
fn bounded_stem(raw: &str) -> String {
    bound_stem(sanitize_id(raw), raw)
}

/// `stem`, the id-safe form of `raw`, cut to [`MAX_STEM_LEN`] bytes as
/// [`bounded_stem`] does.
fn bound_stem(mut stem: String, raw: &str) -> String {
    if stem.len() > MAX_STEM_LEN {
        let hash = origin_tag(raw);
        truncate_at_char_boundary(&mut stem, MAX_STEM_LEN - hash.len() - 1);
        stem.push('_');
        stem.push_str(&hash);
    }
    stem
}

/// Meilisearch's limit on a document id, in bytes.
const MAX_ID_LEN: usize = 511;

/// `base` followed by `suffix` (`suffixed_id("report_p3", "_0")` → `report_p3_0`),
/// always within Meilisearch's 511-byte id limit.
///
/// While the two fit, this is plain concatenation, so ids that were valid stay
/// exactly as they were. When they do not, `base` is shortened and followed by a
/// short hash of the whole of it (`<shortened base>_<hash><suffix>`), so the suffix
/// is never cut off (which would give every `_<index>` the same id) and two long
/// bases sharing a prefix still get different ids. Both parts are expected to be
/// id-safe already (see [`sanitize_id`]).
pub fn suffixed_id(base: &str, suffix: &str) -> String {
    if base.len() + suffix.len() <= MAX_ID_LEN {
        return format!("{base}{suffix}");
    }
    let mut short = base.to_owned();
    truncate_at_char_boundary(
        &mut short,
        MAX_ID_LEN.saturating_sub(suffix.len() + 1 + ORIGIN_TAG_LEN),
    );
    let mut id = format!("{short}_{}{suffix}", origin_tag(base));
    truncate_at_char_boundary(&mut id, MAX_ID_LEN);
    id
}

/// Shorten `s` to at most `max` bytes. Sanitized ids are ASCII, so this never splits a
/// character there, but it stays safe for any input.
fn truncate_at_char_boundary(s: &mut String, max: usize) {
    if s.len() > max {
        let mut end = max;
        while !s.is_char_boundary(end) {
            end -= 1;
        }
        s.truncate(end);
    }
}

// ---------------------------------------------------------------------------
// Plugin I/O
// ---------------------------------------------------------------------------

/// Raw binary content plus what we know about it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Blob {
    /// The bytes (base64 in JSON).
    #[serde(with = "base64_bytes")]
    pub data: Vec<u8>,
    /// Detected MIME type.
    pub mime: String,
    /// Original filename if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filename: Option<String>,
    /// Stable identity of where the bytes came from, when they were fetched rather
    /// than uploaded: the URL (without its query string), the object-store URI, or the
    /// scheduled source. Generated document ids carry a short hash of it (see
    /// [`Blob::id_stem`]), so two origins whose filenames match (`a.example/data.json`
    /// and `b.example/data.json`) never share ids, while the same origin keeps its ids
    /// from one run to the next. `None` for uploads, whose ids come from the filename
    /// alone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<String>,
    /// The character encoding the server declared for the bytes: the `charset`
    /// parameter of the HTTP `Content-Type` they were fetched with, lower-cased
    /// (`windows-1252`, `shift_jis`). A declaration only: the bytes are not decoded or
    /// checked against it, and servers are sometimes wrong. `None` for uploads and
    /// when no charset was declared. [`Blob::mime`] never carries it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub charset: Option<String>,
}

/// Hex characters of the origin hash kept in ids (48 bits).
const ORIGIN_TAG_LEN: usize = 12;

/// Short, stable tag identifying `origin`: the first [`ORIGIN_TAG_LEN`] hex characters
/// of its BLAKE3 hash. Stable across releases and platforms, because ids built from it
/// must not change between two runs of the same source.
pub fn origin_tag(origin: &str) -> String {
    let mut hex = blake3::hash(origin.as_bytes()).to_hex().to_string();
    hex.truncate(ORIGIN_TAG_LEN);
    hex
}

impl Blob {
    /// Build a blob.
    pub fn new(data: Vec<u8>, mime: impl Into<String>, filename: Option<String>) -> Self {
        Self {
            data,
            mime: mime.into(),
            filename,
            origin: None,
            charset: None,
        }
    }

    /// Set (or clear) [`Blob::origin`]. An empty origin counts as none.
    pub fn with_origin(mut self, origin: Option<String>) -> Self {
        self.origin = origin.filter(|o| !o.is_empty());
        self
    }

    /// Set (or clear) [`Blob::charset`]. The label is trimmed and lower-cased; an empty
    /// one counts as none.
    pub fn with_charset(mut self, charset: Option<String>) -> Self {
        self.charset = charset
            .map(|c| c.trim().to_ascii_lowercase())
            .filter(|c| !c.is_empty());
        self
    }

    /// The [`origin_tag`] of this blob's origin, if it has one.
    pub fn origin_tag(&self) -> Option<String> {
        self.origin
            .as_deref()
            .filter(|o| !o.is_empty())
            .map(origin_tag)
    }

    /// `stem` with this blob's origin tag appended (`<stem>_<tag>`), or `stem` unchanged
    /// when the blob has no origin. A stem longer than 400 bytes is shortened first
    /// (cut, and ended with a short hash of the whole stem), so the tag and the suffix
    /// a plugin appends survive [`sanitize_id`]'s 511-byte cap.
    pub fn tag_id(&self, stem: impl Into<String>) -> String {
        let stem = stem.into();
        match self.origin_tag() {
            None if stem.len() > MAX_STEM_LEN => bounded_stem(&stem),
            None => stem,
            Some(tag) => format!("{}_{tag}", bounded_stem(&stem)),
        }
    }

    /// The stem generated document ids start with: [`filename_id_stem`] of the
    /// filename, or `fallback` without one, tagged with the origin ([`Blob::tag_id`]).
    ///
    /// * upload `report.pdf` → `report` (unchanged from earlier releases);
    /// * `https://a.example/export/report.pdf` → `report_<tag>`;
    /// * no filename and no origin → `fallback`, or a fresh UUID when it is empty.
    pub fn id_stem(&self, fallback: &str) -> String {
        let stem = filename_id_stem(self.filename.as_deref());
        if self.origin_tag().is_none() {
            return stem.unwrap_or_else(|| sanitize_id(fallback));
        }
        let stem = stem.unwrap_or_else(|| {
            if fallback.is_empty() {
                "doc".to_owned()
            } else {
                sanitize_id(fallback)
            }
        });
        self.tag_id(stem)
    }

    /// Interpret the bytes as UTF-8 text (lossy).
    pub fn text_lossy(&self) -> String {
        String::from_utf8_lossy(&self.data).into_owned()
    }
}

/// A reference to content the worker must fetch before running the plugin.
/// Plugins never see these: the activity runner resolves them into [`Blob`]s.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ContentRef {
    /// Public/authenticated HTTP(S) URL.
    Url {
        /// The URL.
        url: String,
        /// MIME hint.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mime: Option<String>,
        /// Filename hint.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filename: Option<String>,
    },
    /// `s3://bucket/key` (or any URI understood by the configured object store).
    S3 {
        /// The URI.
        uri: String,
        /// MIME hint.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mime: Option<String>,
        /// Filename hint.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filename: Option<String>,
    },
    /// An object in meili-ingest's own blob store (gateway staged an upload, or an
    /// activity spilled a large output). `uri` is relative to the configured store.
    Staged {
        /// Object key inside the blob store.
        uri: String,
        /// MIME hint.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mime: Option<String>,
        /// Filename hint.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filename: Option<String>,
        /// [`Blob::origin`] of the staged bytes (a source run's fetch, a file of a
        /// fetched archive). `None` for uploads.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        origin: Option<String>,
        /// [`Blob::charset`] of the staged bytes, so it survives staging.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        charset: Option<String>,
    },
}

impl ContentRef {
    /// MIME hint, whichever variant.
    pub fn mime(&self) -> Option<&str> {
        match self {
            ContentRef::Url { mime, .. }
            | ContentRef::S3 { mime, .. }
            | ContentRef::Staged { mime, .. } => mime.as_deref(),
        }
    }

    /// Filename hint, whichever variant.
    pub fn filename(&self) -> Option<&str> {
        match self {
            ContentRef::Url { filename, .. }
            | ContentRef::S3 { filename, .. }
            | ContentRef::Staged { filename, .. } => filename.as_deref(),
        }
    }

    /// The location string.
    pub fn location(&self) -> &str {
        match self {
            ContentRef::Url { url, .. } => url,
            ContentRef::S3 { uri, .. } | ContentRef::Staged { uri, .. } => uri,
        }
    }
}

/// What a plugin receives.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub enum PluginInput {
    /// Raw bytes (file upload, fetched URL, previous step's binary output).
    Bytes(Blob),
    /// Content that still has to be fetched. Resolved by the worker before dispatch.
    Ref(ContentRef),
    /// Structured documents (from a previous step or inline JSON in the request).
    Documents(Vec<Document>),
    /// Merged outputs of a fan-out step (one entry per parallel branch).
    Many(Vec<PluginOutput>),
    /// Nothing.
    Empty,
}

impl PluginInput {
    /// Which [`InputKind`] this is.
    pub fn kind(&self) -> InputKind {
        match self {
            PluginInput::Bytes(_) => InputKind::Bytes,
            PluginInput::Ref(_) => InputKind::Ref,
            PluginInput::Documents(_) => InputKind::Documents,
            PluginInput::Many(_) => InputKind::Many,
            PluginInput::Empty => InputKind::Empty,
        }
    }

    /// Return the bytes or an `InvalidInput` error.
    pub fn into_bytes(self) -> Result<Blob, PluginError> {
        match self {
            PluginInput::Bytes(b) => Ok(b),
            other => Err(PluginError::InvalidInput(format!(
                "expected bytes, got {:?}",
                other.kind()
            ))),
        }
    }

    /// Return the documents, flattening `Many` (recursively) into one list.
    /// Errors on `Bytes`/`Ref`.
    pub fn into_documents(self) -> Result<Vec<Document>, PluginError> {
        match self {
            PluginInput::Documents(d) => Ok(d),
            PluginInput::Many(outs) => {
                let mut all = Vec::new();
                for o in outs {
                    all.extend(o.into_documents()?);
                }
                Ok(all)
            }
            PluginInput::Empty => Ok(Vec::new()),
            other => Err(PluginError::InvalidInput(format!(
                "expected documents, got {:?}",
                other.kind()
            ))),
        }
    }

    /// Approximate size in bytes of the content carried: ids, titles, text and fields
    /// (used for metering; document metadata and JSON escaping are not counted).
    pub fn approx_size(&self) -> usize {
        match self {
            PluginInput::Bytes(b) => b.data.len() * 4 / 3,
            PluginInput::Ref(_) => 256,
            PluginInput::Documents(d) => d.iter().map(doc_size).sum(),
            PluginInput::Many(m) => m.iter().map(PluginOutput::approx_size).sum(),
            PluginInput::Empty => 8,
        }
    }
}

impl From<PluginOutput> for PluginInput {
    fn from(o: PluginOutput) -> Self {
        match o {
            PluginOutput::Bytes(b) => PluginInput::Bytes(b),
            PluginOutput::Ref(r) => PluginInput::Ref(r),
            PluginOutput::Documents(d) => PluginInput::Documents(d),
            PluginOutput::Many(m) => PluginInput::Many(m),
            PluginOutput::Indexed(_) | PluginOutput::Empty => PluginInput::Empty,
        }
    }
}

/// Result of pushing documents to Meilisearch.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexReport {
    /// Index the documents went to.
    pub index: String,
    /// Number of documents sent.
    pub document_count: usize,
    /// Meilisearch task uids created.
    pub task_uids: Vec<u32>,
}

/// What a plugin returns.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub enum PluginOutput {
    /// Binary output (e.g. audio extracted from video).
    Bytes(Blob),
    /// Large output spilled to the blob store by the worker. Plugins never return this
    /// themselves; the worker rewrites oversized outputs into it.
    Ref(ContentRef),
    /// Documents.
    Documents(Vec<Document>),
    /// Fan-out results, one per branch.
    Many(Vec<PluginOutput>),
    /// Terminal result of the indexer.
    Indexed(IndexReport),
    /// Nothing.
    Empty,
}

impl PluginOutput {
    /// Which [`OutputKind`] this is.
    pub fn kind(&self) -> OutputKind {
        match self {
            PluginOutput::Bytes(_) => OutputKind::Bytes,
            PluginOutput::Ref(_) => OutputKind::Ref,
            PluginOutput::Documents(_) => OutputKind::Documents,
            PluginOutput::Many(_) => OutputKind::Many,
            PluginOutput::Indexed(_) => OutputKind::Indexed,
            PluginOutput::Empty => OutputKind::Empty,
        }
    }

    /// Flatten into a document list (recursing through `Many`). `Indexed`/`Empty` → empty.
    pub fn into_documents(self) -> Result<Vec<Document>, PluginError> {
        match self {
            PluginOutput::Documents(d) => Ok(d),
            PluginOutput::Many(m) => {
                let mut all = Vec::new();
                for o in m {
                    all.extend(o.into_documents()?);
                }
                Ok(all)
            }
            PluginOutput::Indexed(_) | PluginOutput::Empty => Ok(Vec::new()),
            other => Err(PluginError::InvalidInput(format!(
                "expected documents, got {:?}",
                other.kind()
            ))),
        }
    }

    /// Number of documents, recursively.
    pub fn document_count(&self) -> usize {
        match self {
            PluginOutput::Documents(d) => d.len(),
            PluginOutput::Many(m) => m.iter().map(PluginOutput::document_count).sum(),
            PluginOutput::Indexed(r) => r.document_count,
            _ => 0,
        }
    }

    /// Approximate size in bytes of the content carried: ids, titles, text and fields.
    /// Used for metering. It leaves out document metadata and JSON escaping, so it is
    /// not the size of the serialized value: see
    /// [`PluginOutput::serialized_size_exceeds`] for that.
    pub fn approx_size(&self) -> usize {
        match self {
            PluginOutput::Bytes(b) => b.data.len() * 4 / 3,
            PluginOutput::Ref(_) => 256,
            PluginOutput::Documents(d) => d.iter().map(doc_size).sum(),
            PluginOutput::Many(m) => m.iter().map(PluginOutput::approx_size).sum(),
            PluginOutput::Indexed(_) => 128,
            PluginOutput::Empty => 8,
        }
    }

    /// Whether this output serializes to more than `limit` bytes of JSON, the form it
    /// takes in a Temporal payload. Exact (metadata, escaping and nesting included),
    /// without building the JSON, and it stops as soon as the limit is passed.
    ///
    /// An output that cannot be serialized at all also returns `true`: the caller's
    /// own serialization then reports the error.
    pub fn serialized_size_exceeds(&self, limit: usize) -> bool {
        // Binary content is base64-encoded in one piece: rule out the large ones from
        // their length alone, before any of it is encoded.
        if self.base64_len() > limit {
            return true;
        }
        serde_json::to_writer(LimitedCounter { left: limit }, self).is_err()
    }

    /// Bytes the base64 of every [`PluginOutput::Bytes`] in here takes once serialized.
    fn base64_len(&self) -> usize {
        match self {
            PluginOutput::Bytes(b) => b.data.len().div_ceil(3).saturating_mul(4),
            PluginOutput::Many(m) => m
                .iter()
                .map(PluginOutput::base64_len)
                .fold(0, usize::saturating_add),
            _ => 0,
        }
    }
}

/// A writer that keeps nothing and fails once more than `left` bytes went through.
struct LimitedCounter {
    left: usize,
}

impl std::io::Write for LimitedCounter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self.left.checked_sub(buf.len()) {
            Some(left) => {
                self.left = left;
                Ok(buf.len())
            }
            None => Err(std::io::Error::other("size limit exceeded")),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn doc_size(d: &Document) -> usize {
    d.id.len()
        + d.content.len()
        + d.title.as_ref().map(String::len).unwrap_or(0)
        + serde_json::to_vec(&d.fields).map(|v| v.len()).unwrap_or(0)
        + 256
}

/// Input variants a plugin declares it accepts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InputKind {
    /// [`PluginInput::Bytes`]
    Bytes,
    /// [`PluginInput::Ref`] (only plugins that stream their own input, e.g. an S3 downloader)
    Ref,
    /// [`PluginInput::Documents`]
    Documents,
    /// [`PluginInput::Many`]
    Many,
    /// [`PluginInput::Empty`]
    Empty,
}

/// Output variants a plugin declares it produces.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputKind {
    /// [`PluginOutput::Bytes`]
    Bytes,
    /// [`PluginOutput::Ref`]
    Ref,
    /// [`PluginOutput::Documents`]
    Documents,
    /// [`PluginOutput::Many`]
    Many,
    /// [`PluginOutput::Indexed`]
    Indexed,
    /// [`PluginOutput::Empty`]
    Empty,
}

/// How a plugin is executed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum PluginKind {
    /// Compiled into the worker binary.
    #[default]
    Builtin,
    /// Loaded at runtime via extism/wasmtime.
    Wasm,
    /// Remote container called over gRPC.
    Grpc,
}

/// Static description of a plugin.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PluginManifest {
    /// Unique plugin name referenced by `steps[].plugin` (snake_case).
    pub name: String,
    /// Semver version string.
    pub version: String,
    /// Human description.
    #[serde(default)]
    pub description: String,
    /// Input variants accepted.
    #[serde(default)]
    pub accepts: Vec<InputKind>,
    /// Output variant produced.
    pub produces: OutputKind,
    /// JSON Schema for the step `config:` block.
    #[serde(default = "default_schema")]
    pub config_schema: serde_json::Value,
    /// Execution kind.
    #[serde(default)]
    pub kind: PluginKind,
    /// MIME types this plugin is designed for (informational; used by `GET /plugins`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub content_types: Vec<String>,
}

fn default_schema() -> serde_json::Value {
    serde_json::json!({"type": "object"})
}

impl PluginManifest {
    /// Start a manifest with name and version.
    pub fn new(name: impl Into<String>, version: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            version: version.into(),
            description: String::new(),
            accepts: vec![],
            produces: OutputKind::Documents,
            config_schema: default_schema(),
            kind: PluginKind::Builtin,
            content_types: vec![],
        }
    }
    /// Set the description.
    pub fn description(mut self, d: impl Into<String>) -> Self {
        self.description = d.into();
        self
    }
    /// Set accepted input kinds.
    pub fn accepts(mut self, kinds: impl IntoIterator<Item = InputKind>) -> Self {
        self.accepts = kinds.into_iter().collect();
        self
    }
    /// Set produced output kind.
    pub fn produces(mut self, kind: OutputKind) -> Self {
        self.produces = kind;
        self
    }
    /// Set the JSON Schema of the config block.
    pub fn config_schema(mut self, schema: serde_json::Value) -> Self {
        self.config_schema = schema;
        self
    }
    /// Set the execution kind.
    pub fn kind(mut self, kind: PluginKind) -> Self {
        self.kind = kind;
        self
    }
    /// Set the MIME types this plugin handles.
    pub fn content_types<S: Into<String>>(mut self, types: impl IntoIterator<Item = S>) -> Self {
        self.content_types = types.into_iter().map(Into::into).collect();
        self
    }
    /// Whether the plugin accepts this input kind.
    pub fn accepts_kind(&self, kind: InputKind) -> bool {
        self.accepts.contains(&kind)
    }
}

// ---------------------------------------------------------------------------
// Usage / metering
// ---------------------------------------------------------------------------

/// Billable work a step performed, reported by the plugin itself.
///
/// Document and byte counts are observed by the worker, but only the plugin knows
/// what it spent on an external service: tokens burnt on an LLM, seconds of audio
/// sent to a transcription endpoint, pages rendered. Plugins accumulate these through
/// [`crate::ActivityContext::record_usage`]; the worker reads them back after
/// `execute` and ships them with the step's usage event.
///
/// Every field is additive so units merge cleanly across fan-out branches.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct UsageUnits {
    /// Prompt tokens billed by an LLM or VLM provider.
    #[serde(default)]
    pub llm_input_tokens: u64,
    /// Completion tokens billed by an LLM or VLM provider.
    #[serde(default)]
    pub llm_output_tokens: u64,
    /// Calls made to an LLM-compatible endpoint.
    #[serde(default)]
    pub llm_requests: u64,
    /// Seconds of audio submitted to (or decoded for) a speech-to-text endpoint.
    #[serde(default)]
    pub audio_seconds: f64,
    /// Pages, slides or sheets extracted.
    #[serde(default)]
    pub pages: u64,
    /// Images processed.
    #[serde(default)]
    pub images: u64,
    /// Any other billable call to a third-party service.
    #[serde(default)]
    pub external_requests: u64,
    /// What glutony paid providers for these units, in micro-USD (spec §5.1).
    #[serde(default)]
    pub cost_micro_usd: u64,
    /// Provider calls the cost table could not price (billed at 0, flagged).
    #[serde(default)]
    pub unpriced_calls: u64,
}

impl UsageUnits {
    /// Nothing consumed.
    pub fn none() -> Self {
        Self::default()
    }

    /// Whether anything at all was recorded (used to skip empty usage rows).
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    /// Add another set of units into this one.
    pub fn merge(&mut self, other: UsageUnits) {
        // Saturating: a wrap would turn an over-count into an under-charge (release) or a
        // panic (debug). `audio_seconds` is a float and cannot wrap.
        self.llm_input_tokens = self.llm_input_tokens.saturating_add(other.llm_input_tokens);
        self.llm_output_tokens = self
            .llm_output_tokens
            .saturating_add(other.llm_output_tokens);
        self.llm_requests = self.llm_requests.saturating_add(other.llm_requests);
        self.audio_seconds += other.audio_seconds;
        self.pages = self.pages.saturating_add(other.pages);
        self.images = self.images.saturating_add(other.images);
        self.external_requests = self
            .external_requests
            .saturating_add(other.external_requests);
        self.cost_micro_usd = self.cost_micro_usd.saturating_add(other.cost_micro_usd);
        self.unpriced_calls = self.unpriced_calls.saturating_add(other.unpriced_calls);
    }

    /// One LLM call with its token counts.
    pub fn llm(input_tokens: u64, output_tokens: u64) -> Self {
        Self {
            llm_input_tokens: input_tokens,
            llm_output_tokens: output_tokens,
            llm_requests: 1,
            ..Default::default()
        }
    }

    /// One transcription call over `seconds` of audio.
    pub fn transcription(seconds: f64) -> Self {
        Self {
            audio_seconds: seconds,
            external_requests: 1,
            ..Default::default()
        }
    }

    /// `count` pages, slides or sheets extracted.
    pub fn pages(count: u64) -> Self {
        Self {
            pages: count,
            ..Default::default()
        }
    }
}

// ---------------------------------------------------------------------------
// Pipeline definition
// ---------------------------------------------------------------------------

/// Backoff strategy for step retries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum Backoff {
    /// Doubles each attempt.
    #[default]
    Exponential,
    /// Constant interval.
    Linear,
    /// Retry immediately.
    None,
}

/// Retry policy for a step.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetryConfig {
    /// Maximum attempts including the first one.
    #[serde(default = "default_max_attempts")]
    pub max_attempts: u32,
    /// Backoff strategy.
    #[serde(default)]
    pub backoff: Backoff,
    /// Initial interval in seconds.
    #[serde(default = "default_initial_interval")]
    pub initial_interval_secs: u64,
}

fn default_max_attempts() -> u32 {
    3
}
fn default_initial_interval() -> u64 {
    1
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: default_max_attempts(),
            backoff: Backoff::Exponential,
            initial_interval_secs: default_initial_interval(),
        }
    }
}

/// One node of the pipeline DAG.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StepDefinition {
    /// Unique step id within the pipeline.
    pub id: String,
    /// Plugin name (matches [`PluginManifest::name`]).
    pub plugin: String,
    /// Steps this one waits for. Empty = runs on the initial input (or after the previous
    /// step when using the implicit sequential form, see [`PipelineDefinition::normalize`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub depends_on: Vec<String>,
    /// JSONPath into the (single) upstream output; each match becomes one parallel activity.
    /// The canonical value is `$.documents`, meaning "one activity per document".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fan_out: Option<String>,
    /// Plugin config block.
    #[serde(default = "empty_object")]
    pub config: serde_json::Value,
    /// Start-to-close timeout in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
    /// Retry policy (defaults to 3 attempts, exponential).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<RetryConfig>,
}

fn empty_object() -> serde_json::Value {
    serde_json::Value::Object(Default::default())
}

impl StepDefinition {
    /// Minimal step.
    pub fn new(id: impl Into<String>, plugin: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            plugin: plugin.into(),
            depends_on: vec![],
            fan_out: None,
            config: empty_object(),
            timeout_secs: None,
            retry: None,
        }
    }
    /// Set dependencies.
    pub fn depends_on<S: Into<String>>(mut self, deps: impl IntoIterator<Item = S>) -> Self {
        self.depends_on = deps.into_iter().map(Into::into).collect();
        self
    }
    /// Set config.
    pub fn config(mut self, config: serde_json::Value) -> Self {
        self.config = config;
        self
    }
    /// Set fan-out path.
    pub fn fan_out(mut self, path: impl Into<String>) -> Self {
        self.fan_out = Some(path.into());
        self
    }
    /// Set timeout.
    pub fn timeout_secs(mut self, secs: u64) -> Self {
        self.timeout_secs = Some(secs);
        self
    }
    /// Effective timeout (default 300s).
    pub fn effective_timeout_secs(&self) -> u64 {
        self.timeout_secs.unwrap_or(300)
    }
    /// Effective retry config.
    pub fn effective_retry(&self) -> RetryConfig {
        self.retry.clone().unwrap_or_default()
    }
}

/// When a pipeline is auto-selected by `POST /ingest`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PipelineTrigger {
    /// MIME types (exact match, or `type/*` wildcard).
    #[serde(default)]
    pub content_types: Vec<String>,
    /// Glob on the filename (e.g. `contract_*.pdf`), at most
    /// [`MAX_FILENAME_PATTERN_LEN`] characters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filename_pattern: Option<String>,
    /// Index to write to when this pipeline is selected (overrides header/query).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_pattern: Option<String>,
}

/// A full pipeline. Stored as JSONB in Postgres, authored as YAML or JSON.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PipelineDefinition {
    /// Unique id, e.g. `builtin.pdf` or `my-pdf-with-enrichment`.
    pub uid: String,
    /// Display name.
    #[serde(default)]
    pub name: String,
    /// Description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Version, bumped on update.
    #[serde(default = "one")]
    pub version: u32,
    /// Auto-routing trigger.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger: Option<PipelineTrigger>,
    /// Steps (a DAG).
    pub steps: Vec<StepDefinition>,
    /// True for pipelines compiled into the control plane (cannot be deleted).
    #[serde(default)]
    pub builtin: bool,
    /// Tenant scope. `None` = global.
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "project_id")]
    pub tenant_id: Option<String>,
}

fn one() -> u32 {
    1
}

/// Errors from pipeline validation.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Serialize, Deserialize)]
pub enum PipelineError {
    /// No steps.
    #[error("pipeline has no steps")]
    Empty,
    /// Empty or invalid uid.
    #[error("invalid pipeline uid {0:?}: must be non-empty and match [a-zA-Z0-9._-]+")]
    InvalidUid(String),
    /// Two steps share an id.
    #[error("duplicate step id {0:?}")]
    DuplicateStep(String),
    /// `depends_on` names a step that does not exist.
    #[error("step {step:?} depends on unknown step {dep:?}")]
    UnknownDependency {
        /// The step.
        step: String,
        /// The missing dependency.
        dep: String,
    },
    /// Cycle detected.
    #[error("pipeline has a cycle involving steps {0:?}")]
    Cycle(Vec<String>),
    /// A fan-out step must have exactly one dependency.
    #[error("fan_out step {0:?} must depend on exactly one step")]
    FanOutArity(String),
    /// Unsupported fan-out path.
    #[error(
        "fan_out path {path:?} on step {step:?} is not supported (use \"$.documents\" or \"$.many\")"
    )]
    FanOutPath {
        /// The step.
        step: String,
        /// The path.
        path: String,
    },
    /// A `meili_indexer` step sets `prune: true` and fans out over parts of its
    /// input: each branch would see only some documents of a parent and delete the
    /// ones its sibling branches just added.
    #[error(
        "step {step:?} sets `prune` on meili_indexer with fan_out {path:?}: each branch \
         would delete the documents its sibling branches add; remove fan_out (or use \"$\") \
         or turn prune off"
    )]
    PruneWithFanOut {
        /// The step.
        step: String,
        /// The fan-out path.
        path: String,
    },
    /// `trigger.filename_pattern` is longer than [`MAX_FILENAME_PATTERN_LEN`].
    #[error("trigger.filename_pattern is {len} characters long, the maximum is {max}")]
    FilenamePatternTooLong {
        /// Length of the pattern, in characters.
        len: usize,
        /// The maximum.
        max: usize,
    },
    /// More than [`MAX_PIPELINE_STEPS`] steps.
    #[error("pipeline has {count} steps, the maximum is {max}")]
    TooManySteps {
        /// How many steps it has.
        count: usize,
        /// The maximum.
        max: usize,
    },
    /// A step's `id` or `plugin` is longer than [`MAX_STEP_NAME_LEN`]. The step is named
    /// by its position: the text itself is what is too long.
    #[error("steps[{index}].{field} is {len} characters long, the maximum is {max}")]
    StepNameTooLong {
        /// Position of the step.
        index: usize,
        /// `id` or `plugin`.
        field: String,
        /// Length of the text, in characters.
        len: usize,
        /// The maximum.
        max: usize,
    },
}

impl PipelineDefinition {
    /// Parse from YAML or JSON (tries JSON first, then YAML) and normalize.
    pub fn parse(text: &str) -> Result<Self, String> {
        let mut def: PipelineDefinition = match serde_json::from_str(text) {
            Ok(v) => v,
            Err(_) => serde_yaml_from_str(text)?,
        };
        def.normalize();
        Ok(def)
    }

    /// Apply the implicit sequential rule: a step with no `depends_on` that is **not** the
    /// first step depends on the step right before it. Steps that explicitly want to run
    /// on the initial input in parallel with others should set `depends_on: []`
    /// explicitly and be listed first — in practice, list root steps first.
    ///
    /// This is deliberately simple: authors writing linear pipelines never need
    /// `depends_on`; authors writing DAGs write `depends_on` on every non-root step.
    pub fn normalize(&mut self) {
        let has_any_explicit = self.steps.iter().any(|s| !s.depends_on.is_empty());
        if has_any_explicit {
            // Explicit DAG mode: only fill in the very common "first step(s) are roots,
            // remaining steps without depends_on follow the previous step" pattern
            // when the previous step exists and the step isn't a root.
            for i in 1..self.steps.len() {
                if self.steps[i].depends_on.is_empty() {
                    let prev = self.steps[i - 1].id.clone();
                    self.steps[i].depends_on = vec![prev];
                }
            }
        } else {
            for i in 1..self.steps.len() {
                let prev = self.steps[i - 1].id.clone();
                self.steps[i].depends_on = vec![prev];
            }
        }
        if self.name.is_empty() {
            self.name = self.uid.clone();
        }
    }

    /// [`validate`](Self::validate) plus the checks that only apply when a pipeline is
    /// created or updated: a `trigger.filename_pattern` longer than
    /// [`MAX_FILENAME_PATTERN_LEN`], more than [`MAX_PIPELINE_STEPS`] steps, and a step
    /// `id` or `plugin` longer than [`MAX_STEP_NAME_LEN`] are rejected.
    ///
    /// The save paths call this one. The worker calls `validate` at the start of every
    /// job and on replay, so a pipeline stored before such a check existed keeps
    /// running and is only refused on its next save.
    pub fn validate_for_save(&self) -> Result<Vec<String>, PipelineError> {
        let order = self.validate()?;
        if let Some(pattern) = self
            .trigger
            .as_ref()
            .and_then(|t| t.filename_pattern.as_deref())
        {
            let len = pattern.chars().count();
            if len > MAX_FILENAME_PATTERN_LEN {
                return Err(PipelineError::FilenamePatternTooLong {
                    len,
                    max: MAX_FILENAME_PATTERN_LEN,
                });
            }
        }
        if self.steps.len() > MAX_PIPELINE_STEPS {
            return Err(PipelineError::TooManySteps {
                count: self.steps.len(),
                max: MAX_PIPELINE_STEPS,
            });
        }
        for (index, step) in self.steps.iter().enumerate() {
            for (field, text) in [("id", &step.id), ("plugin", &step.plugin)] {
                let len = text.chars().count();
                if len > MAX_STEP_NAME_LEN {
                    return Err(PipelineError::StepNameTooLong {
                        index,
                        field: field.into(),
                        len,
                        max: MAX_STEP_NAME_LEN,
                    });
                }
            }
        }
        Ok(order)
    }

    /// Validate structure and return a topological order (Kahn's algorithm). Steps
    /// with no mutual dependency are ordered by their position in `steps` for
    /// determinism.
    ///
    /// Structure only: the worker runs it on every job, so a check that a stored
    /// pipeline may predate belongs in [`validate_for_save`](Self::validate_for_save).
    pub fn validate(&self) -> Result<Vec<String>, PipelineError> {
        if self.uid.is_empty()
            || !self
                .uid
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
        {
            return Err(PipelineError::InvalidUid(self.uid.clone()));
        }
        if self.steps.is_empty() {
            return Err(PipelineError::Empty);
        }
        let mut ids = HashSet::new();
        for s in &self.steps {
            if !ids.insert(s.id.as_str()) {
                return Err(PipelineError::DuplicateStep(s.id.clone()));
            }
        }
        for s in &self.steps {
            for d in &s.depends_on {
                if !ids.contains(d.as_str()) {
                    return Err(PipelineError::UnknownDependency {
                        step: s.id.clone(),
                        dep: d.clone(),
                    });
                }
            }
            if let Some(path) = &s.fan_out {
                if s.depends_on.len() != 1 {
                    return Err(PipelineError::FanOutArity(s.id.clone()));
                }
                if !matches!(path.as_str(), "$.documents" | "$.many" | "$") {
                    return Err(PipelineError::FanOutPath {
                        step: s.id.clone(),
                        path: path.clone(),
                    });
                }
                // `prune` assumes the step sees every current document of a parent.
                if s.plugin == INDEXER_PLUGIN
                    && path != "$"
                    && s.config.get("prune") == Some(&serde_json::Value::Bool(true))
                {
                    return Err(PipelineError::PruneWithFanOut {
                        step: s.id.clone(),
                        path: path.clone(),
                    });
                }
            }
        }
        // Kahn
        let index: HashMap<&str, usize> = self
            .steps
            .iter()
            .enumerate()
            .map(|(i, s)| (s.id.as_str(), i))
            .collect();
        let mut indegree = vec![0usize; self.steps.len()];
        let mut children: Vec<Vec<usize>> = vec![vec![]; self.steps.len()];
        for (i, s) in self.steps.iter().enumerate() {
            for d in &s.depends_on {
                let j = index[d.as_str()];
                indegree[i] += 1;
                children[j].push(i);
            }
        }
        let mut queue: VecDeque<usize> = (0..self.steps.len())
            .filter(|&i| indegree[i] == 0)
            .collect();
        let mut order = Vec::with_capacity(self.steps.len());
        while let Some(i) = queue.pop_front() {
            order.push(self.steps[i].id.clone());
            let mut ready: Vec<usize> = Vec::new();
            for &c in &children[i] {
                indegree[c] -= 1;
                if indegree[c] == 0 {
                    ready.push(c);
                }
            }
            ready.sort_unstable();
            queue.extend(ready);
        }
        if order.len() != self.steps.len() {
            let stuck: Vec<String> = self
                .steps
                .iter()
                .enumerate()
                .filter(|(i, _)| indegree[*i] > 0)
                .map(|(_, s)| s.id.clone())
                .collect();
            return Err(PipelineError::Cycle(stuck));
        }
        Ok(order)
    }

    /// Look up a step by id.
    pub fn step(&self, id: &str) -> Option<&StepDefinition> {
        self.steps.iter().find(|s| s.id == id)
    }

    /// Whether this pipeline supplies its own Meilisearch destination: it has at least
    /// one `meili_indexer` step and **every** such step names a connection.
    ///
    /// When true, a request needs no `X-Meili-*` context and a scheduled source may run
    /// the pipeline. A pipeline with no indexer step returns false, so it keeps
    /// requiring a context exactly as before connections existed.
    pub fn pins_destination(&self) -> bool {
        let mut indexers = self
            .steps
            .iter()
            .filter(|s| s.plugin == INDEXER_PLUGIN)
            .peekable();
        indexers.peek().is_some() && indexers.all(|s| pinned_connection(&s.config).is_some())
    }

    /// The `index` each `meili_indexer` step names in its own config, in step order.
    ///
    /// A step-level `index` beats the request's ([`inject_meili_context`] only fills an
    /// unset one), so these are where the pipeline writes whatever the request says.
    pub fn step_indexes(&self) -> impl Iterator<Item = &str> {
        self.steps
            .iter()
            .filter(|s| s.plugin == INDEXER_PLUGIN)
            .filter_map(|s| s.config.get("index").and_then(serde_json::Value::as_str))
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    /// The one index this pipeline always writes to: every `meili_indexer` step names
    /// it itself. `None` when there is no indexer, or any indexer leaves its index to
    /// the request, or two indexers disagree.
    pub fn fixed_index(&self) -> Option<&str> {
        let indexers = self
            .steps
            .iter()
            .filter(|s| s.plugin == INDEXER_PLUGIN)
            .count();
        let named: Vec<&str> = self.step_indexes().collect();
        match named.first() {
            Some(first) if named.len() == indexers && named.iter().all(|i| i == first) => {
                Some(first)
            }
            _ => None,
        }
    }

    /// Whether this pipeline's trigger matches a MIME type / filename.
    pub fn trigger_matches(&self, mime: &str, filename: Option<&str>) -> bool {
        let Some(t) = &self.trigger else { return false };
        let mime_ok = t.content_types.iter().any(|ct| mime_matches(ct, mime));
        if !mime_ok && !t.content_types.is_empty() {
            return false;
        }
        match (&t.filename_pattern, filename) {
            (Some(pat), Some(name)) => glob_match(pat, name),
            (Some(_), None) => false,
            (None, _) => mime_ok,
        }
    }
}

fn serde_yaml_from_str(text: &str) -> Result<PipelineDefinition, String> {
    // Keep serde_yaml out of the public dependency surface of the SDK: a tiny
    // YAML→JSON bridge is provided by the caller (gateway/control-plane) in practice,
    // but we support it here too when the `yaml` cfg is on. Without it, report a
    // helpful error.
    #[cfg(any(test, feature = "yaml"))]
    {
        serde_yaml::from_str(text).map_err(|e| format!("invalid pipeline YAML/JSON: {e}"))
    }
    #[cfg(not(any(test, feature = "yaml")))]
    {
        let _ = text;
        Err("pipeline text is not valid JSON (enable the `yaml` feature to parse YAML)".into())
    }
}

/// `type/*` aware MIME match. `type/subtype;params` on the right side is tolerated.
pub fn mime_matches(pattern: &str, mime: &str) -> bool {
    let mime = mime
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let pattern = pattern.trim().to_ascii_lowercase();
    if pattern == "*/*" || pattern == "*" {
        return true;
    }
    if let Some(prefix) = pattern.strip_suffix("/*") {
        return mime.split('/').next() == Some(prefix);
    }
    pattern == mime
}

/// Longest `trigger.filename_pattern` a pipeline may be saved with, in characters.
pub const MAX_FILENAME_PATTERN_LEN: usize = 256;

/// Most steps a pipeline may be saved with. Every step is a row of the job's usage
/// report and at least one Temporal activity.
pub const MAX_PIPELINE_STEPS: usize = 500;

/// Longest step `id` and `plugin` a pipeline may be saved with, in characters.
pub const MAX_STEP_NAME_LEN: usize = 256;

/// Longest filename (its last path segment, in bytes) [`glob_match`] compares against a
/// pattern. A longer name matches no pattern. Filesystems stop at 255 bytes; the
/// filename of an ingest request is only bounded by the request body.
pub const MAX_GLOB_NAME_BYTES: usize = 1024;

/// Minimal glob: `*` (any run) and `?` (one char), case-insensitive on the basename.
///
/// Runs in `O(pattern x name)` time at worst and constant stack, whatever the number
/// of `*`: both strings come from tenants. The name is bounded by
/// [`MAX_GLOB_NAME_BYTES`], and [`PipelineDefinition::validate_for_save`] bounds the
/// pattern.
pub fn glob_match(pattern: &str, name: &str) -> bool {
    let name = name.rsplit(['/', '\\']).next().unwrap_or(name);
    if name.len() > MAX_GLOB_NAME_BYTES {
        return false;
    }
    let p: Vec<char> = pattern.to_ascii_lowercase().chars().collect();
    let n: Vec<char> = name.to_ascii_lowercase().chars().collect();
    let (mut pi, mut ni) = (0, 0);
    // The last `*` seen, and the name position it is currently assumed to end at. A
    // mismatch after it makes that `*` swallow one more character; an earlier `*`
    // never needs revisiting, because the latest one can absorb anything it could.
    let mut star: Option<(usize, usize)> = None;
    while ni < n.len() {
        match p.get(pi) {
            Some('*') => {
                star = Some((pi, ni));
                pi += 1;
            }
            Some(&c) if c == '?' || c == n[ni] => {
                pi += 1;
                ni += 1;
            }
            _ => match star {
                Some((star_pi, star_ni)) => {
                    star = Some((star_pi, star_ni + 1));
                    pi = star_pi + 1;
                    ni = star_ni + 1;
                }
                None => return false,
            },
        }
    }
    p[pi..].iter().all(|&c| c == '*')
}

// ---------------------------------------------------------------------------
// Workflow payloads
// ---------------------------------------------------------------------------

/// Input of the `PipelineWorkflow` Temporal workflow. One workflow = one ingest job.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PipelineWorkflowInput {
    /// Job id (also used to build the workflow id `ingest-<job_id>`).
    pub job_id: Uuid,
    /// The full pipeline definition (snapshot at submission time).
    pub pipeline: PipelineDefinition,
    /// Initial input (bytes, ref or documents).
    pub input: PluginInput,
    /// Tenant context, carried end-to-end.
    pub context: MeiliContext,
    /// The run this job belongs to (a scheduled source run, an uploaded archive), so
    /// the Lab can report the run as one. `None` for a job of its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<JobGroup>,
}

/// What kind of run groups several jobs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobGroupKind {
    /// One run of a scheduled source: one job per fetched item.
    SourceRun,
    /// One uploaded archive: one job per file inside it.
    Archive,
}

/// The run a job belongs to (the Lab contract's `jobGroup`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobGroup {
    /// What kind of run.
    pub kind: JobGroupKind,
    /// The run id (source run) or the archive's job id.
    pub id: String,
    /// Display name: the source's name for a source run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

impl JobGroup {
    /// The jobs of one scheduled source run.
    pub fn source_run(run_id: Uuid, source_name: impl Into<String>) -> Self {
        let name: String = source_name.into();
        Self {
            kind: JobGroupKind::SourceRun,
            id: run_id.to_string(),
            name: Some(name).filter(|n| !n.trim().is_empty()),
        }
    }

    /// The file jobs of one archive upload.
    pub fn archive(archive_job_id: Uuid) -> Self {
        Self {
            kind: JobGroupKind::Archive,
            id: archive_job_id.to_string(),
            name: None,
        }
    }
}

impl PipelineWorkflowInput {
    /// Temporal workflow id for a job.
    pub fn workflow_id(job_id: Uuid) -> String {
        format!("ingest-{job_id}")
    }
}

/// Terminal status of a job / step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    /// Accepted, workflow not yet picked up.
    #[default]
    Queued,
    /// At least one step running.
    Running,
    /// All steps finished.
    Succeeded,
    /// A step failed permanently.
    Failed,
    /// Cancelled by the user.
    Cancelled,
}

impl JobStatus {
    /// Lower-case string form (matches the JSON representation).
    pub fn as_str(&self) -> &'static str {
        match self {
            JobStatus::Queued => "queued",
            JobStatus::Running => "running",
            JobStatus::Succeeded => "succeeded",
            JobStatus::Failed => "failed",
            JobStatus::Cancelled => "cancelled",
        }
    }
    /// Whether no further transitions are possible.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            JobStatus::Succeeded | JobStatus::Failed | JobStatus::Cancelled
        )
    }
}

/// Per-step outcome recorded in the workflow output / progress query.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StepResult {
    /// Step id.
    pub step_id: String,
    /// Plugin name.
    pub plugin: String,
    /// Status.
    pub status: JobStatus,
    /// Number of documents produced (0 for binary outputs).
    #[serde(default)]
    pub document_count: usize,
    /// Number of parallel branches (1 unless fan-out).
    #[serde(default = "one_usize")]
    pub branches: usize,
    /// Error message when failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Plugin name for the queue this ran on, for usage attribution.
    #[serde(default)]
    pub duration_ms: u64,
    /// Bytes fed into the step, summed across branches.
    #[serde(default)]
    pub input_bytes: u64,
    /// Billable units summed across branches.
    #[serde(default)]
    pub usage: UsageUnits,
}

fn one_usize() -> usize {
    1
}

/// Progress snapshot exposed by the workflow `progress` query.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct WorkflowProgress {
    /// Overall status.
    pub status: JobStatus,
    /// Step currently executing (or last executed).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_step: Option<String>,
    /// Steps completed so far.
    pub completed_steps: usize,
    /// Total steps.
    pub total_steps: usize,
    /// Per-step results in execution order.
    #[serde(default)]
    pub steps: Vec<StepResult>,
    /// Failure message when status is `failed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// True once a cancel signal was received.
    #[serde(default)]
    pub cancel_requested: bool,
    /// Per-file counts, for an archive job only (see [`ArchiveWorkflowInput`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive: Option<ArchiveProgress>,
}

// ---------------------------------------------------------------------------
// Archives
// ---------------------------------------------------------------------------

/// Temporal workflow type that expands an archive upload.
pub const ARCHIVE_WORKFLOW_TYPE: &str = "ArchiveWorkflow";

/// What an archive job's `pipeline_uid` reads: the archive job runs no pipeline of its
/// own, each file it holds gets its own job and pipeline.
pub const ARCHIVE_JOB_PIPELINE: &str = "archive";

/// How many file issues an archive job keeps in its progress, per list. The counts
/// stay exact past it; the jobs list (`parent_job_id=`) has every file job.
pub const ARCHIVE_ISSUES_KEPT: usize = 50;

/// A pipeline forced onto every file of an archive (`?pipeline=`, or
/// `POST /ingest/pipeline/{name}`), instead of routing each file by its own type.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ForcedPipeline {
    /// The pipeline, as resolved when the archive was submitted.
    pub pipeline: PipelineDefinition,
    /// Index override from the trigger it was resolved through.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_pattern: Option<String>,
}

/// Input of the `ArchiveWorkflow`: one archive upload, expanded into one
/// `PipelineWorkflow` per file it holds.
///
/// Its workflow id is [`PipelineWorkflowInput::workflow_id`] of `job_id`, so
/// `GET /jobs/{id}` and cancellation treat an archive job like any other.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ArchiveWorkflowInput {
    /// The archive job's id.
    pub job_id: Uuid,
    /// The archive: a staged upload or a URL / object-store reference. Never inline
    /// bytes, which would sit in workflow history.
    pub input: PluginInput,
    /// The request's tenant context, handed to every file's job.
    pub context: MeiliContext,
    /// Pipeline every file goes through; `None` routes each file by its type.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forced_pipeline: Option<ForcedPipeline>,
    /// Index named by an `/indexes/{index_uid}/…` route: every file writes there.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub locked_index: Option<String>,
    /// Set when the workflow continues as new to keep its history small.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume: Option<ArchiveResume>,
    /// Batch sizes; the gateway leaves them to the worker's defaults.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batching: Option<ArchiveBatching>,
}

/// How an `ArchiveWorkflow` paces its files.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveBatching {
    /// Files started at once.
    pub wave: usize,
    /// Waves per workflow run before it continues as new.
    pub waves_per_run: usize,
}

/// Where an `ArchiveWorkflow` that continued as new picks up.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ArchiveResume {
    /// Blob-store key of the manifest of staged files.
    pub manifest: String,
    /// Files in the manifest.
    pub total: usize,
    /// Index of the first manifest entry not started yet.
    pub next: usize,
    /// Progress so far.
    pub progress: WorkflowProgress,
}

/// Per-file counts of an archive job.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveProgress {
    /// Files found in the archive (nested archives included), skipped ones excluded.
    pub files_total: usize,
    /// Files whose job was started.
    pub files_started: usize,
    /// Files whose job succeeded.
    pub files_succeeded: usize,
    /// Files whose job failed, or that could not get one (no destination, wrong index).
    pub files_failed: usize,
    /// Entries not ingested: unsafe paths, links, empty or oversized files, too-deep
    /// archives, and types no pipeline handles.
    pub files_skipped: usize,
    /// The first [`ARCHIVE_ISSUES_KEPT`] skipped entries.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped: Vec<ArchiveFileIssue>,
    /// The first [`ARCHIVE_ISSUES_KEPT`] failed files.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failed: Vec<ArchiveFileIssue>,
}

impl ArchiveProgress {
    /// Count a skipped entry, keeping its details while there is room.
    pub fn skip(&mut self, issue: ArchiveFileIssue) {
        self.files_skipped += 1;
        if self.skipped.len() < ARCHIVE_ISSUES_KEPT {
            self.skipped.push(issue);
        }
    }

    /// Count a failed file, keeping its details while there is room.
    pub fn fail(&mut self, issue: ArchiveFileIssue) {
        self.files_failed += 1;
        if self.failed.len() < ARCHIVE_ISSUES_KEPT {
            self.failed.push(issue);
        }
    }
}

/// One file of an archive that was skipped or failed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveFileIssue {
    /// Path inside the archive.
    pub path: String,
    /// What happened.
    pub reason: String,
    /// The file's job, when it got one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_id: Option<Uuid>,
}

/// Output of the `ArchiveWorkflow`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ArchiveWorkflowOutput {
    /// The archive job's id.
    pub job_id: Uuid,
    /// Terminal status.
    pub status: JobStatus,
    /// Per-file counts.
    pub archive: ArchiveProgress,
    /// Why it failed, when it did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Output of the `PipelineWorkflow`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PipelineWorkflowOutput {
    /// Job id.
    pub job_id: Uuid,
    /// Terminal status.
    pub status: JobStatus,
    /// Per-step results.
    pub steps: Vec<StepResult>,
    /// Index report from the indexer step if the pipeline had one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_report: Option<IndexReport>,
    /// Error message when failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Input of the `execute_step` activity: everything the worker needs to run one plugin
/// invocation. The workflow injects [`MeiliContext`] into `config` for the
/// `meili_indexer` plugin (flattened, see SPEC §7.4).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StepActivityInput {
    /// Job id.
    pub job_id: Uuid,
    /// Step id.
    pub step_id: String,
    /// Plugin name.
    pub plugin: String,
    /// Config block (with `MeiliContext` merged in for the indexer).
    pub config: serde_json::Value,
    /// Input for this invocation (a single branch when fanned out).
    pub input: PluginInput,
    /// Branch index when fanned out (0-based), `None` otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<usize>,
    /// Total branches when fanned out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch_total: Option<usize>,
    /// When a later step merges this step's output with others (it has several
    /// `depends_on`), how many outputs the widest such step merges; `None` otherwise.
    /// The merged input is one activity payload, so the worker spills this output
    /// against that share of its spill threshold.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_total: Option<usize>,
    /// Tenant id for logging / scoping.
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "project_id")]
    pub tenant_id: Option<String>,
    /// The tries the activity counts itself; `None` when the limit is Temporal's, as in
    /// the activities scheduled before this field existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tries: Option<StepTries>,
}

/// How often a step is tried, and how long each try may take. A step that only waited for
/// the worker's memory was not tried, which Temporal cannot tell from a failed attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepTries {
    /// The step's retry policy.
    pub retry: RetryConfig,
    /// Longest one try may take, in seconds.
    pub timeout_secs: u64,
}

/// Output of the `execute_step` activity.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StepActivityOutput {
    /// Step id.
    pub step_id: String,
    /// The plugin output (possibly spilled to a [`ContentRef::Staged`] by the worker).
    pub output: PluginOutput,
    /// Wall time in milliseconds.
    #[serde(default)]
    pub duration_ms: u64,
    /// Billable units the plugin reported (see [`UsageUnits`]).
    #[serde(default)]
    pub usage: UsageUnits,
    /// Size of the resolved input in bytes, as the plugin saw it.
    #[serde(default)]
    pub input_bytes: u64,
    /// Documents the step produced.
    #[serde(default)]
    pub documents_out: u64,
}

/// The `meili_indexer` plugin's config, once the workflow merged the tenant context in.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IndexerConfig {
    /// Tenant context (flattened into the config object).
    #[serde(flatten)]
    pub meili: MeiliContext,
    /// Named Meilisearch connection pinning `host` and `api_key` (see
    /// [`inject_meili_context`]). The worker activity resolves it into
    /// `meili.host`/`meili.api_key` before the plugin runs, so by the time the indexer
    /// reads this config both are set; the name is kept for error messages.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection: Option<String>,
    /// Primary key to declare when creating the index. The indexer also sends it on
    /// document additions while the index has no primary key; an index that already
    /// has one keeps its own.
    #[serde(default = "default_primary_key")]
    pub primary_key: String,
    /// Create the index if missing. When `false`, a missing index fails the step
    /// (non-retryable) and no documents are sent: an addition would have Meilisearch
    /// create the index implicitly.
    #[serde(default = "default_true")]
    pub auto_create_index: bool,
    /// Maximum documents per `addDocuments` request.
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    /// Maximum serialized bytes per `addDocuments` request. A batch is cut at whichever
    /// of this and [`IndexerConfig::batch_size`] is reached first. The default stays
    /// under Meilisearch's 100 MB `http_payload_size_limit`; document count alone is the
    /// wrong knob, since 1000 id rows are kilobytes and 1000 chunked PDFs can exceed it.
    #[serde(default = "default_max_batch_bytes")]
    pub max_batch_bytes: u64,
    /// Wait for Meilisearch tasks to complete before returning.
    #[serde(default = "default_true")]
    pub wait_for_completion: bool,
    /// How long to wait for one Meilisearch task before giving up (retryable). `None`
    /// means the worker's `INDEXER_TASK_TIMEOUT_SECS`, else 120. Keep it below the step's
    /// `timeout_secs`, or Temporal cuts the activity first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_timeout_secs: Option<u64>,
    /// After the additions succeed, delete the derived documents of every parent this
    /// step indexed (same `_meta.parent_id`) that this step did not send: the chunks a
    /// shorter version of a document no longer produces. Off by default: the indexer
    /// never deletes unless asked. Needs `wait_for_completion`, a key allowed to delete
    /// documents, and `_meta.parent_id` plus the primary key in the index's
    /// filterable attributes. A step with `prune` and a `fan_out` other than `$` is
    /// rejected ([`PipelineError::PruneWithFanOut`]).
    #[serde(default)]
    pub prune: bool,
}

fn default_primary_key() -> String {
    "id".into()
}
fn default_true() -> bool {
    true
}
fn default_batch_size() -> usize {
    1000
}
/// Default [`IndexerConfig::max_batch_bytes`]: 50 MiB.
pub const DEFAULT_MAX_BATCH_BYTES: u64 = 50 * 1024 * 1024;
fn default_max_batch_bytes() -> u64 {
    DEFAULT_MAX_BATCH_BYTES
}

/// Step-config key naming a Meilisearch connection on a `meili_indexer` step.
pub const CONNECTION_KEY: &str = "connection";

/// The connection a step config pins, if any. Blank values do not count.
pub fn pinned_connection(config: &serde_json::Value) -> Option<&str> {
    config
        .get(CONNECTION_KEY)
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

/// Merge a [`MeiliContext`] into a step config object (used by the workflow for the
/// indexer step).
///
/// * When the step pins a **connection**, the request's `host` and `api_key` are never
///   injected: the connection is the destination, and the worker activity resolves it
///   just before the plugin runs so the key stays out of workflow history.
/// * Otherwise `host`/`api_key` always come from the context, overwriting whatever the
///   step set — exactly the behaviour pipelines relied on before connections existed.
///
/// Every other key (`tenant_id`, `index`, `region`) only fills what the step left
/// unset (absent, `null` or a blank string), in both cases.
pub fn inject_meili_context(config: &mut serde_json::Value, ctx: &MeiliContext) {
    if !config.is_object() {
        *config = serde_json::Value::Object(Default::default());
    }
    let pinned = pinned_connection(config).is_some();
    let Some(obj) = config.as_object_mut() else {
        return;
    };
    let serde_json::Value::Object(ctx_fields) = serde_json::to_value(ctx).unwrap_or_default()
    else {
        return;
    };
    for (k, v) in ctx_fields {
        let destination = k == "host" || k == "api_key";
        if destination && pinned {
            continue;
        }
        if destination || obj.get(&k).is_none_or(is_unset) {
            obj.insert(k, v);
        }
    }
}

/// Whether a step-config value counts as not set: `null` or a blank string. The same
/// rule as [`PipelineDefinition::step_indexes`] and [`pinned_connection`], so the
/// gateway and the workflow agree on which index a step names.
fn is_unset(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::Null => true,
        serde_json::Value::String(s) => s.trim().is_empty(),
        _ => false,
    }
}

/// Name of the plugin that is the only one allowed to talk to Meilisearch.
pub const INDEXER_PLUGIN: &str = "meili_indexer";

// ---------------------------------------------------------------------------
// base64 serde helper
// ---------------------------------------------------------------------------

mod base64_bytes {
    use base64::Engine;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(bytes: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&base64::engine::general_purpose::STANDARD.encode(bytes))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        let s = String::deserialize(d)?;
        base64::engine::general_purpose::STANDARD
            .decode(s.as_bytes())
            .map_err(serde::de::Error::custom)
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn json_blob(filename: Option<&str>, origin: Option<&str>) -> Blob {
        Blob::new(vec![], "application/json", filename.map(str::to_owned))
            .with_origin(origin.map(str::to_owned))
    }

    #[test]
    fn origin_tags_are_pinned() {
        // Ids already indexed are built from these values: changing the hash (or the
        // tag length) would re-key every fetched document on the next run.
        assert_eq!(origin_tag("source:/movies"), origin_tag("source:/movies"));
        assert_eq!(origin_tag("https://httpbin.org/json"), "f6bebf6a48e1");
        assert_eq!(origin_tag("source:t1/products").len(), 12);
    }

    #[test]
    fn uploads_keep_their_filename_ids() {
        // No origin: exactly the stems earlier releases produced.
        assert_eq!(json_blob(Some("data.json"), None).id_stem("json"), "data");
        assert_eq!(json_blob(None, None).id_stem("json"), "json");
        assert_eq!(json_blob(Some("a/b.pdf"), None).tag_id("a_b"), "a_b");
        // An empty origin is no origin.
        assert_eq!(
            json_blob(Some("data.json"), Some("")).id_stem("json"),
            "data"
        );
        // No filename, no origin, no fallback: a fresh UUID each time.
        assert_ne!(
            json_blob(None, None).id_stem(""),
            json_blob(None, None).id_stem("")
        );
    }

    #[test]
    fn fetched_blobs_get_ids_of_their_own_origin() {
        let a = json_blob(
            Some("data.json"),
            Some("https://a.example/export/data.json"),
        );
        let b = json_blob(Some("data.json"), Some("https://b.example/v2/data.json"));
        let tag_a = origin_tag("https://a.example/export/data.json");
        assert_eq!(a.id_stem("json"), format!("data_{tag_a}"));
        assert_ne!(
            a.id_stem("json"),
            b.id_stem("json"),
            "same filename, other origin"
        );
        // Re-fetching the same origin gives the same stem: re-runs replace.
        let again = json_blob(
            Some("data.json"),
            Some("https://a.example/export/data.json"),
        );
        assert_eq!(a.id_stem("json"), again.id_stem("json"));
        // Without a filename the fallback (or `doc`) is tagged, never a random UUID.
        let bare = json_blob(None, Some("https://httpbin.org/json"));
        assert_eq!(bare.id_stem("json"), "json_f6bebf6a48e1");
        assert_eq!(bare.id_stem(""), "doc_f6bebf6a48e1");
        assert_eq!(bare.id_stem(""), bare.id_stem(""));
    }

    #[test]
    fn a_long_stem_never_pushes_the_origin_tag_out_of_the_id() {
        let name = format!("{}.json", "x".repeat(600));
        let blob = json_blob(Some(&name), Some("source:/s"));
        let stem = blob.id_stem("json");
        assert!(
            stem.ends_with(&format!("_{}", origin_tag("source:/s"))),
            "{stem}"
        );
        // Room is left for the plugins' `_<index>` / `_p<page>` suffixes.
        assert!(stem.len() <= 420, "{}", stem.len());
        let id = Document::with_id(format!("{stem}_123456"), "").id;
        assert!(id.ends_with("_123456"), "{id}");
    }

    #[test]
    fn a_long_upload_path_keeps_the_per_record_suffix() {
        // No origin: an archive member whose path is longer than an id can be.
        let name = format!("{}a.pdf", "d/".repeat(300));
        let blob = Blob::new(vec![], "application/pdf", Some(name));
        let stem = blob.id_stem("");
        assert!(stem.len() <= MAX_STEM_LEN, "{}", stem.len());
        let id = |suffix: &str| Document::with_id(format!("{stem}{suffix}"), "").id;
        assert!(id("_p1").ends_with("_p1"), "{}", id("_p1"));
        assert_ne!(id("_p1"), id("_p2"));
        assert_ne!(id("_p1"), id("_p10"));
        // The longest suffix a plugin appends: an XLSX sheet name and row number.
        let row = format!("_{}_r1048576", "s".repeat(31));
        assert!(id(&row).ends_with(&row), "{}", id(&row));
        // The same path gives the same stem on every run.
        let again = Blob::new(vec![], "application/pdf", blob.filename.clone());
        assert_eq!(stem, again.id_stem(""));
    }

    #[test]
    fn long_paths_that_share_a_prefix_get_different_stems() {
        let prefix = "d/".repeat(250);
        let path = |leaf: &str| Some(format!("{prefix}{leaf}.json"));
        for origin in [None, Some("https://a.example/export.zip")] {
            let a = json_blob(path("january").as_deref(), origin).id_stem("json");
            let b = json_blob(path("february").as_deref(), origin).id_stem("json");
            assert_ne!(a, b, "origin {origin:?}");
            let id = Document::with_id(format!("{a}_123456"), "").id;
            assert!(id.ends_with("_123456"), "{id}");
        }
        // Stems built by a plugin itself and passed to `tag_id` are bounded the same way.
        for origin in [None, Some("source:/s")] {
            let blob = json_blob(None, origin);
            let a = blob.tag_id(format!("{}_a", "x".repeat(500)));
            let b = blob.tag_id(format!("{}_b", "x".repeat(500)));
            assert_ne!(a, b, "origin {origin:?}");
            let id = Document::with_id(format!("{a}_t10"), "").id;
            assert!(id.ends_with("_t10"), "{id}");
        }
    }

    #[test]
    fn stems_within_the_bound_are_unchanged() {
        // Ids already indexed are built from these: only a stem too long to leave room
        // for a suffix is shortened.
        let longest = "x".repeat(MAX_STEM_LEN);
        assert_eq!(
            filename_id_stem(Some(&format!("{longest}.pdf"))).as_deref(),
            Some(longest.as_str())
        );
        // The bound is on the sanitized stem: 300 two-byte characters are 300 bytes of
        // id, plus the hash a non-ASCII name carries.
        let accented = "é".repeat(300);
        assert_eq!(
            filename_id_stem(Some(&format!("{accented}.pdf"))),
            Some(format!("{}_{}", "_".repeat(300), origin_tag(&accented)))
        );
        assert_eq!(json_blob(None, None).tag_id(longest.clone()), longest);
        assert_eq!(json_blob(None, None).tag_id("a b"), "a b");
        let tagged = json_blob(None, Some("source:/s")).tag_id(longest.clone());
        assert_eq!(tagged, format!("{longest}_{}", origin_tag("source:/s")));
    }

    #[test]
    fn serialized_size_is_measured_exactly() {
        let mut doc = Document::with_id("a\"b", "line\nbreak \u{1} é");
        doc.title = Some("t".into());
        doc.fields.insert("k".into(), serde_json::json!([1, "two"]));
        doc.meta.source = Some("s3://bucket/key".into());
        doc.meta
            .extra
            .insert("raw".into(), serde_json::json!({"nested": "x".repeat(100)}));
        let outputs = [
            PluginOutput::Empty,
            PluginOutput::Documents(vec![]),
            PluginOutput::Documents(vec![doc.clone(), doc.clone()]),
            PluginOutput::Bytes(Blob::new(vec![7; 1000], "audio/wav", Some("a.wav".into()))),
            PluginOutput::Many(vec![
                PluginOutput::Documents(vec![doc]),
                PluginOutput::Bytes(Blob::new(vec![7; 10], "audio/wav", None)),
                PluginOutput::Indexed(IndexReport::default()),
            ]),
        ];
        for out in outputs {
            let exact = serde_json::to_vec(&out).unwrap().len();
            assert!(!out.serialized_size_exceeds(exact), "{out:?}");
            assert!(!out.serialized_size_exceeds(usize::MAX), "{out:?}");
            assert!(out.serialized_size_exceeds(exact - 1), "{out:?}");
            assert!(out.serialized_size_exceeds(0), "{out:?}");
        }
    }

    #[test]
    fn serialized_size_counts_what_approx_size_leaves_out() {
        // Metadata is not metered, but it is part of the payload.
        let mut doc = Document::with_id("a", "tiny");
        doc.meta
            .extra
            .insert("raw".into(), serde_json::json!("x".repeat(3_000_000)));
        let out = PluginOutput::Documents(vec![doc]);
        assert!(out.approx_size() < 1024);
        assert!(out.serialized_size_exceeds(1024 * 1024));
    }

    #[test]
    fn payloads_without_an_origin_still_deserialize() {
        // Workflow histories recorded before the field existed.
        let blob: Blob =
            serde_json::from_value(serde_json::json!({"data": "", "mime": "text/plain"})).unwrap();
        assert_eq!(blob.origin, None);
        let r: ContentRef = serde_json::from_value(serde_json::json!({
            "kind": "staged", "uri": "jobs/x/input/a.pdf", "filename": "a.pdf"
        }))
        .unwrap();
        assert!(matches!(r, ContentRef::Staged { origin: None, .. }));
        // And a blob without an origin serializes without the key.
        let v = serde_json::to_value(Blob::new(vec![], "text/plain", None)).unwrap();
        assert!(v.get("origin").is_none(), "{v}");
    }

    #[test]
    fn suffixed_ids_always_fit_and_stay_distinct() {
        assert_eq!(suffixed_id("report_p1", "_0"), "report_p1_0");
        let long = "a".repeat(511);
        let ids: Vec<String> = (0..12)
            .map(|i| suffixed_id(&long, &format!("_{i}")))
            .collect();
        for (i, id) in ids.iter().enumerate() {
            assert!(id.len() <= 511, "{}", id.len());
            assert!(id.ends_with(&format!("_{i}")), "{id}");
        }
        let unique: std::collections::BTreeSet<_> = ids.iter().collect();
        assert_eq!(unique.len(), ids.len());
        // Two long bases sharing a prefix do not collide once shortened.
        let other = format!("{}b", "a".repeat(510));
        assert_ne!(suffixed_id(&long, "_0"), suffixed_id(&other, "_0"));
    }

    #[test]
    fn id_stems_keep_folders_and_drop_the_extension() {
        let stem = |f: &str| filename_id_stem(Some(f));
        assert_eq!(stem("Annual Report.pdf").as_deref(), Some("Annual_Report"));
        assert_eq!(stem("reports/eu/a.pdf").as_deref(), Some("reports_eu_a"));
        assert_eq!(stem("reports/us/a.pdf").as_deref(), Some("reports_us_a"));
        assert_eq!(stem("/abs/a.tar.gz").as_deref(), Some("abs_a_tar"));
        assert_eq!(stem("C:\\Users\\me\\data.csv").as_deref(), Some("data"));
        assert_eq!(stem("README").as_deref(), Some("README"));
        assert_eq!(stem(".env").as_deref(), Some("_env"));
        assert_eq!(stem("dir/").as_deref(), None);
        assert_eq!(stem(""), None);
        assert_eq!(filename_id_stem(None), None);
    }

    #[test]
    fn non_ascii_names_get_distinct_ids() {
        let stem = |f: &str| filename_id_stem(Some(f)).unwrap();
        assert_ne!(stem("報告.pdf"), stem("計画.pdf"));
        assert_ne!(stem("docs/報告.pdf"), stem("docs/計画.pdf"));
        // Readable where it can be, and stable: the hash is of the original name.
        assert_eq!(stem("Café.pdf"), format!("Caf__{}", origin_tag("Café")));
        assert_eq!(stem("Café.pdf"), stem("Café.docx"));
        assert_eq!(name_id_part("売上"), format!("___{}", origin_tag("売上")));
        assert_ne!(name_id_part("売上"), name_id_part("在庫"));
        // Still within the stem budget for a long non-ASCII path.
        let long = format!("{}.pdf", "報".repeat(300));
        let s = stem(&long);
        assert!(s.len() <= MAX_STEM_LEN, "{}", s.len());
        assert_ne!(s, stem(&format!("{}計.pdf", "報".repeat(299))));
    }

    #[test]
    fn ascii_names_keep_their_ids() {
        // Pinned: an ASCII name, punctuation included, gives the id it always did, so
        // re-ingesting such a file still replaces its documents.
        for (name, id) in [
            ("Annual Report.pdf", "Annual_Report"),
            ("Q1 (a).xlsx", "Q1__a_"),
            ("reports/eu/a.b.c.pdf", "reports_eu_a_b_c"),
        ] {
            assert_eq!(filename_id_stem(Some(name)).as_deref(), Some(id));
            assert_eq!(name_id_part(name), sanitize_id(name));
        }
        let blob = Blob::new(vec![], "application/pdf", Some("Annual Report.pdf".into()));
        assert_eq!(blob.id_stem(""), "Annual_Report");
    }

    #[test]
    fn cost_fields_merge_and_default_for_old_payloads() {
        let mut a = UsageUnits {
            cost_micro_usd: 100,
            unpriced_calls: 1,
            ..UsageUnits::llm(10, 2)
        };
        a.merge(UsageUnits {
            cost_micro_usd: 50,
            ..UsageUnits::llm(1, 1)
        });
        assert_eq!(a.cost_micro_usd, 150);
        assert_eq!(a.unpriced_calls, 1);
        // A payload written before the fields existed.
        let old: UsageUnits =
            serde_json::from_value(serde_json::json!({"llm_requests": 1})).unwrap();
        assert_eq!((old.cost_micro_usd, old.unpriced_calls), (0, 0));
    }

    #[test]
    fn merge_saturates_instead_of_wrapping_or_panicking() {
        let big = UsageUnits {
            llm_input_tokens: u64::MAX - 1,
            llm_output_tokens: u64::MAX - 1,
            llm_requests: u64::MAX - 1,
            pages: u64::MAX - 1,
            images: u64::MAX - 1,
            external_requests: u64::MAX - 1,
            cost_micro_usd: u64::MAX - 1,
            unpriced_calls: u64::MAX - 1,
            ..UsageUnits::default()
        };
        let mut a = big;
        a.merge(big);
        assert_eq!(a.llm_input_tokens, u64::MAX);
        assert_eq!(a.llm_output_tokens, u64::MAX);
        assert_eq!(a.llm_requests, u64::MAX);
        assert_eq!(a.pages, u64::MAX);
        assert_eq!(a.images, u64::MAX);
        assert_eq!(a.external_requests, u64::MAX);
        assert_eq!(a.cost_micro_usd, u64::MAX);
        assert_eq!(a.unpriced_calls, u64::MAX);
    }

    fn step(id: &str, deps: &[&str]) -> StepDefinition {
        StepDefinition::new(id, "noop").depends_on(deps.iter().copied())
    }

    fn pipeline(steps: Vec<StepDefinition>) -> PipelineDefinition {
        PipelineDefinition {
            uid: "test".into(),
            name: "test".into(),
            description: None,
            version: 1,
            trigger: None,
            steps,
            builtin: false,
            tenant_id: None,
        }
    }

    #[test]
    fn topological_order_linear() {
        let p = pipeline(vec![step("a", &[]), step("b", &["a"]), step("c", &["b"])]);
        assert_eq!(p.validate().unwrap(), vec!["a", "b", "c"]);
    }

    #[test]
    fn topological_order_diamond_is_deterministic() {
        let p = pipeline(vec![
            step("a", &[]),
            step("b", &["a"]),
            step("c", &["a"]),
            step("d", &["b", "c"]),
        ]);
        assert_eq!(p.validate().unwrap(), vec!["a", "b", "c", "d"]);
    }

    #[test]
    fn cycle_is_rejected() {
        let p = pipeline(vec![
            step("a", &["c"]),
            step("b", &["a"]),
            step("c", &["b"]),
        ]);
        assert!(matches!(p.validate(), Err(PipelineError::Cycle(_))));
    }

    #[test]
    fn unknown_dependency_is_rejected() {
        let p = pipeline(vec![step("a", &[]), step("b", &["zzz"])]);
        assert_eq!(
            p.validate(),
            Err(PipelineError::UnknownDependency {
                step: "b".into(),
                dep: "zzz".into()
            })
        );
    }

    #[test]
    fn duplicate_step_is_rejected() {
        let p = pipeline(vec![step("a", &[]), step("a", &[])]);
        assert_eq!(p.validate(), Err(PipelineError::DuplicateStep("a".into())));
    }

    #[test]
    fn empty_pipeline_is_rejected() {
        assert_eq!(pipeline(vec![]).validate(), Err(PipelineError::Empty));
    }

    #[test]
    fn fan_out_needs_one_dependency() {
        let p = pipeline(vec![
            step("a", &[]),
            step("b", &[]),
            StepDefinition::new("c", "x")
                .depends_on(["a", "b"])
                .fan_out("$.documents"),
        ]);
        assert_eq!(p.validate(), Err(PipelineError::FanOutArity("c".into())));
    }

    #[test]
    fn prune_cannot_be_combined_with_a_fan_out_that_splits_the_indexer_input() {
        // Each branch would see only some chunks of a parent and delete the ones its
        // sibling branches just added.
        let indexer = |fan_out: Option<&str>, config: serde_json::Value| {
            let mut s = StepDefinition::new("i", INDEXER_PLUGIN)
                .depends_on(["a"])
                .config(config);
            s.fan_out = fan_out.map(str::to_owned);
            pipeline(vec![step("a", &[]), s])
        };
        let prune = serde_json::json!({"prune": true});
        for path in ["$.documents", "$.many"] {
            assert_eq!(
                indexer(Some(path), prune.clone()).validate(),
                Err(PipelineError::PruneWithFanOut {
                    step: "i".into(),
                    path: path.into(),
                }),
                "{path}"
            );
        }
        // `$` hands the whole upstream output to one activity, and without prune a
        // fanned-out indexer only adds.
        assert!(indexer(Some("$"), prune.clone()).validate().is_ok());
        assert!(indexer(None, prune).validate().is_ok());
        assert!(
            indexer(Some("$.documents"), serde_json::json!({"prune": false}))
                .validate()
                .is_ok()
        );
        assert!(
            indexer(Some("$.documents"), serde_json::json!({}))
                .validate()
                .is_ok()
        );
        // Another plugin's `prune` key means nothing here.
        let mut other = StepDefinition::new("o", "x")
            .depends_on(["a"])
            .config(serde_json::json!({"prune": true}));
        other.fan_out = Some("$.documents".into());
        assert!(pipeline(vec![step("a", &[]), other]).validate().is_ok());
    }

    #[test]
    fn normalize_makes_linear_pipeline_sequential() {
        let mut p = pipeline(vec![step("a", &[]), step("b", &[]), step("c", &[])]);
        p.normalize();
        assert_eq!(p.steps[1].depends_on, vec!["a"]);
        assert_eq!(p.steps[2].depends_on, vec!["b"]);
        assert_eq!(p.validate().unwrap(), vec!["a", "b", "c"]);
    }

    #[test]
    fn parse_yaml_pipeline_from_spec() {
        let yaml = r#"
uid: my-pdf-with-enrichment
name: "PDF with LLM enrichment"
version: 1
trigger:
  content_types: [application/pdf]
  filename_pattern: "contract_*.pdf"
steps:
  - id: extract
    plugin: pdf_extractor
    config:
      per_page: true
    timeout_secs: 120
    retry:
      max_attempts: 3
      backoff: exponential
  - id: chunk
    plugin: chunker
    depends_on: [extract]
    config:
      strategy: sentence
      chunk_size: 512
      overlap: 64
  - id: enrich
    plugin: llm_enricher
    depends_on: [chunk]
    fan_out: "$.documents"
    config:
      model: gpt-4o-mini
  - id: index
    plugin: meili_indexer
    depends_on: [enrich]
"#;
        let p = PipelineDefinition::parse(yaml).unwrap();
        assert_eq!(p.uid, "my-pdf-with-enrichment");
        assert_eq!(p.steps.len(), 4);
        assert_eq!(p.steps[0].timeout_secs, Some(120));
        assert_eq!(p.steps[0].retry.as_ref().unwrap().max_attempts, 3);
        assert_eq!(p.steps[2].fan_out.as_deref(), Some("$.documents"));
        assert_eq!(
            p.validate().unwrap(),
            vec!["extract", "chunk", "enrich", "index"]
        );
        assert!(p.trigger_matches("application/pdf", Some("contract_2024.pdf")));
        assert!(!p.trigger_matches("application/pdf", Some("invoice.pdf")));
        assert!(!p.trigger_matches("application/pdf", None));
    }

    #[test]
    fn trigger_without_filename_pattern_matches_mime_only() {
        let mut p = pipeline(vec![step("a", &[])]);
        p.trigger = Some(PipelineTrigger {
            content_types: vec!["image/*".into()],
            ..Default::default()
        });
        assert!(p.trigger_matches("image/png", None));
        assert!(p.trigger_matches("image/jpeg; charset=binary", Some("x.jpg")));
        assert!(!p.trigger_matches("video/mp4", None));
    }

    #[test]
    fn glob_matching() {
        assert!(glob_match("contract_*.pdf", "contract_2024.pdf"));
        assert!(glob_match("contract_*.pdf", "/tmp/uploads/CONTRACT_a.PDF"));
        assert!(!glob_match("contract_*.pdf", "invoice.pdf"));
        assert!(glob_match("*.csv", "data.csv"));
        assert!(glob_match("report_?.md", "report_1.md"));
        assert!(!glob_match("report_?.md", "report_10.md"));
    }

    #[test]
    fn glob_matching_stays_fast_on_patterns_with_many_stars() {
        // Backtracking over every star made this take ~C(100,12) steps: run it on a
        // thread so a regression fails the test rather than hanging the suite.
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let name = "a".repeat(100);
            let miss = glob_match("*a*a*a*a*a*a*a*a*a*a*a*a*b", &name);
            let hit = glob_match("*a*a*a*a*a*a*a*a*a*a*a*a*", &name);
            let _ = tx.send((miss, hit));
        });
        let (miss, hit) = rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("glob_match must not take exponential time");
        assert!(!miss);
        assert!(hit);
    }

    #[test]
    fn glob_matching_handles_stars_question_marks_and_edges() {
        assert!(glob_match("", ""));
        assert!(!glob_match("", "a"));
        assert!(glob_match("*", ""));
        assert!(glob_match("***", "anything.bin"));
        assert!(!glob_match("?", ""));
        assert!(glob_match("a*b*c", "aXbXbXc"));
        assert!(!glob_match("a*b*c", "aXbXbX"));
        assert!(glob_match("*.tar.gz", "a.tar.tar.gz"));
        assert!(!glob_match("*.tar.gz", "a.tar.gz.bak"));
        assert!(glob_match("a?c*", "abc"));
        assert!(!glob_match("a?c*", "ac"));
        assert!(glob_match("*é?.txt", "cafés.txt"));
        // Only the basename is matched, whichever separator the path uses.
        assert!(glob_match("*.csv", "C:\\exports\\Data.CSV"));
        assert!(!glob_match("exports*", "exports/data.csv"));
    }

    #[test]
    fn glob_matching_never_matches_an_oversized_filename() {
        // The filename is caller-sized (a JSON or multipart field): past the bound it
        // matches no pattern, so the match time stays bounded.
        let long = format!("{}.pdf", "a".repeat(MAX_GLOB_NAME_BYTES));
        assert!(!glob_match("*.pdf", &long));
        assert!(!glob_match("*", &long));
        let at_limit = format!("{}.pdf", "a".repeat(MAX_GLOB_NAME_BYTES - 4));
        assert!(glob_match("*.pdf", &at_limit));
        // The bound is on the basename, not on the folders before it.
        let nested = format!("{}/a.pdf", "d".repeat(MAX_GLOB_NAME_BYTES));
        assert!(glob_match("*.pdf", &nested));
    }

    #[test]
    fn saving_rejects_an_oversized_filename_pattern() {
        let with_pattern = |pattern: String| {
            let mut p = pipeline_with(vec![StepDefinition::new("p", "json_parser")]);
            p.trigger = Some(PipelineTrigger {
                filename_pattern: Some(pattern),
                ..Default::default()
            });
            p
        };
        let at_limit = format!("*{}", "a".repeat(MAX_FILENAME_PATTERN_LEN - 1));
        assert_eq!(
            with_pattern(at_limit).validate_for_save().unwrap(),
            vec!["p"]
        );
        // Counted in characters, like the `maxLength` of the OpenAPI schema.
        let multibyte = "é".repeat(MAX_FILENAME_PATTERN_LEN);
        assert!(with_pattern(multibyte).validate_for_save().is_ok());
        let too_long = format!("*{}", "a".repeat(MAX_FILENAME_PATTERN_LEN));
        assert_eq!(
            with_pattern(too_long).validate_for_save(),
            Err(PipelineError::FilenamePatternTooLong {
                len: MAX_FILENAME_PATTERN_LEN + 1,
                max: MAX_FILENAME_PATTERN_LEN,
            })
        );
        // A structural error is still reported on save.
        let mut empty = with_pattern("*.pdf".into());
        empty.steps.clear();
        assert_eq!(empty.validate_for_save(), Err(PipelineError::Empty));
    }

    #[test]
    fn a_stored_oversized_filename_pattern_still_yields_the_step_order() {
        // The worker runs `validate` at the start of every job (and on every replay) to
        // get the step order. A pipeline saved before the cap keeps running: only its
        // next save is refused.
        let mut p = pipeline_with(vec![
            StepDefinition::new("p", "json_parser"),
            StepDefinition::new("i", "meili_indexer").depends_on(["p"]),
        ]);
        p.trigger = Some(PipelineTrigger {
            filename_pattern: Some("*a".repeat(MAX_FILENAME_PATTERN_LEN)),
            ..Default::default()
        });
        assert_eq!(p.validate().unwrap(), vec!["p", "i"]);
        assert!(matches!(
            p.validate_for_save(),
            Err(PipelineError::FilenamePatternTooLong { .. })
        ));
    }

    #[test]
    fn saving_bounds_the_steps_but_a_stored_pipeline_still_runs() {
        let steps = |n: usize| {
            let steps = (0..n)
                .map(|i| StepDefinition::new(format!("s{i}"), "p"))
                .collect();
            pipeline(steps)
        };
        let named = |id: String, plugin: String| pipeline(vec![StepDefinition::new(id, plugin)]);
        assert!(steps(MAX_PIPELINE_STEPS).validate_for_save().is_ok());
        // Counted in characters, like the `maxLength` of the OpenAPI schema.
        let longest = "é".repeat(MAX_STEP_NAME_LEN);
        assert!(named(longest.clone(), longest).validate_for_save().is_ok());

        let long = || "s".repeat(MAX_STEP_NAME_LEN + 1);
        let too_long = |field: &str| PipelineError::StepNameTooLong {
            index: 0,
            field: field.into(),
            len: MAX_STEP_NAME_LEN + 1,
            max: MAX_STEP_NAME_LEN,
        };
        for (stored, error) in [
            (
                steps(MAX_PIPELINE_STEPS + 1),
                PipelineError::TooManySteps {
                    count: MAX_PIPELINE_STEPS + 1,
                    max: MAX_PIPELINE_STEPS,
                },
            ),
            (named(long(), "p".into()), too_long("id")),
            (named("s".into(), long()), too_long("plugin")),
        ] {
            assert_eq!(stored.validate_for_save(), Err(error));
            // What the worker runs on every job.
            assert_eq!(stored.validate().unwrap().len(), stored.steps.len());
        }
    }

    #[test]
    fn mime_wildcards() {
        assert!(mime_matches("video/*", "video/mp4"));
        assert!(mime_matches(
            "application/pdf",
            "application/pdf; charset=binary"
        ));
        assert!(!mime_matches("video/*", "audio/mpeg"));
        assert!(mime_matches("*/*", "anything/at-all"));
    }

    #[test]
    fn blob_roundtrips_through_json_as_base64() {
        let input = PluginInput::Bytes(Blob::new(
            vec![0, 1, 2, 255],
            "application/pdf",
            Some("a.pdf".into()),
        ));
        let json = serde_json::to_string(&input).unwrap();
        assert!(json.contains("\"data\":\"AAEC/w==\""));
        let back: PluginInput = serde_json::from_str(&json).unwrap();
        assert_eq!(back, input);
    }

    #[test]
    fn many_flattens_into_documents() {
        let out = PluginOutput::Many(vec![
            PluginOutput::Documents(vec![Document::with_id("a", "x")]),
            PluginOutput::Many(vec![PluginOutput::Documents(vec![Document::with_id(
                "b", "y",
            )])]),
            PluginOutput::Empty,
        ]);
        let docs = PluginInput::from(out).into_documents().unwrap();
        assert_eq!(
            docs.iter().map(|d| d.id.as_str()).collect::<Vec<_>>(),
            vec!["a", "b"]
        );
    }

    fn request_ctx() -> MeiliContext {
        MeiliContext {
            tenant_id: Some("tenant".into()),
            host: Some("https://request.example".into()),
            api_key: Some("requestKey".into()),
            index: Some("from-request".into()),
            region: Some("eu".into()),
        }
    }

    fn pipeline_with(steps: Vec<StepDefinition>) -> PipelineDefinition {
        PipelineDefinition {
            uid: "p".into(),
            name: "p".into(),
            description: None,
            version: 1,
            trigger: None,
            steps,
            builtin: false,
            tenant_id: None,
        }
    }

    #[test]
    fn pins_destination_needs_every_indexer_to_name_a_connection() {
        let pinned = || {
            StepDefinition::new("i", INDEXER_PLUGIN).config(serde_json::json!({"connection": "c"}))
        };
        let unpinned = || StepDefinition::new("j", INDEXER_PLUGIN);

        assert!(
            pipeline_with(vec![StepDefinition::new("p", "json_parser"), pinned()])
                .pins_destination()
        );
        assert!(
            !pipeline_with(vec![pinned(), unpinned()]).pins_destination(),
            "one unpinned indexer still needs the request's context"
        );
        assert!(!pipeline_with(vec![unpinned()]).pins_destination());
        assert!(
            !pipeline_with(vec![StepDefinition::new("p", "json_parser")]).pins_destination(),
            "a pipeline without an indexer keeps today's requirement"
        );
    }

    #[test]
    fn fixed_index_needs_every_indexer_to_name_the_same_index() {
        let named = |id: &str, index: &str| {
            StepDefinition::new(id, INDEXER_PLUGIN).config(serde_json::json!({"index": index}))
        };
        let unnamed = || StepDefinition::new("u", INDEXER_PLUGIN);

        let one = pipeline_with(vec![
            StepDefinition::new("p", "json_parser"),
            named("i", "movies"),
        ]);
        assert_eq!(one.fixed_index(), Some("movies"));
        assert_eq!(one.step_indexes().collect::<Vec<_>>(), ["movies"]);
        assert_eq!(
            pipeline_with(vec![named("a", "movies"), named("b", "movies")]).fixed_index(),
            Some("movies")
        );
        assert_eq!(
            pipeline_with(vec![named("a", "movies"), named("b", "hn")]).fixed_index(),
            None
        );
        assert_eq!(
            pipeline_with(vec![named("a", "movies"), unnamed()]).fixed_index(),
            None
        );
        assert_eq!(pipeline_with(vec![named("a", "  ")]).fixed_index(), None);
        assert_eq!(
            pipeline_with(vec![StepDefinition::new("p", "json_parser")]).fixed_index(),
            None
        );
    }

    #[test]
    fn a_pinned_connection_wins_over_the_request_context() {
        let mut config = serde_json::json!({ "connection": "prod-movies" });
        inject_meili_context(&mut config, &request_ctx());
        assert!(
            config.get("host").is_none() && config.get("api_key").is_none(),
            "no request host/key may reach a step that pins a connection: {config}"
        );
        assert_eq!(config["connection"], "prod-movies");
        // Non-secret context still fills in what the step did not set.
        assert_eq!(config["tenant_id"], "tenant");
        assert_eq!(config["index"], "from-request");
    }

    #[test]
    fn a_pinned_connection_keeps_the_steps_own_index() {
        let mut config = serde_json::json!({ "connection": "prod-movies", "index": "movies" });
        inject_meili_context(&mut config, &request_ctx());
        assert_eq!(config["index"], "movies", "step index beats the request's");
    }

    #[test]
    fn a_blank_or_null_step_index_is_filled_from_the_request() {
        // `step_indexes` (the gateway's view) ignores these, so the request's index was
        // accepted up front: it has to reach the indexer.
        for blank in [
            serde_json::json!(""),
            serde_json::json!("  "),
            serde_json::Value::Null,
        ] {
            let mut config = serde_json::json!({ "index": blank, "region": blank });
            inject_meili_context(&mut config, &request_ctx());
            assert_eq!(config["index"], "from-request", "index was {blank:?}");
            assert_eq!(config["region"], "eu", "region was {blank:?}");

            let mut pinned = serde_json::json!({ "connection": "prod", "index": blank });
            inject_meili_context(&mut pinned, &request_ctx());
            assert_eq!(pinned["index"], "from-request", "index was {blank:?}");
        }
        // A blank the request cannot fill stays as the step wrote it.
        let mut config = serde_json::json!({ "index": "" });
        inject_meili_context(&mut config, &MeiliContext::default());
        assert_eq!(config["index"], "");
    }

    #[test]
    fn without_a_connection_the_request_still_overwrites_host_and_key() {
        // Today's behaviour, unchanged: an inline host/key in the step config is replaced.
        let mut config = serde_json::json!({ "host": "https://inline.example", "api_key": "x" });
        inject_meili_context(&mut config, &request_ctx());
        assert_eq!(config["host"], "https://request.example");
        assert_eq!(config["api_key"], "requestKey");
    }

    #[test]
    fn a_blank_connection_does_not_count_as_pinned() {
        let mut config = serde_json::json!({ "connection": "  " });
        inject_meili_context(&mut config, &request_ctx());
        assert_eq!(config["host"], "https://request.example");
    }

    #[test]
    fn a_context_without_host_or_key_injects_neither() {
        // A source-driven run carries only project and index (spec: SourceRunWorkflow).
        let ctx = MeiliContext {
            tenant_id: Some("tenant".into()),
            index: Some("movies".into()),
            ..Default::default()
        };
        let mut config = serde_json::json!({});
        inject_meili_context(&mut config, &ctx);
        assert!(config.get("host").is_none() && config.get("api_key").is_none());
        assert_eq!(config["index"], "movies");
    }

    #[test]
    fn a_context_serialized_with_string_fields_still_deserializes() {
        // Workflow inputs already recorded in Temporal history predate the Option change.
        let old = serde_json::json!({ "host": "http://h", "api_key": "k", "index": "i" });
        let ctx: MeiliContext = serde_json::from_value(old).expect("back-compatible");
        assert_eq!(ctx.host.as_deref(), Some("http://h"));
        assert_eq!(ctx.api_key.as_deref(), Some("k"));
    }

    #[test]
    fn indexer_config_deserializes_from_flattened_context() {
        let ctx = MeiliContext {
            tenant_id: Some("xxx".into()),
            host: Some("http://localhost:7700".into()),
            api_key: Some("masterKey".into()),
            index: Some("documents".into()),
            region: None,
        };
        let mut config = serde_json::json!({"batch_size": 50, "host": "should-be-overridden"});
        inject_meili_context(&mut config, &ctx);
        let parsed: IndexerConfig = serde_json::from_value(config).unwrap();
        assert_eq!(parsed.meili, ctx);
        assert_eq!(parsed.batch_size, 50);
        assert_eq!(parsed.primary_key, "id");
        assert!(parsed.auto_create_index);
    }

    #[test]
    fn document_index_json_shape() {
        let mut d = Document::with_id("doc 1", "hello");
        d.title = Some("T".into());
        d.fields.insert("price".into(), serde_json::json!(3));
        d.meta.page = Some(2);
        let v = d.to_index_json();
        assert_eq!(v["id"], "doc_1");
        assert_eq!(v["title"], "T");
        assert_eq!(v["content"], "hello");
        assert_eq!(v["price"], 3);
        assert_eq!(v["_meta"]["page"], 2);
        assert_eq!(d.into_index_json(), v);
    }

    #[test]
    fn document_index_json_omits_empty_meta() {
        let mut d = Document::with_id("doc", "hello");
        d.fields.insert("_meta".into(), serde_json::json!({"x": 1}));
        let v = d.to_index_json();
        assert!(v.get("_meta").is_none(), "{v}");
        assert_eq!(v.as_object().unwrap().len(), 2);
    }

    #[test]
    fn debug_never_prints_the_api_key() {
        let ctx = MeiliContext {
            host: Some("https://ms.example".into()),
            api_key: Some("SECRET".into()),
            index: Some("movies".into()),
            ..Default::default()
        };
        let shown = format!("{ctx:?}");
        assert!(!shown.contains("SECRET"), "{shown}");
        // Everything else, and whether a key is set at all, stays visible.
        assert!(shown.contains("https://ms.example") && shown.contains("movies"));
        assert!(shown.contains(r#"api_key: Some("<redacted>")"#), "{shown}");
        assert!(format!("{:?}", MeiliContext::default()).contains("api_key: None"));
        assert!(!format!("{ctx:#?}").contains("SECRET"));

        // The types that carry a context are covered by it.
        let input = PipelineWorkflowInput {
            job_id: Uuid::nil(),
            pipeline: pipeline_with(vec![StepDefinition::new("i", INDEXER_PLUGIN)]),
            input: PluginInput::Empty,
            context: ctx.clone(),
            group: None,
        };
        assert!(!format!("{input:?}").contains("SECRET"));
        let config: IndexerConfig =
            serde_json::from_value(serde_json::to_value(&ctx).unwrap()).unwrap();
        assert_eq!(config.meili.api_key.as_deref(), Some("SECRET"));
        assert!(!format!("{config:?}").contains("SECRET"));
    }

    #[test]
    fn redacted_context_hides_key() {
        let ctx = MeiliContext {
            tenant_id: None,
            host: Some("h".into()),
            api_key: Some("SECRET".into()),
            index: None,
            region: None,
        };
        assert!(!ctx.redacted().contains("SECRET"));
        // And a context with no key at all still renders.
        assert!(MeiliContext::default().redacted().contains("host=None"));
    }

    #[test]
    fn usage_units_merge_additively() {
        let mut total = UsageUnits::none();
        assert!(total.is_empty());
        total.merge(UsageUnits::llm(100, 20));
        total.merge(UsageUnits::llm(50, 10));
        total.merge(UsageUnits::transcription(12.5));
        total.merge(UsageUnits::pages(3));
        assert_eq!(total.llm_input_tokens, 150);
        assert_eq!(total.llm_output_tokens, 30);
        assert_eq!(total.llm_requests, 2);
        assert_eq!(total.audio_seconds, 12.5);
        assert_eq!(total.external_requests, 1);
        assert_eq!(total.pages, 3);
        assert!(!total.is_empty());
    }

    #[test]
    fn usage_units_survive_a_json_round_trip() {
        // Units travel through Temporal payloads, so the wire form must be stable.
        let units = UsageUnits::llm(7, 3);
        let json = serde_json::to_string(&units).unwrap();
        assert_eq!(serde_json::from_str::<UsageUnits>(&json).unwrap(), units);
        // Older payloads without the field still deserialize.
        let old =
            r#"{"step_id":"s","plugin":"p","status":"succeeded","document_count":2,"branches":1}"#;
        let step: StepResult = serde_json::from_str(old).unwrap();
        assert!(step.usage.is_empty());
        assert_eq!(step.duration_ms, 0);
    }

    /// Rename every `tenant_id` key back to the pre-rename `tenant_id`, recursively,
    /// to build the payloads Temporal already holds.
    fn with_old_key(v: serde_json::Value) -> serde_json::Value {
        match v {
            serde_json::Value::Object(map) => serde_json::Value::Object(
                map.into_iter()
                    .map(|(k, v)| {
                        let k = if k == "tenant_id" {
                            "project_id".to_string()
                        } else {
                            k
                        };
                        (k, with_old_key(v))
                    })
                    .collect(),
            ),
            serde_json::Value::Array(items) => {
                serde_json::Value::Array(items.into_iter().map(with_old_key).collect())
            }
            other => other,
        }
    }

    #[test]
    fn pre_rename_payloads_still_deserialize() {
        let context = MeiliContext {
            tenant_id: Some("acme".into()),
            host: Some("http://meili:7700".into()),
            api_key: Some("k".into()),
            index: Some("docs".into()),
            region: None,
        };
        let old = with_old_key(serde_json::to_value(&context).unwrap());
        assert_eq!(
            old["project_id"], "acme",
            "the fixture must use the old key"
        );
        let back: MeiliContext = serde_json::from_value(old).unwrap();
        assert_eq!(back, context);

        let pipeline: PipelineDefinition = serde_json::from_value(serde_json::json!({
            "uid": "p",
            "name": "p",
            "steps": [{"id": "index", "plugin": "meili_indexer"}],
            "project_id": "acme"
        }))
        .unwrap();
        assert_eq!(pipeline.tenant_id.as_deref(), Some("acme"));

        let step = StepActivityInput {
            job_id: uuid::Uuid::nil(),
            step_id: "index".into(),
            plugin: "meili_indexer".into(),
            config: serde_json::json!({}),
            input: PluginInput::Documents(vec![]),
            branch: None,
            branch_total: None,
            merge_total: None,
            tenant_id: Some("acme".into()),
            tries: None,
        };
        let back: StepActivityInput =
            serde_json::from_value(with_old_key(serde_json::to_value(&step).unwrap())).unwrap();
        assert_eq!(back, step);

        let wf = PipelineWorkflowInput {
            job_id: uuid::Uuid::nil(),
            pipeline: pipeline.clone(),
            input: PluginInput::Documents(vec![]),
            context: context.clone(),
            group: None,
        };
        let back: PipelineWorkflowInput =
            serde_json::from_value(with_old_key(serde_json::to_value(&wf).unwrap())).unwrap();
        assert_eq!(back, wf);

        // The indexer received the context flattened into its config under the old key.
        let config: IndexerConfig =
            serde_json::from_value(with_old_key(serde_json::to_value(&context).unwrap())).unwrap();
        assert_eq!(config.meili.tenant_id.as_deref(), Some("acme"));
    }

    #[test]
    fn a_blob_charset_is_optional_on_the_wire() {
        // No charset: the JSON is what it was before the field existed.
        let blob = Blob::new(b"x".to_vec(), "text/html", None);
        let json = serde_json::to_value(&blob).unwrap();
        assert!(json.get("charset").is_none(), "{json}");
        assert_eq!(serde_json::from_value::<Blob>(json).unwrap(), blob);

        let blob = blob.with_charset(Some(" Windows-1252 ".into()));
        assert_eq!(blob.charset.as_deref(), Some("windows-1252"));
        assert_eq!(blob.mime, "text/html");
        let json = serde_json::to_value(&blob).unwrap();
        assert_eq!(json["charset"], "windows-1252");
        assert_eq!(serde_json::from_value::<Blob>(json).unwrap(), blob);
        assert_eq!(blob.with_charset(Some(String::new())).charset, None);

        // A staged ref written before the field existed still reads.
        let old = serde_json::json!({"kind": "staged", "uri": "jobs/j/input/a"});
        let staged: ContentRef = serde_json::from_value(old.clone()).unwrap();
        assert!(matches!(staged, ContentRef::Staged { charset: None, .. }));
        assert_eq!(serde_json::to_value(&staged).unwrap(), old);
    }

    #[test]
    fn a_step_input_recorded_before_merge_total_still_deserializes() {
        // What a workflow history written by an older worker holds.
        let old = serde_json::json!({
            "job_id": uuid::Uuid::nil(),
            "step_id": "a",
            "plugin": "x",
            "config": {},
            "input": {"type": "empty"},
        });
        let step: StepActivityInput = serde_json::from_value(old.clone()).unwrap();
        assert_eq!(step.merge_total, None);
        // And `None` adds nothing to the recorded input.
        assert_eq!(serde_json::to_value(&step).unwrap(), old);
    }
}
