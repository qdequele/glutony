//! Request payload extraction: multipart uploads, JSON bodies (`url` / `s3` /
//! `documents` / `items`) and raw bodies (SPEC §4 "Request formats").
//!
//! MIME detection for every file goes through [`meili_ingest_router::detect_mime`]
//! (magic bytes win over headers, SPEC §10).

use axum::extract::Multipart;
use axum::extract::multipart::Field;
use bytes::Bytes;
use meili_ingest_plugin_sdk::{Blob, Document};
use meili_ingest_router::detect_mime;
use serde_json::Value;
use uuid::Uuid;

use crate::body::BodyBuffer;
use crate::budget::UploadReservation;
use crate::error::GatewayError;
use crate::json_body::{JsonBudget, serialized_len};

/// What the caller wants ingested.
#[derive(Debug, Clone, PartialEq)]
pub enum IngestPayload {
    /// Uploaded bytes (multipart `file` field or raw body), MIME already detected.
    File(Blob),
    /// Remote HTTP(S) URL; the worker fetches it.
    Url {
        /// The URL.
        url: String,
        /// Filename hint.
        filename: Option<String>,
        /// `content_type` hint, used when the name says nothing.
        content_type: Option<String>,
    },
    /// `s3://bucket/key` (or any object-store URI); the worker streams it.
    S3 {
        /// The URI.
        uri: String,
        /// Filename hint.
        filename: Option<String>,
        /// `content_type` hint, used when the name says nothing.
        content_type: Option<String>,
    },
    /// Inline documents, indexed without extraction.
    Documents(Vec<Document>),
    /// Several independent items (one job each).
    Batch(Vec<BatchItem>),
}

/// One item of an `items` batch: its payload plus the `index` and `pipeline` it names,
/// which win over the batch's own for that item.
#[derive(Debug, Clone, PartialEq)]
pub struct BatchItem {
    /// What to ingest.
    pub payload: IngestPayload,
    /// The item's own `index`.
    pub index: Option<String>,
    /// The item's own `pipeline`.
    pub pipeline: Option<String>,
}

impl From<IngestPayload> for BatchItem {
    fn from(payload: IngestPayload) -> Self {
        Self {
            payload,
            index: None,
            pipeline: None,
        }
    }
}

impl IngestPayload {
    /// Filename hint of this payload (basename of the URL/URI when no explicit hint).
    pub fn filename(&self) -> Option<String> {
        match self {
            IngestPayload::File(b) => b.filename.clone(),
            IngestPayload::Url { url, filename, .. } => {
                filename.clone().or_else(|| basename_of(url))
            }
            IngestPayload::S3 { uri, filename, .. } => {
                filename.clone().or_else(|| basename_of(uri))
            }
            IngestPayload::Documents(_) | IngestPayload::Batch(_) => None,
        }
    }

    /// Best-effort MIME type: detected for files, guessed from the name for refs (then
    /// their `content_type` hint), `application/json` for documents, `None` for batches.
    pub fn mime(&self) -> Option<String> {
        match self {
            IngestPayload::File(b) => Some(b.mime.clone()),
            IngestPayload::Url { content_type, .. } | IngestPayload::S3 { content_type, .. } => {
                Some(
                    self.filename()
                        .and_then(|n| meili_ingest_router::mime_from_filename(&n))
                        .or_else(|| content_type.as_deref().and_then(mime_hint))
                        .unwrap_or_else(|| "application/octet-stream".to_string()),
                )
            }
            IngestPayload::Documents(_) => Some("application/json".into()),
            IngestPayload::Batch(_) => None,
        }
    }
}

/// Result of [`extract_payload`]: the payload plus the optional `index` and `pipeline`
/// values carried in the body (multipart fields or JSON keys).
#[derive(Debug, Clone, PartialEq)]
pub struct Extracted {
    /// The payload.
    pub payload: IngestPayload,
    /// `index` form field / JSON key.
    pub index: Option<String>,
    /// `pipeline` form field / JSON key.
    pub pipeline: Option<String>,
}

/// Last path segment of a URL/URI, without query string. `None` when empty.
pub fn basename_of(location: &str) -> Option<String> {
    let no_query = location.split(['?', '#']).next().unwrap_or(location);
    // Drop the scheme + authority so a bare host (`https://x.com`) yields nothing.
    let rest = no_query
        .split_once("://")
        .map(|(_, r)| r)
        .unwrap_or(no_query);
    let trimmed = rest.trim_end_matches('/');
    let (_, name) = trimmed.rsplit_once('/')?;
    let name = name.trim();
    if name.is_empty() {
        None
    } else {
        Some(name.to_string())
    }
}

/// Whether the content type is multipart/form-data.
pub fn is_multipart(content_type: Option<&str>) -> bool {
    content_type
        .map(|ct| {
            ct.trim()
                .to_ascii_lowercase()
                .starts_with("multipart/form-data")
        })
        .unwrap_or(false)
}

/// Whether the content type is a JSON media type (`application/json`, `*/*+json`).
pub fn is_json(content_type: Option<&str>) -> bool {
    let Some(ct) = content_type else { return false };
    let essence = ct
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    essence == "application/json" || essence.ends_with("+json")
}

/// Extract the ingest payload from a request body that is not a multipart form (see
/// [`payload_from_form`] for those).
///
/// * JSON content type → [`payload_from_json`], parsed within `budget`;
/// * else → raw body becomes a [`IngestPayload::File`] with `filename_hint` (from a
///   `Content-Disposition` header or `?filename=`) used for MIME detection.
///
/// `budget` comes back with the payload: it holds the memory the payload takes. Work on
/// the blocking pool outlives a request whose client leaves, so the budget goes along.
pub async fn extract_payload(
    content_type: Option<&str>,
    body: Bytes,
    filename_hint: Option<&str>,
    budget: JsonBudget,
) -> Result<(Extracted, JsonBudget), GatewayError> {
    if is_json(content_type) {
        if body.is_empty() {
            return Err(GatewayError::BadRequest("empty JSON body".into()));
        }
        return parse_blocking(budget, move |budget| {
            let value = budget.parse(&body)?;
            // The raw bytes are no longer needed: free them before the tree is converted.
            drop(body);
            payload_from_json(value, budget)
        })
        .await;
    }
    if body.is_empty() {
        return Err(GatewayError::BadRequest(
            "empty body: upload a file (multipart `file` field or raw body) or send a JSON body with `url`, `s3` or `documents`"
                .into(),
        ));
    }
    // `Vec::from` takes over the buffer of a uniquely owned `Bytes` instead of
    // copying it, so an upload is held once, not twice.
    let (payload, budget) =
        detect_file_payload(Vec::from(body), filename_hint, content_type, budget).await?;
    Ok((
        Extracted {
            payload,
            index: None,
            pipeline: None,
        },
        budget,
    ))
}

/// Run `parse` on the blocking pool, since it burns CPU and may wait for the budget, once
/// it is this body's turn.
async fn parse_blocking<T: Send + 'static>(
    mut budget: JsonBudget,
    parse: impl FnOnce(&mut JsonBudget) -> Result<T, GatewayError> + Send + 'static,
) -> Result<(T, JsonBudget), GatewayError> {
    budget.start().await?;
    blocking(move || {
        let parsed = parse(&mut budget)?;
        budget.finish();
        Ok((parsed, budget))
    })
    .await
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, GatewayError> + Send + 'static,
) -> Result<T, GatewayError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|e| GatewayError::Internal(format!("reading the payload failed: {e}")))?
}

/// [`file_payload`] for a request handler: above
/// [`DETECT_BLOCKING_THRESHOLD_BYTES`](meili_ingest_router::DETECT_BLOCKING_THRESHOLD_BYTES)
/// the detection runs on the blocking pool, since sniffing JSON parses the whole
/// payload and would otherwise hold an async worker thread.
async fn detect_file_payload(
    data: Vec<u8>,
    filename: Option<&str>,
    content_type_hint: Option<&str>,
    budget: JsonBudget,
) -> Result<(IngestPayload, JsonBudget), GatewayError> {
    if data.len() <= meili_ingest_router::DETECT_BLOCKING_THRESHOLD_BYTES {
        return Ok((file_payload(data, filename, content_type_hint), budget));
    }
    let filename = filename.map(str::to_owned);
    let hint = content_type_hint.map(str::to_owned);
    blocking(move || {
        let payload = file_payload(data, filename.as_deref(), hint.as_deref());
        Ok((payload, budget))
    })
    .await
}

/// Build a [`IngestPayload::File`] running MIME detection.
pub fn file_payload(
    data: Vec<u8>,
    filename: Option<&str>,
    content_type_hint: Option<&str>,
) -> IngestPayload {
    let filename = filename
        .map(str::trim)
        .filter(|f| !f.is_empty())
        .map(str::to_string);
    let hint = content_type_hint
        .map(|ct| ct.split(';').next().unwrap_or("").trim())
        .filter(|ct| !ct.is_empty());
    let mime = detect_mime(&data, filename.as_deref(), hint);
    IngestPayload::File(Blob::new(data, mime, filename))
}

/// The fields of a multipart ingest form, as read off the wire.
#[derive(Debug, Default)]
pub struct UploadForm {
    /// `file`: its bytes, filename and content type.
    file: Option<(Vec<u8>, Option<String>, Option<String>)>,
    url: Option<String>,
    s3: Option<String>,
    documents: Option<String>,
    index: Option<String>,
    pipeline: Option<String>,
    filename: Option<String>,
    content_type: Option<String>,
}

/// Longest value of a form field other than `file` and `documents`: far above any URL,
/// name or index uid.
const MAX_TEXT_FIELD_BYTES: usize = 1024 * 1024;

/// Largest text field that is converted from another charset than UTF-8, or repaired: it
/// is held up to four times meanwhile.
const MAX_CONVERTED_FIELD_BYTES: usize = 16 * 1024 * 1024;

/// Read a multipart form of at most `most` bytes to its end (`file`, `url`, `s3`,
/// `documents`, `index`, `pipeline`, `filename` and `content_type` fields). `room` is the
/// request's share of the upload budget, which already covers the bytes that arrive.
pub async fn read_form(
    mut mp: Multipart,
    most: usize,
    room: &UploadReservation,
) -> Result<UploadForm, GatewayError> {
    let mut form = UploadForm::default();
    while let Some(mut field) = mp.next_field().await? {
        let name = field.name().unwrap_or("").to_string();
        match name.as_str() {
            "file" => {
                let filename = field.file_name().map(str::to_string);
                let ct = field.content_type().map(str::to_string);
                // A repeated field replaces the first: never hold both.
                form.file = None;
                let mut data = BodyBuffer::new(most);
                while let Some(chunk) = field.chunk().await? {
                    data.push(&chunk)?;
                }
                form.file = Some((data.into_vec(), filename, ct));
            }
            "url" => form.url = form_text(field, MAX_TEXT_FIELD_BYTES, room).await?,
            "s3" => form.s3 = form_text(field, MAX_TEXT_FIELD_BYTES, room).await?,
            "documents" => {
                form.documents = None;
                room.expect_json().await?;
                form.documents = form_text(field, most, room).await?;
            }
            "index" => form.index = form_text(field, MAX_TEXT_FIELD_BYTES, room).await?,
            "pipeline" => form.pipeline = form_text(field, MAX_TEXT_FIELD_BYTES, room).await?,
            "filename" => form.filename = form_text(field, MAX_TEXT_FIELD_BYTES, room).await?,
            "content_type" => {
                form.content_type = form_text(field, MAX_TEXT_FIELD_BYTES, room).await?
            }
            other => {
                tracing::debug!(field = other, "ignoring unknown multipart field");
                // Drain the field so the stream stays consistent.
                while field.chunk().await?.is_some() {}
            }
        }
    }
    Ok(form)
}

/// Turn a form into its payload; `documents` is parsed within `budget`.
pub async fn payload_from_form(
    form: UploadForm,
    budget: JsonBudget,
) -> Result<(Extracted, JsonBudget), GatewayError> {
    let UploadForm {
        filename,
        content_type,
        index,
        pipeline,
        ..
    } = form;
    let (payload, budget) = if let Some((data, part_name, ct)) = form.file {
        let filename = filename.or(part_name);
        detect_file_payload(data, filename.as_deref(), ct.as_deref(), budget).await?
    } else if let Some(url) = form.url {
        let payload = IngestPayload::Url {
            url,
            filename,
            content_type,
        };
        (payload, budget)
    } else if let Some(uri) = form.s3 {
        let payload = IngestPayload::S3 {
            uri,
            filename,
            content_type,
        };
        (payload, budget)
    } else if let Some(text) = form.documents {
        parse_blocking(budget, move |budget| {
            let value = budget.parse(text.as_bytes()).map_err(|e| match e {
                GatewayError::BadRequest(e) => GatewayError::BadRequest(format!(
                    "`documents` field is not valid JSON: {}",
                    e.trim_start_matches("invalid JSON: ")
                )),
                other => other,
            })?;
            drop(text);
            let documents = documents_from_json(value, budget)?;
            budget.cover_staging(&documents)?;
            Ok(IngestPayload::Documents(documents))
        })
        .await?
    } else {
        return Err(GatewayError::BadRequest(
            "multipart form must contain a `file`, `url`, `s3` or `documents` field".into(),
        ));
    };
    Ok((
        Extracted {
            payload,
            index,
            pipeline,
        },
        budget,
    ))
}

/// The text of a form field of at most `max` bytes, trimmed; `None` when blank.
async fn form_text(
    mut field: Field<'_>,
    max: usize,
    room: &UploadReservation,
) -> Result<Option<String>, GatewayError> {
    let name = field.name().unwrap_or("").to_string();
    let charset = field.content_type().and_then(other_charset);
    let mut data = BodyBuffer::new(max);
    while let Some(chunk) = field.chunk().await? {
        data.push(&chunk).map_err(|e| match e {
            GatewayError::TooLarge(_) => {
                GatewayError::TooLarge(format!("form field `{name}` is longer than {max} bytes"))
            }
            other => other,
        })?;
    }
    let mut data = data.into_vec();
    // ASCII reads the same in most charsets, so a large field may still be only that.
    let large = data.len() > MAX_CONVERTED_FIELD_BYTES;
    let as_is = match charset {
        Some(encoding) => large && encoding.is_ascii_compatible() && data.is_ascii(),
        None => std::str::from_utf8(&data).is_ok(),
    };
    if !as_is {
        if large {
            return Err(GatewayError::BadRequest(format!(
                "form field `{name}` must be valid UTF-8 over {} MiB",
                MAX_CONVERTED_FIELD_BYTES / (1024 * 1024)
            )));
        }
        // A byte becomes up to three.
        room.cover_more(3 * data.len() as u64).await?;
    }
    if let Some(encoding) = charset.filter(|_| !as_is) {
        return Ok(trimmed(encoding.decode(&data).0.into_owned()));
    }
    if data.starts_with(b"\xef\xbb\xbf") {
        data.drain(..3);
    }
    // Taken over, not copied, unless it has to be repaired.
    let text = String::from_utf8(data)
        .unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned());
    Ok(trimmed(text))
}

/// The charset a part names, unless it is UTF-8. An unknown one is read as UTF-8.
fn other_charset(content_type: &str) -> Option<&'static encoding_rs::Encoding> {
    let label = content_type.split(';').skip(1).find_map(|param| {
        let (key, value) = param.split_once('=')?;
        key.trim()
            .eq_ignore_ascii_case("charset")
            .then(|| value.trim().trim_matches('"'))
    })?;
    encoding_rs::Encoding::for_label(label.as_bytes()).filter(|e| *e != encoding_rs::UTF_8)
}

/// `s` trimmed in place, since it can be most of the body; `None` when blank.
fn trimmed(mut s: String) -> Option<String> {
    s.truncate(s.trim_end().len());
    let blank = s.len() - s.trim_start().len();
    s.drain(..blank);
    (!s.is_empty()).then_some(s)
}

/// A caller's `content_type` hint as a routable MIME: parameters dropped, aliases
/// canonicalised, `application/octet-stream` (which says nothing) ignored.
fn mime_hint(hint: &str) -> Option<String> {
    let bare = hint.split(';').next()?.trim().to_ascii_lowercase();
    let mime = meili_ingest_router::canonical_mime(&bare).to_string();
    (!mime.is_empty() && mime != "application/octet-stream").then_some(mime)
}

/// Take a string out of `obj`, [`trimmed`].
fn take_str(obj: &mut serde_json::Map<String, Value>, key: &str) -> Option<String> {
    match obj.remove(key) {
        Some(Value::String(s)) => trimmed(s),
        _ => None,
    }
}

/// Parse a JSON body: `{url}`, `{s3}`, `{documents:[...]}`, `{items:[...]}` (batch), a bare
/// array of documents; `index` and `pipeline` keys are returned alongside. What the
/// payload takes on top of `value`, staging it included, is counted in `budget`.
pub fn payload_from_json(value: Value, budget: &mut JsonBudget) -> Result<Extracted, GatewayError> {
    let extracted = extracted_from_json(value, budget)?;
    // The items of a batch are staged one at a time.
    match &extracted.payload {
        IngestPayload::Documents(documents) => budget.cover_staging(documents)?,
        IngestPayload::Batch(items) => {
            for item in items {
                if let IngestPayload::Documents(documents) = &item.payload {
                    budget.cover_staging(documents)?;
                }
            }
        }
        _ => {}
    }
    Ok(extracted)
}

fn extracted_from_json(value: Value, budget: &mut JsonBudget) -> Result<Extracted, GatewayError> {
    match value {
        Value::Array(_) => Ok(Extracted {
            payload: IngestPayload::Documents(documents_from_json(value, budget)?),
            index: None,
            pipeline: None,
        }),
        Value::Object(mut obj) => {
            let index = take_str(&mut obj, "index");
            let pipeline = take_str(&mut obj, "pipeline");
            // Items and documents are taken out of the parsed tree, never cloned: a
            // body near the upload limit is held once.
            let payload = if let Some(items) = obj.remove("items") {
                let Value::Array(items) = items else {
                    return Err(GatewayError::BadRequest("`items` must be an array".into()));
                };
                budget.charge_vec::<BatchItem>(items.len())?;
                let mut out = Vec::with_capacity(items.len());
                for (i, item) in items.into_iter().enumerate() {
                    let Value::Object(mut fields) = item else {
                        return Err(GatewayError::BadRequest(format!(
                            "items[{i}] must be an object"
                        )));
                    };
                    let index = take_str(&mut fields, "index");
                    let pipeline = take_str(&mut fields, "pipeline");
                    let payload = single_from_object(fields, budget)
                        .map_err(|e| named(&format!("items[{i}]"), e))?;
                    out.push(BatchItem {
                        payload,
                        index,
                        pipeline,
                    });
                }
                IngestPayload::Batch(out)
            } else {
                single_from_object(obj, budget)?
            };
            Ok(Extracted {
                payload,
                index,
                pipeline,
            })
        }
        _ => Err(GatewayError::BadRequest(
            "JSON body must be an object or an array of documents".into(),
        )),
    }
}

/// Say which element a bad request is about; a refusal for size is about the whole body.
fn named(element: &str, e: GatewayError) -> GatewayError {
    match e {
        GatewayError::BadRequest(e) => GatewayError::BadRequest(format!("{element}: {e}")),
        other => other,
    }
}

/// `{url}` / `{s3}` / `{documents}` object → a single (non-batch) payload.
fn single_from_object(
    mut obj: serde_json::Map<String, Value>,
    budget: &mut JsonBudget,
) -> Result<IngestPayload, GatewayError> {
    let filename = take_str(&mut obj, "filename");
    let content_type = take_str(&mut obj, "content_type");
    if let Some(url) = take_str(&mut obj, "url") {
        return Ok(IngestPayload::Url {
            url,
            filename,
            content_type,
        });
    }
    if let Some(uri) = take_str(&mut obj, "s3") {
        return Ok(IngestPayload::S3 {
            uri,
            filename,
            content_type,
        });
    }
    if let Some(docs) = obj.remove("documents") {
        return Ok(IngestPayload::Documents(documents_from_json(docs, budget)?));
    }
    Err(GatewayError::BadRequest(
        "JSON body must contain `url`, `s3`, `documents` or `items`".into(),
    ))
}

/// Convert a JSON array (or a single object) into [`Document`]s. What they take on top of
/// `value` is counted in `budget`.
pub fn documents_from_json(
    value: Value,
    budget: &mut JsonBudget,
) -> Result<Vec<Document>, GatewayError> {
    let items = match value {
        Value::Array(a) => a,
        v @ Value::Object(_) => vec![v],
        _ => {
            return Err(GatewayError::BadRequest(
                "`documents` must be an array of objects".into(),
            ));
        }
    };
    if items.is_empty() {
        return Err(GatewayError::BadRequest(
            "`documents` must not be empty".into(),
        ));
    }
    budget.charge_vec::<Document>(items.len())?;
    let mut documents = Vec::with_capacity(items.len());
    for (i, item) in items.into_iter().enumerate() {
        let document =
            document_from_json(item, budget).map_err(|e| named(&format!("documents[{i}]"), e))?;
        documents.push(document);
    }
    Ok(documents)
}

/// One JSON object → [`Document`]: `id` from `id` (string or number, sanitised to
/// `[A-Za-z0-9_-]`) or generated when missing, `null` or blank;
/// `title` from `title`; `content` from `content`/`text`/`body` (string) or all string
/// values joined by a space; every other key goes into `fields`.
pub fn document_from_json(value: Value, budget: &mut JsonBudget) -> Result<Document, GatewayError> {
    let Value::Object(mut obj) = value else {
        return Err(GatewayError::BadRequest(
            "each document must be a JSON object".into(),
        ));
    };
    // An id is at most 511 bytes once sanitised, but a longer one is copied first.
    let id_len = obj.get("id").and_then(Value::as_str).map_or(0, str::len);
    budget.charge_heap(id_len.max(uuid::fmt::Hyphenated::LENGTH))?;
    let id = match obj.remove("id") {
        Some(Value::String(s)) if !s.trim().is_empty() => {
            meili_ingest_plugin_sdk::sanitize_id(s.trim())
        }
        // `1.5` or `1e3` print with characters Meilisearch refuses in a document id.
        Some(Value::Number(n)) => meili_ingest_plugin_sdk::sanitize_id(&n.to_string()),
        // A blank id is no id, as for an uploaded JSON file.
        Some(Value::Null | Value::String(_)) | None => Uuid::new_v4().to_string(),
        // Named by its type: the value itself can be most of the body.
        Some(other) => {
            let kind = match other {
                Value::Array(_) => "an array",
                Value::Object(_) => "an object",
                _ => "a boolean",
            };
            return Err(GatewayError::BadRequest(format!(
                "`id` must be a string or number, got {kind}"
            )));
        }
    };
    let title = match obj.remove("title") {
        Some(Value::String(s)) => Some(s),
        Some(Value::Null) | None => None,
        Some(other) => {
            // The text doubles as it is written.
            budget.charge(serialized_len(&other)?.saturating_mul(2))?;
            Some(other.to_string())
        }
    };
    let named = ["content", "text", "body"]
        .into_iter()
        .find(|key| obj.get(*key).is_some_and(Value::is_string));
    let content = match named.and_then(|key| obj.remove(key)) {
        Some(Value::String(s)) => s,
        _ => {
            let texts = || obj.values().filter_map(Value::as_str);
            let len = texts().map(|t| t.len() + 1).sum();
            budget.charge_heap(len)?;
            let mut joined = String::with_capacity(len);
            for (i, text) in texts().enumerate() {
                if i > 0 {
                    joined.push(' ');
                }
                joined.push_str(text);
            }
            joined
        }
    };
    Ok(Document {
        id,
        title,
        content,
        fields: obj,
        meta: Default::default(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::extract::FromRequest;
    use axum::http::{Request, header};
    use serde_json::json;

    fn room() -> UploadReservation {
        crate::budget::UploadBudget::new(None, 0, std::time::Duration::ZERO).open(None, None, false)
    }

    fn budget() -> JsonBudget {
        JsonBudget::new(u64::MAX, None)
    }

    // The functions under test, without a memory bound.
    async fn extract_payload(
        content_type: Option<&str>,
        body: Bytes,
        multipart: Option<Multipart>,
        filename_hint: Option<&str>,
    ) -> Result<Extracted, GatewayError> {
        let done = match multipart {
            Some(mp) => payload_from_form(read_form(mp, 1 << 24, &room()).await?, budget()).await,
            None => super::extract_payload(content_type, body, filename_hint, budget()).await,
        };
        done.map(|(extracted, _)| extracted)
    }
    fn payload_from_json(value: Value) -> Result<Extracted, GatewayError> {
        super::payload_from_json(value, &mut budget())
    }
    fn documents_from_json(value: Value) -> Result<Vec<Document>, GatewayError> {
        super::documents_from_json(value, &mut budget())
    }
    fn document_from_json(value: Value) -> Result<Document, GatewayError> {
        super::document_from_json(value, &mut budget())
    }

    const PDF_MAGIC: &[u8] =
        b"%PDF-1.4\n%\xE2\xE3\xCF\xD3\n1 0 obj\n<< /Type /Catalog >>\nendobj\n";

    async fn multipart_from(boundary: &str, body: String) -> Multipart {
        let req = Request::builder()
            .method("POST")
            .uri("/ingest")
            .header(
                header::CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary}"),
            )
            .body(Body::from(body))
            .unwrap();
        Multipart::from_request(req, &()).await.unwrap()
    }

    fn part(
        boundary: &str,
        name: &str,
        filename: Option<&str>,
        ct: Option<&str>,
        data: &[u8],
    ) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
        match filename {
            Some(f) => out.extend_from_slice(
                format!("Content-Disposition: form-data; name=\"{name}\"; filename=\"{f}\"\r\n")
                    .as_bytes(),
            ),
            None => out.extend_from_slice(
                format!("Content-Disposition: form-data; name=\"{name}\"\r\n").as_bytes(),
            ),
        }
        if let Some(ct) = ct {
            out.extend_from_slice(format!("Content-Type: {ct}\r\n").as_bytes());
        }
        out.extend_from_slice(b"\r\n");
        out.extend_from_slice(data);
        out.extend_from_slice(b"\r\n");
        out
    }

    fn form(boundary: &str, parts: Vec<Vec<u8>>) -> String {
        let mut out = Vec::new();
        for p in parts {
            out.extend(p);
        }
        out.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
        // Test bodies are ASCII apart from the PDF magic, which is valid latin-1 → use lossy.
        String::from_utf8(out)
            .unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned())
    }

    // --- helpers ------------------------------------------------------------------------

    #[test]
    fn basename_extraction() {
        assert_eq!(
            basename_of("https://x.com/a/b/report.pdf?x=1"),
            Some("report.pdf".into())
        );
        assert_eq!(
            basename_of("s3://bucket/dir/video.mp4"),
            Some("video.mp4".into())
        );
        assert_eq!(basename_of("https://x.com/"), None);
        assert_eq!(basename_of("https://x.com"), None);
        assert_eq!(
            basename_of("http://host:8080/file.csv#frag"),
            Some("file.csv".into())
        );
    }

    #[test]
    fn content_type_predicates() {
        assert!(is_multipart(Some("multipart/form-data; boundary=abc")));
        assert!(is_multipart(Some("Multipart/Form-Data")));
        assert!(!is_multipart(Some("application/json")));
        assert!(!is_multipart(None));
        assert!(is_json(Some("application/json")));
        assert!(is_json(Some("application/json; charset=utf-8")));
        assert!(is_json(Some("application/vnd.api+json")));
        assert!(!is_json(Some("text/json-ish")));
        assert!(!is_json(None));
    }

    #[test]
    fn document_from_json_uses_id_title_content() {
        let d = document_from_json(
            json!({"id": "doc 1", "title": "T", "content": "hello", "price": 3}),
        )
        .unwrap();
        assert_eq!(d.id, "doc_1");
        assert_eq!(d.title.as_deref(), Some("T"));
        assert_eq!(d.content, "hello");
        assert_eq!(d.fields.get("price"), Some(&json!(3)));
        assert!(!d.fields.contains_key("content"));
        assert!(!d.fields.contains_key("id"));
    }

    #[test]
    fn document_from_json_numeric_id_and_text_body_fallbacks() {
        let d = document_from_json(json!({"id": 42, "text": "from text"})).unwrap();
        assert_eq!(d.id, "42");
        assert_eq!(d.content, "from text");
        let d = document_from_json(json!({"body": "from body", "n": 1})).unwrap();
        assert_eq!(d.content, "from body");
        assert_eq!(d.fields.len(), 1);
    }

    #[test]
    fn document_from_json_generates_id_and_joins_strings() {
        let d = document_from_json(json!({"a": "x", "b": 2, "c": "y"})).unwrap();
        assert!(Uuid::parse_str(&d.id).is_ok());
        assert_eq!(d.content, "x y");
        assert_eq!(d.fields.len(), 3);
    }

    #[test]
    fn document_from_json_sanitizes_a_non_integer_numeric_id() {
        let d = document_from_json(json!({"id": 1.5})).unwrap();
        assert_eq!(d.id, "1_5");
        let v: Value = serde_json::from_str(r#"{"id":1e3}"#).unwrap();
        let d = document_from_json(v).unwrap();
        assert!(
            !d.id.is_empty()
                && d.id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-'),
            "{:?}",
            d.id
        );
        // Integers, negative ones included, are already valid ids.
        assert_eq!(document_from_json(json!({"id": -7})).unwrap().id, "-7");
    }

    #[test]
    fn document_from_json_generates_an_id_for_an_empty_one() {
        for id in ["", "   "] {
            let d = document_from_json(json!({"id": id, "title": "t"})).unwrap();
            assert!(Uuid::parse_str(&d.id).is_ok(), "{id:?} -> {:?}", d.id);
        }
    }

    #[test]
    fn document_from_json_rejects_bad_shapes() {
        assert!(document_from_json(json!("str")).is_err());
        assert!(document_from_json(json!({"id": ["x"]})).is_err());
        assert!(documents_from_json(json!([])).is_err());
        assert!(documents_from_json(json!("nope")).is_err());
        let err = documents_from_json(json!([{"id": "ok"}, 3])).unwrap_err();
        assert!(matches!(err, GatewayError::BadRequest(m) if m.starts_with("documents[1]")));
    }

    // --- no copy of the upload ------------------------------------------------------

    #[tokio::test]
    async fn a_raw_upload_is_moved_into_the_blob_not_copied() {
        let data = vec![7u8; 64 * 1024];
        let ptr = data.as_ptr();
        let e = extract_payload(
            Some("application/octet-stream"),
            Bytes::from(data),
            None,
            Some("a.bin"),
        )
        .await
        .unwrap();
        let IngestPayload::File(blob) = e.payload else {
            panic!("expected a file payload");
        };
        assert_eq!(blob.data.len(), 64 * 1024);
        assert_eq!(blob.data.as_ptr(), ptr, "the upload buffer was copied");
    }

    #[test]
    fn json_documents_are_moved_not_deep_cloned() {
        // The heap buffer of a string value must still be the one the parser allocated.
        // (`json!` serialises its arguments, so the tree is assembled by hand.)
        fn object(entries: Vec<(&str, Value)>) -> Value {
            Value::Object(
                entries
                    .into_iter()
                    .map(|(k, v)| (k.to_string(), v))
                    .collect(),
            )
        }
        fn documents() -> (Value, *const u8) {
            let s = "x".repeat(4096);
            let ptr = s.as_ptr();
            let doc = object(vec![("id", json!("1")), ("blob", Value::String(s))]);
            (Value::Array(vec![doc]), ptr)
        }
        fn blob_ptr(d: &Document) -> *const u8 {
            d.fields["blob"].as_str().unwrap().as_ptr()
        }

        let (docs, ptr) = documents();
        let e = payload_from_json(object(vec![("documents", docs)])).unwrap();
        let IngestPayload::Documents(docs) = e.payload else {
            panic!("expected documents");
        };
        assert_eq!(blob_ptr(&docs[0]), ptr, "`documents` was cloned");

        let (docs, ptr) = documents();
        let item = object(vec![
            ("documents", docs),
            ("index", json!(" own ")),
            ("pipeline", json!("p")),
        ]);
        let e = payload_from_json(object(vec![("items", Value::Array(vec![item]))])).unwrap();
        let IngestPayload::Batch(items) = e.payload else {
            panic!("expected a batch");
        };
        assert_eq!(items[0].index.as_deref(), Some("own"));
        assert_eq!(items[0].pipeline.as_deref(), Some("p"));
        let IngestPayload::Documents(docs) = &items[0].payload else {
            panic!("expected documents");
        };
        assert_eq!(blob_ptr(&docs[0]), ptr, "the item was cloned");
    }

    // --- JSON bodies --------------------------------------------------------------------

    #[test]
    fn json_url_with_index_and_pipeline() {
        let e = payload_from_json(
            json!({"url": "https://e.com/doc.pdf", "index": "contracts", "pipeline": "p"}),
        )
        .unwrap();
        assert_eq!(
            e.payload,
            IngestPayload::Url {
                url: "https://e.com/doc.pdf".into(),
                filename: None,
                content_type: None
            }
        );
        assert_eq!(e.index.as_deref(), Some("contracts"));
        assert_eq!(e.pipeline.as_deref(), Some("p"));
        assert_eq!(e.payload.filename().as_deref(), Some("doc.pdf"));
        assert_eq!(e.payload.mime().as_deref(), Some("application/pdf"));
    }

    #[test]
    fn json_s3_with_filename_hint() {
        let e = payload_from_json(json!({"s3": "s3://b/k", "filename": "movie.mp4"})).unwrap();
        assert_eq!(
            e.payload,
            IngestPayload::S3 {
                uri: "s3://b/k".into(),
                filename: Some("movie.mp4".into()),
                content_type: None
            }
        );
        assert_eq!(e.payload.mime().as_deref(), Some("video/mp4"));
        let e = payload_from_json(json!({"s3": "s3://b/k"})).unwrap();
        assert_eq!(e.payload.filename().as_deref(), Some("k"));
        assert_eq!(
            e.payload.mime().as_deref(),
            Some("application/octet-stream")
        );
    }

    #[test]
    fn json_documents_and_bare_array() {
        let e = payload_from_json(json!({"documents": [{"id": "1", "title": "Hello"}]})).unwrap();
        match &e.payload {
            IngestPayload::Documents(d) => {
                assert_eq!(d.len(), 1);
                assert_eq!(d[0].id, "1");
                assert_eq!(d[0].title.as_deref(), Some("Hello"));
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(e.payload.mime().as_deref(), Some("application/json"));
        let e = payload_from_json(json!([{"id": "a"}, {"id": "b"}])).unwrap();
        assert!(matches!(e.payload, IngestPayload::Documents(ref d) if d.len() == 2));
    }

    #[test]
    fn json_items_batch() {
        let e = payload_from_json(json!({"items": [{"url": "https://e.com/a.pdf"}, {"s3": "s3://b/k"}, {"documents": [{"id": "1"}]}], "index": "i"}))
            .unwrap();
        let IngestPayload::Batch(items) = e.payload else {
            panic!()
        };
        assert_eq!(items.len(), 3);
        assert!(matches!(items[0].payload, IngestPayload::Url { .. }));
        assert!(matches!(items[1].payload, IngestPayload::S3 { .. }));
        assert!(matches!(items[2].payload, IngestPayload::Documents(_)));
        assert_eq!(e.index.as_deref(), Some("i"));
    }

    #[test]
    fn json_items_carry_their_own_index_and_pipeline() {
        let e = payload_from_json(json!({"items": [
            {"url": "https://e.com/a.pdf", "index": "pdfs", "pipeline": "p"},
            {"documents": [{"id": "1"}]}
        ], "index": "batch"}))
        .unwrap();
        let IngestPayload::Batch(items) = e.payload else {
            panic!()
        };
        assert_eq!(items[0].index.as_deref(), Some("pdfs"));
        assert_eq!(items[0].pipeline.as_deref(), Some("p"));
        assert_eq!(items[1].index, None);
        assert_eq!(e.index.as_deref(), Some("batch"));
    }

    #[test]
    fn refs_route_by_the_router_s_extension_table() {
        // `mime_guess` knows neither `.avro` nor `.msgpack`: URLs to them were a 415
        // although `builtin.avro` and `builtin.msgpack` exist.
        for (url, mime) in [
            ("https://e.com/weather.avro", "application/vnd.apache.avro"),
            ("https://e.com/cases.msgpack", "application/vnd.msgpack"),
            ("https://e.com/talk.m4a", "audio/mp4"),
        ] {
            let e = payload_from_json(json!({ "url": url })).unwrap();
            assert_eq!(e.payload.mime().as_deref(), Some(mime), "{url}");
        }
    }

    #[test]
    fn a_content_type_hint_routes_a_ref_whose_name_says_nothing() {
        let e = payload_from_json(
            json!({"url": "https://example.com/", "content_type": "text/html; charset=utf-8"}),
        )
        .unwrap();
        assert_eq!(e.payload.mime().as_deref(), Some("text/html"));
        // The name's extension still wins over the hint.
        let e =
            payload_from_json(json!({"url": "https://e.com/a.pdf", "content_type": "text/html"}))
                .unwrap();
        assert_eq!(e.payload.mime().as_deref(), Some("application/pdf"));
        // octet-stream is no hint at all.
        let e = payload_from_json(
            json!({"s3": "s3://b/k", "content_type": "application/octet-stream"}),
        )
        .unwrap();
        assert_eq!(
            e.payload.mime().as_deref(),
            Some("application/octet-stream")
        );
        let e = payload_from_json(json!({"items": [
            {"url": "https://e.com/api/users", "content_type": "application/json"}
        ]}))
        .unwrap();
        let IngestPayload::Batch(items) = e.payload else {
            panic!()
        };
        assert_eq!(items[0].payload.mime().as_deref(), Some("application/json"));
    }

    #[test]
    fn json_items_errors() {
        assert!(payload_from_json(json!({"items": "x"})).is_err());
        let err = payload_from_json(json!({"items": [{"url": "u"}, {"nope": 1}]})).unwrap_err();
        assert!(matches!(err, GatewayError::BadRequest(m) if m.starts_with("items[1]")));
        let err = payload_from_json(json!({"items": [3]})).unwrap_err();
        assert!(matches!(err, GatewayError::BadRequest(m) if m.contains("items[0]")));
    }

    #[test]
    fn json_without_known_keys_is_400() {
        assert!(matches!(
            payload_from_json(json!({"index": "only"})),
            Err(GatewayError::BadRequest(_))
        ));
        assert!(matches!(
            payload_from_json(json!(3)),
            Err(GatewayError::BadRequest(_))
        ));
    }

    #[tokio::test]
    async fn extract_json_body_via_content_type() {
        let body = Bytes::from(r#"{"url":"https://e.com/x.pdf"}"#);
        let e = extract_payload(Some("application/json; charset=utf-8"), body, None, None)
            .await
            .unwrap();
        assert!(matches!(e.payload, IngestPayload::Url { .. }));
        let err = extract_payload(Some("application/json"), Bytes::from("{"), None, None)
            .await
            .unwrap_err();
        assert!(matches!(err, GatewayError::BadRequest(_)));
        let err = extract_payload(Some("application/json"), Bytes::new(), None, None)
            .await
            .unwrap_err();
        assert!(matches!(err, GatewayError::BadRequest(_)));
    }

    // --- raw bodies -----------------------------------------------------------------------

    #[tokio::test]
    async fn raw_pdf_body_detects_by_magic_even_with_wrong_content_type() {
        let e = extract_payload(
            Some("text/plain"),
            Bytes::from_static(PDF_MAGIC),
            None,
            Some("x.bin"),
        )
        .await
        .unwrap();
        let IngestPayload::File(blob) = e.payload else {
            panic!()
        };
        assert_eq!(blob.mime, "application/pdf");
        assert_eq!(blob.filename.as_deref(), Some("x.bin"));
        assert_eq!(blob.data, PDF_MAGIC);
    }

    #[tokio::test]
    async fn raw_utf8_body_without_hints_is_text_plain() {
        let e = extract_payload(None, Bytes::from("hello world"), None, None)
            .await
            .unwrap();
        let IngestPayload::File(blob) = e.payload else {
            panic!()
        };
        assert_eq!(blob.mime, "text/plain");
        assert_eq!(blob.filename, None);
    }

    #[tokio::test]
    async fn raw_body_uses_extension_for_text_formats() {
        let e = extract_payload(None, Bytes::from("a,b\n1,2\n"), None, Some("data.csv"))
            .await
            .unwrap();
        let IngestPayload::File(blob) = e.payload else {
            panic!()
        };
        assert_eq!(blob.mime, "text/csv");
    }

    #[tokio::test]
    async fn raw_ndjson_body_is_a_file_detected_as_ndjson() {
        // Not a JSON ingest request: one record per line is content to ingest.
        let body = "{\"id\":1}\n{\"id\":2}\n";
        for (content_type, filename) in [
            (Some("application/x-ndjson"), None),
            (None, Some("events.ndjson")),
            (Some("application/octet-stream"), Some("dump.jsonl")),
            (None, None),
        ] {
            let e = extract_payload(content_type, Bytes::from(body), None, filename)
                .await
                .unwrap();
            let IngestPayload::File(blob) = e.payload else {
                panic!()
            };
            assert_eq!(
                blob.mime, "application/x-ndjson",
                "{content_type:?} {filename:?}"
            );
            assert_eq!(blob.data, body.as_bytes());
        }
    }

    /// A runtime with one blocking thread, held busy until the returned sender fires.
    /// Anything that needs the blocking pool cannot finish while it is held.
    fn runtime_with_busy_blocking_pool() -> (tokio::runtime::Runtime, std::sync::mpsc::Sender<()>) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        let (release, held) = std::sync::mpsc::channel::<()>();
        rt.spawn_blocking(move || {
            let _ = held.recv();
        });
        (rt, release)
    }

    /// A JSON array just over the size where detection leaves the async thread.
    fn large_json_body() -> Bytes {
        let mut body = String::from("[");
        while body.len() <= meili_ingest_router::DETECT_BLOCKING_THRESHOLD_BYTES {
            body.push_str("{\"id\":1,\"title\":\"a reasonably long title\"},");
        }
        body.push_str("{\"id\":2}]");
        Bytes::from(body)
    }

    #[test]
    fn mime_detection_of_a_large_raw_body_leaves_the_async_thread() {
        let (rt, release) = runtime_with_busy_blocking_pool();
        rt.block_on(async {
            // Sniffing JSON parses the whole body: with the pool busy the extraction
            // must wait for it instead of parsing on this thread.
            let mut pending = Box::pin(extract_payload(
                Some("application/octet-stream"),
                large_json_body(),
                None,
                None,
            ));
            let waited =
                tokio::time::timeout(std::time::Duration::from_millis(100), &mut pending).await;
            assert!(
                waited.is_err(),
                "a large body was detected on the async thread"
            );

            // A small body is detected in place and does not need the pool.
            let small = extract_payload(None, Bytes::from("[1,2,3]"), None, None)
                .await
                .unwrap();
            let IngestPayload::File(blob) = small.payload else {
                panic!()
            };
            assert_eq!(blob.mime, "application/json");

            release.send(()).unwrap();
            let IngestPayload::File(blob) = pending.await.unwrap().payload else {
                panic!()
            };
            assert_eq!(blob.mime, "application/json");
            assert_eq!(blob.data, large_json_body());
        });
    }

    #[test]
    fn mime_detection_of_a_large_multipart_file_leaves_the_async_thread() {
        let (rt, release) = runtime_with_busy_blocking_pool();
        rt.block_on(async {
            let b = "XBOUNDARYX";
            let body = form(
                b,
                vec![part(b, "file", Some("rows"), None, &large_json_body())],
            );
            let mp = multipart_from(b, body).await;
            let mut pending = Box::pin(extract_payload(None, Bytes::new(), Some(mp), None));
            let waited =
                tokio::time::timeout(std::time::Duration::from_millis(100), &mut pending).await;
            assert!(
                waited.is_err(),
                "a large multipart file was detected on the async thread"
            );
            release.send(()).unwrap();
            let IngestPayload::File(blob) = pending.await.unwrap().payload else {
                panic!()
            };
            assert_eq!(blob.mime, "application/json");
            assert_eq!(blob.filename.as_deref(), Some("rows"));
        });
    }

    #[tokio::test]
    async fn raw_empty_body_is_400() {
        let err = extract_payload(Some("application/pdf"), Bytes::new(), None, None)
            .await
            .unwrap_err();
        assert!(matches!(err, GatewayError::BadRequest(_)));
    }

    // --- multipart ---------------------------------------------------------------------------

    #[tokio::test]
    async fn multipart_file_with_index_and_pipeline_fields() {
        let b = "XyZ";
        let body = form(
            b,
            vec![
                part(
                    b,
                    "file",
                    Some("report.pdf"),
                    Some("application/octet-stream"),
                    PDF_MAGIC,
                ),
                part(b, "index", None, None, b"contracts"),
                part(b, "pipeline", None, None, b"my-pipe"),
                part(b, "extra", None, None, b"ignored"),
            ],
        );
        let mp = multipart_from(b, body).await;
        let e = extract_payload(
            Some(&format!("multipart/form-data; boundary={b}")),
            Bytes::new(),
            Some(mp),
            None,
        )
        .await
        .unwrap();
        let IngestPayload::File(blob) = e.payload else {
            panic!("{:?}", e.payload)
        };
        assert_eq!(blob.mime, "application/pdf");
        assert_eq!(blob.filename.as_deref(), Some("report.pdf"));
        assert_eq!(e.index.as_deref(), Some("contracts"));
        assert_eq!(e.pipeline.as_deref(), Some("my-pipe"));
    }

    #[tokio::test]
    async fn multipart_filename_field_overrides_part_filename() {
        let b = "XyZ";
        let body = form(
            b,
            vec![
                part(b, "file", Some("blob.bin"), None, b"a,b\n1,2\n"),
                part(b, "filename", None, None, b"data.csv"),
            ],
        );
        let mp = multipart_from(b, body).await;
        let e = extract_payload(None, Bytes::new(), Some(mp), None)
            .await
            .unwrap();
        let IngestPayload::File(blob) = e.payload else {
            panic!()
        };
        assert_eq!(blob.filename.as_deref(), Some("data.csv"));
        assert_eq!(blob.mime, "text/csv");
    }

    #[tokio::test]
    async fn multipart_url_s3_documents_fields() {
        let b = "XyZ";
        let mp = multipart_from(
            b,
            form(b, vec![part(b, "url", None, None, b"https://e.com/a.pdf")]),
        )
        .await;
        let e = extract_payload(None, Bytes::new(), Some(mp), None)
            .await
            .unwrap();
        assert_eq!(
            e.payload,
            IngestPayload::Url {
                url: "https://e.com/a.pdf".into(),
                filename: None,
                content_type: None
            }
        );

        let mp = multipart_from(
            b,
            form(
                b,
                vec![
                    part(b, "s3", None, None, b"s3://b/k"),
                    part(b, "filename", None, None, b"k.mp4"),
                ],
            ),
        )
        .await;
        let e = extract_payload(None, Bytes::new(), Some(mp), None)
            .await
            .unwrap();
        assert_eq!(
            e.payload,
            IngestPayload::S3 {
                uri: "s3://b/k".into(),
                filename: Some("k.mp4".into()),
                content_type: None
            }
        );

        let mp = multipart_from(
            b,
            form(
                b,
                vec![part(
                    b,
                    "documents",
                    None,
                    None,
                    br#"[{"id":"1","content":"c"}]"#,
                )],
            ),
        )
        .await;
        let e = extract_payload(None, Bytes::new(), Some(mp), None)
            .await
            .unwrap();
        assert!(
            matches!(e.payload, IngestPayload::Documents(ref d) if d.len() == 1 && d[0].content == "c")
        );

        let mp = multipart_from(
            b,
            form(b, vec![part(b, "documents", None, None, b"not json")]),
        )
        .await;
        assert!(matches!(
            extract_payload(None, Bytes::new(), Some(mp), None).await,
            Err(GatewayError::BadRequest(_))
        ));
    }

    #[tokio::test]
    async fn multipart_text_fields_are_bounded_and_keep_their_charset() {
        async fn read(
            name: &str,
            charset: &str,
            value: &[u8],
            room: &UploadReservation,
        ) -> Result<Option<String>, GatewayError> {
            let mut body = format!(
                "--B\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\
                 Content-Type: text/plain{charset}\r\n\r\n"
            )
            .into_bytes();
            body.extend_from_slice(value);
            body.extend_from_slice(b"\r\n--B--\r\n");
            let mut req = Request::builder()
                .method("POST")
                .header(header::CONTENT_TYPE, "multipart/form-data; boundary=B")
                .body(Body::from(body))
                .unwrap();
            axum::extract::DefaultBodyLimit::disable().apply(&mut req);
            // What a form sent without a length may take: how much of it came decides.
            let most = 500 << 20;
            let mp = Multipart::from_request(req, &()).await.unwrap();
            let form = read_form(mp, most, room).await?;
            Ok(form.documents.or(form.index))
        }
        let latin1 = "; charset=ISO-8859-1";
        for (charset, value, expected) in [
            ("", &b" plain "[..], "plain"),
            (
                "; charset=UTF-8",
                "\u{feff}\u{e9}t\u{e9}".as_bytes(),
                "\u{e9}t\u{e9}",
            ),
            ("; charset=made-up", "\u{e9}".as_bytes(), "\u{e9}"),
            ("", b"a\xffb", "a\u{fffd}b"),
            (latin1, b"\xe9t\xe9", "\u{e9}t\u{e9}"),
            ("; Charset=\"utf-16le\"", b"\xe9\0t\0", "\u{e9}t"),
        ] {
            for name in ["index", "documents"] {
                let text = read(name, charset, value, &room()).await.unwrap();
                assert_eq!(text.as_deref(), Some(expected), "{name} {charset}");
            }
        }
        let long = vec![b'a'; MAX_TEXT_FIELD_BYTES + 1];
        let err = read("index", "", &long, &room()).await.unwrap_err();
        assert!(matches!(err, GatewayError::TooLarge(m) if m.contains("`index`")));

        // A large field is not converted, unless there is nothing to convert.
        let mut large = vec![b'a'; MAX_CONVERTED_FIELD_BYTES + 1];
        let text = read("documents", latin1, &large, &room()).await.unwrap();
        assert_eq!(text.unwrap().len(), large.len());
        let err = read("documents", "; charset=utf-16le", &large, &room()).await;
        assert!(matches!(err, Err(GatewayError::BadRequest(_))));
        large[0] = b'\xe9';
        let err = read("documents", latin1, &large, &room())
            .await
            .unwrap_err();
        assert!(matches!(err, GatewayError::BadRequest(m) if m.contains("UTF-8")));

        // The memory a conversion takes is counted.
        let budget = crate::budget::UploadBudget::new(
            Some(8 << 20),
            1 << 20,
            std::time::Duration::from_millis(20),
        );
        let share = budget.open(None, None, false);
        let err = read("documents", latin1, &vec![b'\xe9'; 4 << 20], &share)
            .await
            .unwrap_err();
        assert!(matches!(err, GatewayError::TooLarge(_)), "{err:?}");
    }

    #[tokio::test]
    async fn multipart_without_payload_field_is_400() {
        let b = "XyZ";
        let mp = multipart_from(b, form(b, vec![part(b, "index", None, None, b"only")])).await;
        let err = extract_payload(None, Bytes::new(), Some(mp), None)
            .await
            .unwrap_err();
        assert!(matches!(err, GatewayError::BadRequest(m) if m.contains("`file`")));
    }
}
