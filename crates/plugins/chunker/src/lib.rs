//! # `chunker` — split document content into overlapping chunks
//!
//! Built-in `meili-ingest` plugin that turns each incoming [`Document`] into
//! one or more chunk documents. Sizes are measured in Unicode scalar values
//! (`char`s), never bytes, so multi-byte text is never split mid-character.
//!
//! Strategies:
//! * `sentence` (default) — split on `.`, `!`, `?` followed by whitespace and
//!   on newlines, then greedily pack sentences into chunks of at most
//!   `chunk_size` chars. Each new chunk starts with the trailing `overlap`
//!   chars of the previous one. A single sentence longer than `chunk_size` is
//!   hard-split.
//! * `fixed` — sliding window of `chunk_size` chars stepping back `overlap`
//!   chars, cutting on the nearest whitespace before the boundary when possible.
//! * `paragraph` — split on blank lines, then pack like sentences.
//!
//! A trailing fragment shorter than `min_chunk_size` is merged into the
//! previous chunk (which may then exceed `chunk_size` by less than
//! `min_chunk_size` plus the separator). A document that fits in `chunk_size` yields exactly one
//! chunk; empty content yields none.
//!
//! Every chunk gets `id = <parent_id>_<index>`, `meta.chunk_index`,
//! `meta.chunk_total` and `meta.parent_id`. With `keep_parent_fields` (default
//! `true`) the parent's `title`, `fields` and `meta` are copied first.
//!
//! Copies of a long text in every chunk make the output grow with the square of the
//! document. When those of one document would pass [`MAX_COPIED_TEXT`], its chunks leave
//! out the texts longer than `chunk_size` that the content holds too: they are already
//! spread over the chunks. When all the chunks of a step would not fit the worker's
//! [`DecodeLimits`], those of every document leave them out.
//!
//! What the chunks take beyond the documents they replace, copies included, is charged to
//! the [`DecodeLimits`] before it is built: a small document with a large field, or an
//! `overlap` close to `chunk_size`, can otherwise multiply into gigabytes.

use meili_ingest_plugin_sdk::limits::{DecodeBudget, decoded_size, document_size};
use meili_ingest_plugin_sdk::prelude::*;
use meili_ingest_plugin_sdk::{Blob, DecodeLimits};
use serde::Deserialize;
use serde_json::{Map, Value};

/// Plugin name referenced by `steps[].plugin`.
pub const NAME: &str = "chunker";

/// Working memory splitting takes per byte of content: the text as `char`s (4 bytes
/// each), and the pieces it is cut into before they are packed.
const SCRATCH_PER_BYTE: u64 = 8;

/// Most bytes the long texts among one document's fields may take once copied onto all
/// its chunks. A record of 50 KB stays well below, one of 100 KB goes over.
const MAX_COPIED_TEXT: u64 = 16 * 1024 * 1024;

/// How many times over [`Finder`] may read the content of one document.
const MAX_CONTENT_READS: usize = 64;

/// Documents between two heartbeats.
const HEARTBEAT_EVERY: usize = 10;

/// The chunker plugin. Stateless; construct with [`ChunkerPlugin::new`].
#[derive(Debug, Clone, Default)]
pub struct ChunkerPlugin {
    limits: DecodeLimits,
}

impl ChunkerPlugin {
    /// Create the plugin.
    pub fn new() -> Self {
        Self::default()
    }

    /// Create the plugin with the worker's [`DecodeLimits`].
    pub fn with_limits(limits: DecodeLimits) -> Self {
        Self { limits }
    }
}

/// Chunking strategy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
enum Strategy {
    #[default]
    Sentence,
    Fixed,
    Paragraph,
}

/// Step configuration.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Config {
    strategy: Strategy,
    chunk_size: usize,
    overlap: usize,
    min_chunk_size: usize,
    keep_parent_fields: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            strategy: Strategy::Sentence,
            chunk_size: 512,
            overlap: 64,
            min_chunk_size: 32,
            keep_parent_fields: true,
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
        if cfg.chunk_size == 0 {
            return Err(PluginError::InvalidConfig(format!(
                "{NAME}: `chunk_size` must be at least 1"
            )));
        }
        if cfg.overlap >= cfg.chunk_size {
            return Err(PluginError::InvalidConfig(format!(
                "{NAME}: `overlap` ({}) must be smaller than `chunk_size` ({})",
                cfg.overlap, cfg.chunk_size
            )));
        }
        Ok(cfg)
    }
}

// ---------------------------------------------------------------------------
// Splitting primitives (all indices are char indices)
// ---------------------------------------------------------------------------

/// Sliding-window ranges over `chars`. Every index in `0..chars.len()` is
/// covered by at least one range; consecutive ranges overlap by up to
/// `overlap` chars; each range has at most `chunk_size` chars.
fn fixed_ranges(chars: &[char], chunk_size: usize, overlap: usize) -> Vec<(usize, usize)> {
    let n = chars.len();
    let mut ranges = Vec::new();
    let mut start = 0;
    while start < n {
        if n - start <= chunk_size {
            ranges.push((start, n));
            break;
        }
        let end = start + chunk_size;
        // Cut on whitespace, but never so early that the next window would not advance.
        let lower = (start + (chunk_size / 2).max(overlap + 1)).min(end);
        let cut = (lower..=end)
            .rev()
            .find(|&i| i > start && chars[i - 1].is_whitespace())
            .unwrap_or(end);
        ranges.push((start, cut));
        start = cut - overlap;
    }
    ranges
}

/// Split text into sentences: terminators `.`, `!`, `?` followed by whitespace
/// (or end of text) end a sentence, as does any newline. Sentences are trimmed
/// and empty ones dropped.
fn split_sentences(text: &str) -> Vec<String> {
    let chars: Vec<char> = text.chars().collect();
    let mut out = Vec::new();
    let mut current = String::new();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c == '\n' {
            push_unit(&mut out, &mut current);
        } else {
            current.push(c);
            if matches!(c, '.' | '!' | '?') {
                let next_is_terminator = chars
                    .get(i + 1)
                    .is_some_and(|n| matches!(n, '.' | '!' | '?'));
                let ends = chars.get(i + 1).is_none_or(|n| n.is_whitespace());
                if !next_is_terminator && ends {
                    push_unit(&mut out, &mut current);
                }
            }
        }
        i += 1;
    }
    push_unit(&mut out, &mut current);
    out
}

/// Split text into paragraphs on blank (whitespace-only) lines.
fn split_paragraphs(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();
    for line in text.lines() {
        if line.trim().is_empty() {
            push_unit(&mut out, &mut current);
        } else {
            if !current.is_empty() {
                current.push('\n');
            }
            current.push_str(line);
        }
    }
    push_unit(&mut out, &mut current);
    out
}

fn push_unit(out: &mut Vec<String>, current: &mut String) {
    let trimmed = current.trim();
    if !trimmed.is_empty() {
        out.push(trimmed.to_owned());
    }
    current.clear();
}

/// Hard-split any unit longer than `chunk_size` (whitespace-aware, no overlap).
fn cap_units(units: Vec<String>, chunk_size: usize) -> Vec<String> {
    let mut out = Vec::with_capacity(units.len());
    for unit in units {
        let chars: Vec<char> = unit.chars().collect();
        if chars.len() <= chunk_size {
            out.push(unit);
            continue;
        }
        for (s, e) in fixed_ranges(&chars, chunk_size, 0) {
            let piece: String = chars[s..e].iter().collect();
            let piece = piece.trim();
            if !piece.is_empty() {
                out.push(piece.to_owned());
            }
        }
    }
    out
}

/// A packed chunk: its text plus how many leading chars came from the overlap
/// with the previous chunk (so merging never duplicates text).
#[derive(Debug, Clone)]
struct Packed {
    text: String,
    overlap_len: usize,
}

/// Trailing `overlap` chars of `text`, advanced to the next word boundary so the
/// prefix never starts mid-word.
fn tail_overlap(text: &str, overlap: usize) -> String {
    if overlap == 0 {
        return String::new();
    }
    let chars: Vec<char> = text.chars().collect();
    if chars.len() <= overlap {
        return text.to_owned();
    }
    let start = chars.len() - overlap;
    let tail = &chars[start..];
    // If we landed inside a word, skip to the next whitespace.
    let adjusted = if chars[start - 1].is_whitespace() {
        tail
    } else {
        match tail.iter().position(|c| c.is_whitespace()) {
            Some(ws) => &tail[ws..],
            None => &[],
        }
    };
    adjusted.iter().collect::<String>().trim_start().to_owned()
}

/// Greedily pack units (each ≤ `chunk_size` chars) into chunks of at most
/// `chunk_size` chars, joined by `sep`, seeding each new chunk with the
/// trailing overlap of the previous one.
///
/// Each chunk's text is charged to `budget` before it is started.
fn pack_units(
    units: &[String],
    sep: &str,
    chunk_size: usize,
    overlap: usize,
    budget: &mut DecodeBudget,
) -> Result<Vec<Packed>, PluginError> {
    let sep_len = sep.chars().count();
    let mut chunks: Vec<Packed> = Vec::new();
    let mut cur = String::new();
    let mut cur_len = 0usize;
    let mut cur_overlap = 0usize;
    let mut cur_units = 0usize;

    for unit in units {
        let unit_len = unit.chars().count();
        budget.add_bytes((sep.len() + unit.len()) as u64)?;
        let joined_len = if cur.is_empty() {
            unit_len
        } else {
            cur_len + sep_len + unit_len
        };
        if cur_units > 0 && joined_len > chunk_size {
            chunks.push(Packed {
                text: std::mem::take(&mut cur),
                overlap_len: cur_overlap,
            });
            // Seed the next chunk with the previous tail, shrunk so the unit still fits.
            let last = &chunks[chunks.len() - 1].text;
            let mut prefix = tail_overlap(last, overlap);
            let mut prefix_len = prefix.chars().count();
            let room = chunk_size.saturating_sub(unit_len + sep_len);
            if prefix_len > room {
                prefix = tail_overlap(&prefix, room);
                prefix_len = prefix.chars().count();
            }
            budget.add_bytes(prefix.len() as u64)?;
            cur_overlap = prefix_len;
            cur_len = prefix_len;
            cur = prefix;
            cur_units = 0;
        }
        if !cur.is_empty() {
            cur.push_str(sep);
            cur_len += sep_len;
        }
        cur.push_str(unit);
        cur_len += unit_len;
        cur_units += 1;
    }
    if cur_units > 0 {
        chunks.push(Packed {
            text: cur,
            overlap_len: cur_overlap,
        });
    }
    Ok(chunks)
}

/// Merge a trailing chunk shorter than `min_chunk_size` into the previous one.
fn merge_short_tail(mut chunks: Vec<Packed>, sep: &str, min_chunk_size: usize) -> Vec<String> {
    if chunks.len() >= 2 {
        let last_len = chunks[chunks.len() - 1].text.chars().count();
        if last_len < min_chunk_size
            && let Some(last) = chunks.pop()
            && let Some(prev) = chunks.last_mut()
        {
            let fresh: String = last.text.chars().skip(last.overlap_len).collect();
            let fresh = fresh.trim_start();
            if !fresh.is_empty() {
                prev.text.push_str(sep);
                prev.text.push_str(fresh);
            }
        }
    }
    chunks.into_iter().map(|p| p.text).collect()
}

/// Chunk `content` according to `cfg`, charging the text of the chunks to `budget`.
fn chunk_text(
    content: &str,
    cfg: &Config,
    budget: &mut DecodeBudget,
) -> Result<Vec<String>, PluginError> {
    let trimmed = content.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    if trimmed.chars().count() <= cfg.chunk_size {
        budget.add_bytes(trimmed.len() as u64)?;
        return Ok(vec![trimmed.to_owned()]);
    }
    let chunks = match cfg.strategy {
        Strategy::Fixed => {
            let chars: Vec<char> = trimmed.chars().collect();
            let mut ranges = fixed_ranges(&chars, cfg.chunk_size, cfg.overlap);
            if ranges.len() >= 2 {
                let (ls, le) = ranges[ranges.len() - 1];
                if le - ls < cfg.min_chunk_size {
                    ranges.pop();
                    if let Some(prev) = ranges.last_mut() {
                        prev.1 = le;
                    }
                }
            }
            let mut chunks = Vec::new();
            for (s, e) in ranges {
                let piece = &chars[s..e];
                budget.add_bytes(piece.iter().map(|c| c.len_utf8() as u64).sum())?;
                let text = piece.iter().collect::<String>().trim().to_owned();
                if !text.is_empty() {
                    chunks.push(text);
                }
            }
            chunks
        }
        Strategy::Sentence => {
            let units = cap_units(split_sentences(trimmed), cfg.chunk_size);
            merge_short_tail(
                pack_units(&units, " ", cfg.chunk_size, cfg.overlap, budget)?,
                " ",
                cfg.min_chunk_size,
            )
        }
        Strategy::Paragraph => {
            let units = cap_units(split_paragraphs(trimmed), cfg.chunk_size);
            merge_short_tail(
                pack_units(&units, "\n\n", cfg.chunk_size, cfg.overlap, budget)?,
                "\n\n",
                cfg.min_chunk_size,
            )
        }
    };
    Ok(chunks)
}

/// Looks for texts in a document's content, in linear time overall.
///
/// Fields come in the order their texts were joined into the content, so each search
/// starts where the last one ended, and only a text that is not ahead costs a full read.
/// After [`MAX_CONTENT_READS`] of them the rest is reported as missing.
struct Finder<'a> {
    content: &'a str,
    from: usize,
    /// Bytes that may still be read.
    left: usize,
}

impl<'a> Finder<'a> {
    fn new(content: &'a str) -> Self {
        Self {
            content,
            from: 0,
            left: content.len().saturating_mul(MAX_CONTENT_READS),
        }
    }

    fn holds(&mut self, text: &str) -> bool {
        let text = text.trim();
        self.find_from(self.from, text) || self.find_from(0, text)
    }

    fn find_from(&mut self, from: usize, text: &str) -> bool {
        if self.left == 0 {
            return false;
        }
        let end = self.content[from..]
            .find(text)
            .map(|at| from + at + text.len());
        self.left = self
            .left
            .saturating_sub(end.unwrap_or(self.content.len()) - from);
        self.from = end.unwrap_or(self.from);
        end.is_some()
    }
}

/// What a document takes, counted two ways.
#[derive(Debug, Clone, Copy, Default)]
struct Size {
    /// In the unit of the [`DecodeBudget`], which draws it twice from the worker's
    /// memory: the decoded size a parser counts, or half of `memory` when that is more.
    weight: u64,
    /// As the allocator hands it out.
    memory: u64,
}

impl Size {
    fn of(doc: &Document) -> Self {
        let memory = document_size(doc);
        let texts = [Some(&doc.id), Some(&doc.content), doc.title.as_ref()];
        let texts: usize = texts.into_iter().flatten().map(String::len).sum();
        let fields = doc.fields.iter().map(entry_size).sum::<u64>();
        let extra = doc.meta.extra.iter().map(entry_size).sum::<u64>();
        Self {
            weight: (texts as u64 + fields + extra).max(memory / 2),
            memory,
        }
    }

    fn add(&mut self, other: Self) {
        self.weight = self.weight.saturating_add(other.weight);
        self.memory = self.memory.saturating_add(other.memory);
    }
}

fn entry_size((key, value): (&String, &Value)) -> u64 {
    std::mem::size_of::<String>() as u64 + key.len() as u64 + decoded_size(value)
}

/// Whether `value` is a text longer than a chunk.
fn is_long(value: &Value, cfg: &Config) -> bool {
    value
        .as_str()
        .is_some_and(|s| s.chars().nth(cfg.chunk_size).is_some())
}

/// Bytes of the long texts among `fields`, whether they are a field of their own or an
/// item of an array.
fn long_bytes(fields: &Map<String, Value>, cfg: &Config) -> u64 {
    fields
        .values()
        .flat_map(|v| v.as_array().map_or(std::slice::from_ref(v), Vec::as_slice))
        .filter(|v| is_long(v, cfg))
        .filter_map(Value::as_str)
        .map(|s| s.len() as u64)
        .sum()
}

/// Remove from `fields` the long texts that `content` holds; returns how many.
fn leave_out_held(fields: &mut Map<String, Value>, content: &str, cfg: &Config) -> usize {
    let mut finder = Finder::new(content);
    let mut left_out = 0_usize;
    let mut keep = |v: &Value| {
        let held = is_long(v, cfg) && v.as_str().is_some_and(|s| finder.holds(s));
        left_out += usize::from(held);
        !held
    };
    fields.retain(|_, value| match value {
        Value::Array(items) => {
            let was_empty = items.is_empty();
            items.retain(&mut keep);
            was_empty || !items.is_empty()
        }
        _ => keep(value),
    });
    left_out
}

/// The chunks one document is to become. The document itself is then what each of them
/// starts from: it has everything but their text and index.
struct Cut {
    /// Texts of the chunks; `None` when the document's own content is the only one.
    texts: Option<Vec<String>>,
    /// The content the texts were cut from.
    content: String,
    /// What the document took before it was cut.
    before: Size,
}

impl Cut {
    /// Cut `doc`, whose content is not blank. The texts are charged to `budget`.
    fn new(
        doc: &mut Document,
        cfg: &Config,
        budget: &mut DecodeBudget,
    ) -> Result<Self, PluginError> {
        let before = Size::of(doc);
        let trimmed = doc.content.trim();
        let (texts, content) = if trimmed.chars().nth(cfg.chunk_size).is_none() {
            if trimmed.len() < doc.content.len() {
                doc.content = trimmed.to_owned();
            }
            (None, String::new())
        } else {
            let texts = chunk_text(trimmed, cfg, budget)?;
            (Some(texts), std::mem::take(&mut doc.content))
        };
        if !cfg.keep_parent_fields {
            *doc = Document {
                id: std::mem::take(&mut doc.id),
                content: std::mem::take(&mut doc.content),
                ..Document::default()
            };
        }
        doc.meta.chunk_index = Some(0);
        doc.meta.chunk_total = Some(texts.as_ref().map_or(1, Vec::len));
        doc.meta.parent_id = Some(doc.id.clone());
        Ok(Self {
            texts,
            content,
            before,
        })
    }

    /// Number of chunks.
    fn len(&self) -> usize {
        self.texts.as_ref().map_or(1, Vec::len)
    }

    /// What the chunks take beside their texts and beyond what the document did: they
    /// take its place.
    fn growth(&self, doc: &Document) -> Size {
        let one = Size::of(doc);
        let chunks = self.len() as u64;
        Size {
            weight: (one.weight.saturating_mul(chunks)).saturating_sub(self.before.weight),
            memory: (one.memory.saturating_mul(chunks)).saturating_sub(self.before.memory),
        }
    }
}

/// Fail unless the chunks may take `more` than what `budget` has counted, next to the
/// `input` bytes the documents came with.
///
/// The limit is what the chunks add to the documents, which the previous step was allowed
/// to make; both together stay within the memory a step at its limit takes. Documents of
/// one chunk each, which add next to nothing, always pass.
fn check_room(
    budget: &DecodeBudget,
    limits: DecodeLimits,
    input: u64,
    more: Size,
) -> Result<(), PluginError> {
    budget.check_bytes(more.weight)?;
    let max = limits.max_decoded_bytes;
    let most = max.saturating_mul(2).max(input.saturating_add(max / 8));
    if input
        .saturating_add(budget.bytes())
        .saturating_add(more.memory)
        > most
    {
        return budget.check_bytes(u64::MAX);
    }
    Ok(())
}

/// Turn `docs` into their chunks, in place: the list and the last copy of each document
/// are reused, so rows of one chunk each take no more than they did.
fn build_chunks(
    ctx: &ActivityContext,
    mut docs: Vec<Document>,
    cuts: Vec<Cut>,
) -> Result<Vec<Document>, PluginError> {
    let total = cuts.iter().map(Cut::len).sum::<usize>();
    docs.reserve_exact(total.saturating_sub(docs.len()));
    docs.resize_with(total, Document::default);
    // From the end, so that no chunk lands on a document still to come.
    let mut free = total;
    for (i, cut) in cuts.into_iter().enumerate().rev() {
        ctx.check_cancelled()?;
        if i > 0 && i.is_multiple_of(HEARTBEAT_EVERY) {
            ctx.heartbeat(format!("{NAME}: {} of {total} chunks", total - free));
        }
        let mut doc = std::mem::take(&mut docs[i]);
        let id = doc.id.clone();
        let texts = match cut.texts {
            Some(texts) => texts,
            None => vec![std::mem::take(&mut doc.content)],
        };
        for (index, text) in texts.into_iter().enumerate().rev() {
            let mut chunk = match index {
                0 => std::mem::take(&mut doc),
                _ => doc.clone(),
            };
            chunk.id = suffixed_id(&id, &format!("_{index}"));
            chunk.content = text;
            chunk.meta.chunk_index = Some(index);
            free -= 1;
            docs[free] = chunk;
        }
    }
    Ok(docs)
}

/// Chunk every document of `input`. CPU-bound, and may wait for memory: runs inside
/// [`run_blocking`].
fn chunk_input(
    ctx: &ActivityContext,
    input: PluginInput,
    cfg: &Config,
    limits: DecodeLimits,
) -> Result<Vec<Document>, PluginError> {
    // Raw text (`builtin.text` sends `text/plain` straight to the chunker) becomes a
    // single document before chunking; everything else must already be documents.
    let mut docs = match input {
        PluginInput::Bytes(blob) => vec![document_from_text(blob)?],
        other => other.into_documents()?,
    };
    docs.retain(|d| !d.content.trim().is_empty());
    let input = docs.iter().map(document_size).sum();
    let mut budget = DecodeBudget::new(limits, NAME).with_memory(ctx.memory().clone());

    let mut cuts = Vec::with_capacity(docs.len());
    let mut growth = Size::default();
    let mut left_out = 0;
    let count = docs.len();
    for (i, doc) in docs.iter_mut().enumerate() {
        ctx.check_cancelled()?;
        if i > 0 && i.is_multiple_of(HEARTBEAT_EVERY) {
            ctx.heartbeat(format!("{NAME}: {i}/{count} documents"));
        }
        let scratch = doc.content.len() as u64 * SCRATCH_PER_BYTE;
        ctx.memory().grow_blocking(scratch)?;
        let cut = Cut::new(doc, cfg, &mut budget)?;
        ctx.memory().shrink(scratch);
        check_room(&budget, limits, input, Size::default())?;
        let copied = long_bytes(&doc.fields, cfg).saturating_mul(cut.len() as u64);
        if copied > MAX_COPIED_TEXT {
            left_out += leave_out_held(&mut doc.fields, &cut.content, cfg);
        }
        growth.add(cut.growth(doc));
        cuts.push(cut);
    }

    // Many documents that each pass can still be too much together. Then all of them leave
    // their long texts out, so that a batch does not come out half with and half without.
    if check_room(&budget, limits, input, growth).is_err() {
        growth = Size::default();
        for (doc, cut) in docs.iter_mut().zip(&cuts) {
            ctx.check_cancelled()?;
            if cut.texts.is_some() {
                left_out += leave_out_held(&mut doc.fields, &cut.content, cfg);
            }
            growth.add(cut.growth(doc));
        }
        check_room(&budget, limits, input, growth).map_err(|e| explain(e, &docs))?;
    }
    if left_out > 0 {
        tracing::info!(
            plugin = NAME,
            left_out,
            documents = count,
            "left long texts that the content repeats out of the chunks"
        );
    }
    budget.add_bytes(growth.weight)?;
    build_chunks(ctx, docs, cuts)
}

/// Say what to change when the copies on the chunks pass the size limit: splitting the
/// file, which the budget's own message suggests, does not help when one record's fields
/// are what is multiplied.
fn explain(err: PluginError, docs: &[Document]) -> PluginError {
    match err {
        PluginError::InvalidInput(m) if docs.iter().any(|d| !d.fields.is_empty()) => {
            PluginError::InvalidInput(format!(
                "{m}. Every chunk carries a copy of its document's title, fields and \
                 metadata: drop the large fields before the chunker, or set \
                 `keep_parent_fields: false`"
            ))
        }
        other => other,
    }
}

/// Turn a raw UTF-8 text blob into a single document to chunk.
///
/// Non-UTF-8 input is rejected rather than silently mangled: a binary file reaching
/// the chunker means the pipeline is missing an extractor step.
fn document_from_text(mut blob: Blob) -> Result<Document, PluginError> {
    // `id_stem("")` is a fresh UUID when the blob has neither a filename nor an origin.
    let id = blob.id_stem("");
    let content = String::from_utf8(std::mem::take(&mut blob.data)).map_err(|_| {
        PluginError::InvalidInput(
            "chunker received bytes that are not valid UTF-8 text; add an extractor step \
             (pdf_extractor, docx_extractor, ...) before the chunker"
                .to_string(),
        )
    })?;
    let mut doc = Document::with_id(id, content);
    doc.meta.source = blob.filename.clone();
    doc.meta.filename = blob.filename;
    doc.meta.mime = Some(blob.mime);
    Ok(doc)
}

#[async_trait]
impl Plugin for ChunkerPlugin {
    fn manifest(&self) -> PluginManifest {
        PluginManifest::new(NAME, env!("CARGO_PKG_VERSION"))
            .description(
                "Splits document content into overlapping chunks (sentence, fixed or paragraph \
                 strategy) sized in characters; sets chunk_index/chunk_total/parent_id metadata.",
            )
            .accepts([InputKind::Documents, InputKind::Many, InputKind::Bytes])
            .produces(OutputKind::Documents)
            .config_schema(serde_json::json!({
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "strategy": {
                        "type": "string",
                        "enum": ["sentence", "fixed", "paragraph"],
                        "default": "sentence",
                        "description": "How to find chunk boundaries."
                    },
                    "chunk_size": {
                        "type": "integer",
                        "minimum": 1,
                        "default": 512,
                        "description": "Maximum chunk length in characters."
                    },
                    "overlap": {
                        "type": "integer",
                        "minimum": 0,
                        "default": 64,
                        "description": "Characters repeated from the end of the previous chunk. Must be smaller than chunk_size."
                    },
                    "min_chunk_size": {
                        "type": "integer",
                        "minimum": 0,
                        "default": 32,
                        "description": "A trailing fragment shorter than this is merged into the previous chunk."
                    },
                    "keep_parent_fields": {
                        "type": "boolean",
                        "default": true,
                        "description": "Copy the parent's title, fields and meta onto every chunk."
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
        let limits = self.limits;
        let ctx = ctx.clone();
        let out = run_blocking(move || chunk_input(&ctx, input, &cfg, limits)).await??;
        Ok(PluginOutput::Documents(out))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::HashMap;

    fn cfg(v: Value) -> Config {
        Config::parse(v).unwrap()
    }

    fn doc(id: &str, content: &str) -> Document {
        Document::with_id(id, content)
    }

    fn chunks_of(content: &str, cfg: &Config) -> Vec<String> {
        let mut budget = DecodeBudget::new(DecodeLimits::default(), NAME);
        chunk_text(content, cfg, &mut budget).unwrap()
    }

    fn small_limits(max_decoded_bytes: u64) -> DecodeLimits {
        DecodeLimits {
            max_decoded_bytes,
            ..DecodeLimits::default()
        }
    }

    async fn run_limited(
        docs: Vec<Document>,
        config: Value,
        max_decoded_bytes: u64,
    ) -> Result<Vec<Document>, PluginError> {
        ChunkerPlugin::with_limits(small_limits(max_decoded_bytes))
            .execute(
                &ActivityContext::noop(),
                PluginInput::Documents(docs),
                config,
            )
            .await?
            .into_documents()
    }

    /// What `json_flattener` hands over for `{"title": …, "body": <len bytes of text>}`:
    /// every text is a field, and the content is all of them joined.
    fn record(len: usize) -> Document {
        let body = "One sentence here. ".repeat(len / 19 + 1)[..len].to_owned();
        let mut parent = doc("p", &format!("{body} A title"));
        parent.fields.insert("body".into(), json!(body));
        parent.fields.insert("title".into(), json!("A title"));
        parent.fields.insert("year".into(), json!(2024));
        parent
    }

    #[tokio::test]
    async fn chunks_of_ordinary_records_keep_every_field() {
        for len in [1_200, 50_000] {
            let mut alone = record(len);
            alone.content = alone.fields["body"].as_str().unwrap().to_owned();
            for parent in [record(len), alone] {
                let fields = parent.fields.clone();
                let out = run(vec![parent], json!({})).await;
                assert!(out.len() >= 3, "{}", out.len());
                assert!(out.iter().all(|c| c.fields == fields), "{len}");
            }
        }
    }

    /// 1 MB of text makes 2,400 chunks: a copy in each would take 2.4 GB.
    #[tokio::test]
    async fn long_texts_the_content_holds_are_left_out_of_the_chunks_of_a_large_record() {
        for len in [100_000, 1_000_000] {
            let mut parent = record(len);
            parent.fields.insert("note".into(), json!("n".repeat(600)));
            let out = run_limited(vec![parent], json!({}), 16 * 1024 * 1024)
                .await
                .unwrap();
            assert!(out.len() > 200, "{}", out.len());
            for c in &out {
                assert!(!c.fields.contains_key("body"));
                assert_eq!(c.fields["title"], json!("A title"));
                assert_eq!(c.fields["year"], json!(2024));
                assert_eq!(
                    c.fields["note"].as_str().map(str::len),
                    Some(600),
                    "a text the content does not hold is kept"
                );
            }
        }
    }

    #[tokio::test]
    async fn long_array_items_the_content_holds_are_left_out_too() {
        let paragraphs: Vec<String> = (0..500)
            .map(|i| format!("Paragraph {i}. {}", "Some more words. ".repeat(40)))
            .collect();
        let mut parent = doc("p", &paragraphs.join(" "));
        let mut mixed: Vec<Value> = paragraphs.iter().map(|p| json!(p)).collect();
        mixed.extend([json!("short"), json!(7)]);
        parent.fields.insert("a".into(), json!(paragraphs));
        parent.fields.insert("b".into(), json!(mixed));
        parent.fields.insert("empty".into(), json!([]));
        let out = run_limited(vec![parent], json!({}), 16 * 1024 * 1024)
            .await
            .unwrap();
        assert!(out.len() > 500, "{}", out.len());
        for c in &out {
            assert_eq!(
                Value::Object(c.fields.clone()),
                json!({"b": ["short", 7], "empty": []})
            );
        }
    }

    #[test]
    fn looking_for_texts_reads_the_content_a_bounded_number_of_times() {
        let words: Vec<String> = (0..5_000).map(|i| format!("word{i:04}")).collect();
        let content = words.join(" ");
        let all = content.len() * MAX_CONTENT_READS;

        let mut finder = Finder::new(&content);
        assert!(words.iter().all(|w| finder.holds(w)));
        assert!(all - finder.left <= content.len(), "in order: one read");

        // Out of order, and with blanks around.
        assert!(finder.holds(" word0001\n"));
        assert!(finder.holds("word4999"));

        for _ in 0..MAX_CONTENT_READS {
            assert!(!finder.holds("absent"));
        }
        assert_eq!(finder.left, 0);
        assert!(!finder.holds("word0001"), "gives up rather than read on");
    }

    #[tokio::test]
    async fn a_document_that_fits_one_chunk_keeps_the_field_its_content_comes_from() {
        let mut parent = doc("p", "Bob");
        parent.fields.insert("name".into(), json!("Bob"));
        let out = run(vec![parent], json!({})).await;
        assert_eq!(out[0].fields["name"], json!("Bob"));
    }

    #[tokio::test]
    async fn copies_of_a_large_field_are_refused_past_the_size_limit() {
        let mut parent = doc("p", &"One sentence here. ".repeat(3_000));
        parent
            .fields
            .insert("description".into(), json!("d".repeat(100_000)));
        let err = run_limited(vec![parent.clone()], json!({}), 1024 * 1024)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, PluginError::InvalidInput(m)
                if m.contains("PARSER_MAX_DECODED_MB") && m.contains("keep_parent_fields")),
            "{err:?}"
        );
        // The advice in the message works.
        let out = run_limited(
            vec![parent],
            json!({"keep_parent_fields": false}),
            1024 * 1024,
        )
        .await
        .unwrap();
        assert!(out.len() > 100);
    }

    /// A batch of records, each small enough to keep its body in every chunk, whose chunks
    /// are too much together.
    #[tokio::test]
    async fn chunks_of_a_large_batch_leave_out_the_long_texts_the_content_holds() {
        // 52 articles of 80 KB made 780 MB of copies with the default limits.
        for (count, len, max) in [
            (52, 80_000, DecodeLimits::default().max_decoded_bytes),
            (40, 10_000, 4 * 1024 * 1024),
        ] {
            let mut docs: Vec<_> = (0..count).map(|_| record(len)).collect();
            docs.push(doc("short", "Fits one chunk."));
            let out = run_limited(docs.clone(), json!({}), max).await.unwrap();
            assert!(out.len() > count * len / 500, "{}", out.len());
            for c in &out[..out.len() - 1] {
                let fields: Vec<_> = c.fields.keys().collect();
                assert_eq!(fields, ["title", "year"]);
            }
            assert_eq!(out[out.len() - 1].id, "short_0");
            assert_eq!(out, run_limited(docs, json!({}), max).await.unwrap());
        }
    }

    /// What a parser was allowed to make, the chunker takes: chunks replace the rows.
    #[tokio::test]
    async fn rows_of_one_chunk_each_are_never_refused() {
        let rows: Vec<_> = (0..5_000)
            .map(|i| {
                let mut row = doc(&format!("r{i}"), &format!("{i} product {i} shoes"));
                for (key, value) in [("id", i), ("name", i), ("price", i), ("brand", i)] {
                    row.fields.insert(key.into(), json!(format!("{value}")));
                }
                row
            })
            .collect();
        let made: u64 = rows.iter().map(|r| Size::of(r).weight).sum();
        let out = run_limited(rows.clone(), json!({}), made).await.unwrap();
        assert_eq!(out.len(), rows.len());
        for (i, (chunk, row)) in out.iter().zip(&rows).enumerate() {
            assert_eq!(chunk.id, format!("r{i}_0"));
            assert_eq!((&chunk.content, &chunk.fields), (&row.content, &row.fields));
            assert_eq!(chunk.meta.parent_id.as_ref(), Some(&row.id));
        }
    }

    /// The chunks are written over the documents they come from.
    #[tokio::test]
    async fn chunks_come_in_the_order_of_their_documents() {
        let long = "One sentence here. ".repeat(100);
        let docs = [
            ("a", "x"),
            ("b", " "),
            ("c", &long),
            ("d", ""),
            ("e", &long),
            ("f", " y "),
        ];
        let out = run(docs.map(|(id, text)| doc(id, text)).to_vec(), json!({})).await;
        let ids: Vec<_> = out.iter().map(|c| c.id.as_str()).collect();
        let of = |id: &str| (0..5).map(|i| format!("{id}_{i}")).collect::<Vec<_>>();
        let expected = [
            vec!["a_0".to_owned()],
            of("c"),
            of("e"),
            vec!["f_0".to_owned()],
        ];
        assert_eq!(ids, expected.concat());
        assert_eq!(
            (out[0].content.as_str(), out[11].content.as_str()),
            ("x", "y")
        );
    }

    /// Windows that advance by one character repeat the text `chunk_size` times over.
    #[tokio::test]
    async fn an_overlap_close_to_the_chunk_size_is_refused_past_the_size_limit() {
        for strategy in ["fixed", "sentence", "paragraph"] {
            let err = run_limited(
                vec![doc("p", &"a\n\n".repeat(20_000))],
                json!({"strategy": strategy, "chunk_size": 5_000, "overlap": 4_999}),
                1024 * 1024,
            )
            .await
            .unwrap_err();
            assert!(
                matches!(err, PluginError::InvalidInput(_)),
                "{strategy}: {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn chunks_draw_on_the_worker_memory_pool() {
        use meili_ingest_plugin_sdk::memory::MemoryPool;
        let pool = MemoryPool::new(64 * 1024 * 1024);
        let ctx = ActivityContext::noop().with_memory(pool.lease(Default::default()));
        ChunkerPlugin::new()
            .execute(
                &ctx,
                PluginInput::Documents(vec![doc("p", &"One sentence here. ".repeat(3_000))]),
                json!({}),
            )
            .await
            .unwrap();
        assert!(pool.used() > 0);
    }

    async fn run(docs: Vec<Document>, config: Value) -> Vec<Document> {
        match ChunkerPlugin::new()
            .execute(
                &ActivityContext::noop(),
                PluginInput::Documents(docs),
                config,
            )
            .await
            .unwrap()
        {
            PluginOutput::Documents(d) => d,
            other => panic!("expected documents, got {other:?}"),
        }
    }

    /// Deterministic pseudo-random text mixing ASCII words, accents, emoji and punctuation.
    fn synth_text(seed: u64, words: usize) -> String {
        let vocab = [
            "lorem",
            "ipsum",
            "café",
            "naïve",
            "😀",
            "🚀🌍",
            "Zürich",
            "dolor",
            "sit",
            "amet",
            "über",
            "日本語",
            "consectetur",
            "élève",
        ];
        let mut x = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let mut out = String::new();
        for i in 0..words {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let w = vocab[(x >> 33) as usize % vocab.len()];
            out.push_str(w);
            match (x >> 20) % 11 {
                0 => out.push_str(". "),
                1 => out.push_str("! "),
                2 => out.push_str("?\n"),
                3 if i % 7 == 0 => out.push_str("\n\n"),
                _ => out.push(' '),
            }
        }
        out
    }

    fn non_ws_counts(s: &str) -> HashMap<char, usize> {
        let mut m = HashMap::new();
        for c in s.chars().filter(|c| !c.is_whitespace()) {
            *m.entry(c).or_insert(0) += 1;
        }
        m
    }

    fn assert_contiguous(chunks: &[Document], parent: &str) {
        for (i, c) in chunks.iter().enumerate() {
            assert_eq!(c.meta.chunk_index, Some(i));
            assert_eq!(c.meta.chunk_total, Some(chunks.len()));
            assert_eq!(c.meta.parent_id.as_deref(), Some(parent));
            assert_eq!(c.id, format!("{parent}_{i}"));
        }
    }

    #[test]
    fn manifest_is_correct() {
        let m = ChunkerPlugin::new().manifest();
        assert_eq!(m.name, NAME);
        assert_eq!(
            m.accepts,
            vec![InputKind::Documents, InputKind::Many, InputKind::Bytes]
        );
        assert_eq!(m.produces, OutputKind::Documents);
        let props = m.config_schema["properties"].as_object().unwrap();
        for key in [
            "strategy",
            "chunk_size",
            "overlap",
            "min_chunk_size",
            "keep_parent_fields",
        ] {
            assert!(props.contains_key(key), "schema missing {key}");
        }
    }

    #[test]
    fn invalid_config_is_rejected() {
        assert!(matches!(
            Config::parse(json!({"chunk_size": 10, "overlap": 10})),
            Err(PluginError::InvalidConfig(_))
        ));
        assert!(matches!(
            Config::parse(json!({"chunk_size": 0})),
            Err(PluginError::InvalidConfig(_))
        ));
        assert!(matches!(
            Config::parse(json!({"strategy": "words"})),
            Err(PluginError::InvalidConfig(_))
        ));
        assert!(matches!(
            Config::parse(json!({"nope": 1})),
            Err(PluginError::InvalidConfig(_))
        ));
        let d = Config::parse(Value::Null).unwrap();
        assert_eq!((d.chunk_size, d.overlap, d.min_chunk_size), (512, 64, 32));
        assert_eq!(d.strategy, Strategy::Sentence);
        assert!(d.keep_parent_fields);
    }

    #[tokio::test]
    async fn short_document_is_one_chunk_and_empty_is_none() {
        let mut parent = doc("p", "Short text.");
        parent.title = Some("T".into());
        parent.fields.insert("k".into(), json!(1));
        parent.meta.page = Some(4);
        let out = run(vec![parent, doc("e", "   \n ")], json!({})).await;
        assert_eq!(out.len(), 1);
        let c = &out[0];
        assert_eq!(c.id, "p_0");
        assert_eq!(c.content, "Short text.");
        assert_eq!(c.meta.chunk_index, Some(0));
        assert_eq!(c.meta.chunk_total, Some(1));
        assert_eq!(c.meta.parent_id.as_deref(), Some("p"));
        assert_eq!(c.meta.page, Some(4), "parent meta is kept");
        assert_eq!(c.title.as_deref(), Some("T"));
        assert_eq!(c.fields["k"], json!(1));
    }

    #[tokio::test]
    async fn chunk_ids_of_a_long_parent_id_fit_and_stay_distinct() {
        let parent_id = "p".repeat(511);
        let text = "One sentence here. ".repeat(40);
        let out = run(
            vec![doc(&parent_id, &text)],
            json!({"chunk_size": 50, "overlap": 0, "min_chunk_size": 1}),
        )
        .await;
        assert!(out.len() >= 2, "{}", out.len());
        let ids: std::collections::BTreeSet<&str> = out.iter().map(|c| c.id.as_str()).collect();
        assert_eq!(ids.len(), out.len(), "chunk ids collide");
        for (i, c) in out.iter().enumerate() {
            assert!(c.id.len() <= 511, "{} bytes", c.id.len());
            assert!(c.id.ends_with(&format!("_{i}")), "{}", c.id);
            assert_eq!(c.meta.parent_id.as_deref(), Some(parent_id.as_str()));
        }
    }

    #[tokio::test]
    async fn keep_parent_fields_false_drops_parent_data() {
        let mut parent = doc("p", "Short text.");
        parent.title = Some("T".into());
        parent.fields.insert("k".into(), json!(1));
        parent.meta.page = Some(4);
        let out = run(vec![parent], json!({"keep_parent_fields": false})).await;
        assert!(out[0].title.is_none());
        assert!(out[0].fields.is_empty());
        assert_eq!(out[0].meta.page, None);
        assert_eq!(out[0].meta.parent_id.as_deref(), Some("p"));
    }

    #[test]
    fn fixed_strategy_covers_every_char_and_respects_size() {
        for seed in 0..40u64 {
            for (size, overlap) in [(50usize, 10usize), (17, 0), (100, 60), (7, 3), (1, 0)] {
                let text = synth_text(seed, 40 + (seed as usize % 50));
                let c = cfg(
                    json!({"strategy": "fixed", "chunk_size": size, "overlap": overlap, "min_chunk_size": 5}),
                );
                let chunks = chunks_of(&text, &c);
                assert!(!chunks.is_empty());
                let tolerance = c.min_chunk_size;
                for ch in &chunks {
                    let len = ch.chars().count();
                    assert!(
                        len <= size + tolerance,
                        "chunk of {len} chars > {size}+{tolerance}: {ch:?}"
                    );
                    assert!(!ch.is_empty());
                }
                let mut got: HashMap<char, usize> = HashMap::new();
                for ch in &chunks {
                    for (k, v) in non_ws_counts(ch) {
                        *got.entry(k).or_insert(0) += v;
                    }
                }
                for (k, v) in non_ws_counts(&text) {
                    assert!(
                        got.get(&k).copied().unwrap_or(0) >= v,
                        "char {k:?} lost (seed {seed}, size {size})"
                    );
                }
                // Chunks appear in order: each chunk is a substring of the original.
                for ch in &chunks {
                    assert!(
                        text.contains(ch.as_str()),
                        "chunk is not a substring: {ch:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn fixed_overlap_repeats_tail_of_previous_chunk() {
        let text: String = (0..30).map(|i| format!("w{i} ")).collect();
        let c =
            cfg(json!({"strategy": "fixed", "chunk_size": 40, "overlap": 10, "min_chunk_size": 4}));
        let chunks = chunks_of(&text, &c);
        assert!(chunks.len() >= 3);
        for pair in chunks.windows(2) {
            // Some suffix (up to `overlap` chars) of the previous chunk must start the next chunk.
            let overlap_found = (1..=10).any(|n| {
                let suffix: String = pair[0]
                    .chars()
                    .rev()
                    .take(n)
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev()
                    .collect();
                !suffix.trim().is_empty() && pair[1].starts_with(suffix.trim())
            });
            assert!(
                overlap_found,
                "no overlap between {:?} and {:?}",
                pair[0], pair[1]
            );
        }
    }

    #[test]
    fn sentence_strategy_packs_whole_sentences_with_overlap() {
        let text =
            "First sentence here. Second one is a bit longer! Third? Fourth sentence ends it.";
        let c = cfg(json!({"chunk_size": 45, "overlap": 10, "min_chunk_size": 5}));
        let chunks = chunks_of(text, &c);
        assert!(chunks.len() >= 2, "{chunks:?}");
        for ch in &chunks {
            assert!(ch.chars().count() <= 45 + 5, "{ch:?}");
        }
        assert!(chunks[0].starts_with("First sentence here."));
        // Sentences are never cut in the middle unless longer than chunk_size.
        for ch in &chunks {
            assert!(
                ch.ends_with(['.', '!', '?']),
                "chunk should end on a sentence boundary: {ch:?}"
            );
        }
        // Every sentence appears in at least one chunk.
        for s in [
            "First sentence here.",
            "Second one is a bit longer!",
            "Third?",
            "Fourth sentence ends it.",
        ] {
            assert!(
                chunks.iter().any(|c| c.contains(s)),
                "missing {s:?} in {chunks:?}"
            );
        }
    }

    #[test]
    fn sentence_strategy_hard_splits_oversized_sentences_and_never_panics_on_utf8() {
        let long = "😀".repeat(50) + " é".repeat(40).as_str() + " end.";
        let c = cfg(json!({"chunk_size": 30, "overlap": 5, "min_chunk_size": 3}));
        let chunks = chunks_of(&long, &c);
        assert!(chunks.len() > 2);
        for ch in &chunks {
            assert!(ch.chars().count() <= 33, "{ch:?}");
        }
        let joined: String = chunks.concat();
        assert!(joined.matches('😀').count() >= 50, "emoji lost");

        for seed in 0..40u64 {
            let text = synth_text(seed, 120);
            for strategy in ["sentence", "paragraph", "fixed"] {
                let c = cfg(
                    json!({"strategy": strategy, "chunk_size": 40, "overlap": 8, "min_chunk_size": 6}),
                );
                let chunks = chunks_of(&text, &c);
                // Bound: chunk_size + merged tail (< min_chunk_size) + separator (<= 2 chars).
                for ch in &chunks {
                    assert!(ch.chars().count() <= 40 + 6 + 2, "{strategy}: {ch:?}");
                }
                // All non-whitespace chars survive (some duplicated by overlap).
                let mut got: HashMap<char, usize> = HashMap::new();
                for ch in &chunks {
                    for (k, v) in non_ws_counts(ch) {
                        *got.entry(k).or_insert(0) += v;
                    }
                }
                for (k, v) in non_ws_counts(&text) {
                    assert!(
                        got.get(&k).copied().unwrap_or(0) >= v,
                        "{strategy}: char {k:?} lost (seed {seed})"
                    );
                }
            }
        }
    }

    #[test]
    fn paragraph_strategy_splits_on_blank_lines() {
        let text = "Para one line a\nline b.\n\n   \nPara two is here.\n\nPara three.";
        let c = cfg(
            json!({"strategy": "paragraph", "chunk_size": 25, "overlap": 0, "min_chunk_size": 2}),
        );
        let chunks = chunks_of(text, &c);
        assert_eq!(
            chunks,
            vec![
                "Para one line a\nline b.",
                "Para two is here.",
                "Para three."
            ]
        );
        assert_eq!(split_paragraphs(text).len(), 3);
    }

    #[test]
    fn short_tail_is_merged_into_previous_chunk() {
        let text = "Alpha beta gamma delta. Epsilon zeta eta theta. Ok.";
        let c = cfg(json!({"chunk_size": 24, "overlap": 0, "min_chunk_size": 10}));
        let chunks = chunks_of(text, &c);
        assert_eq!(chunks.last().unwrap(), "Epsilon zeta eta theta. Ok.");
        assert_eq!(chunks.len(), 2);
    }

    #[tokio::test]
    async fn many_input_and_metadata_indices_are_contiguous() {
        let text = synth_text(7, 200);
        let a = doc("a", &text);
        let b = doc("b", "tiny");
        let input = PluginInput::Many(vec![
            PluginOutput::Documents(vec![a]),
            PluginOutput::Many(vec![PluginOutput::Documents(vec![b])]),
        ]);
        let out = match ChunkerPlugin::new()
            .execute(
                &ActivityContext::noop(),
                input,
                json!({"chunk_size": 60, "overlap": 10}),
            )
            .await
            .unwrap()
        {
            PluginOutput::Documents(d) => d,
            other => panic!("{other:?}"),
        };
        let a_chunks: Vec<Document> = out
            .iter()
            .filter(|d| d.meta.parent_id.as_deref() == Some("a"))
            .cloned()
            .collect();
        let b_chunks: Vec<Document> = out
            .iter()
            .filter(|d| d.meta.parent_id.as_deref() == Some("b"))
            .cloned()
            .collect();
        assert!(a_chunks.len() > 3);
        assert_eq!(b_chunks.len(), 1);
        assert_contiguous(&a_chunks, "a");
        assert_contiguous(&b_chunks, "b");
    }

    #[tokio::test]
    async fn honours_cancellation() {
        let plugin = ChunkerPlugin::new();
        let ctx = ActivityContext::noop();
        ctx.cancellation_flag()
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let err = plugin
            .execute(&ctx, PluginInput::Documents(vec![doc("x", "y")]), json!({}))
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::Cancelled));
    }

    #[tokio::test]
    async fn chunks_raw_utf8_text_bytes() {
        // builtin.text feeds text/plain straight into the chunker.
        let blob = meili_ingest_plugin_sdk::Blob::new(
            "The quick brown fox jumps over the lazy dog. Pack my box with five dozen liquor jugs."
                .as_bytes()
                .to_vec(),
            "text/plain",
            Some("notes.txt".to_string()),
        );
        let out = ChunkerPlugin::new()
            .execute(
                &ActivityContext::noop(),
                PluginInput::Bytes(blob),
                serde_json::json!({"strategy": "fixed", "chunk_size": 40, "overlap": 5}),
            )
            .await
            .expect("chunk raw text");
        let docs = out.into_documents().expect("documents");
        assert!(
            docs.len() >= 2,
            "expected several chunks, got {}",
            docs.len()
        );
        assert!(docs.iter().all(|d| d.id.starts_with("notes")));
        assert_eq!(docs[0].meta.mime.as_deref(), Some("text/plain"));
        assert_eq!(docs[0].meta.chunk_total, Some(docs.len()));
    }

    #[tokio::test]
    async fn rejects_non_utf8_bytes_with_a_helpful_message() {
        let blob = meili_ingest_plugin_sdk::Blob::new(
            vec![0xff, 0xfe, 0x00, 0x01],
            "application/octet-stream",
            None,
        );
        let err = ChunkerPlugin::new()
            .execute(
                &ActivityContext::noop(),
                PluginInput::Bytes(blob),
                serde_json::json!({}),
            )
            .await
            .expect_err("must reject binary input");
        match err {
            PluginError::InvalidInput(m) => assert!(m.contains("extractor step"), "{m}"),
            other => panic!("unexpected error: {other:?}"),
        }
    }
}
