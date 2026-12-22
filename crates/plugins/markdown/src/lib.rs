//! # `markdown_extractor`
//!
//! Built-in meili-ingest plugin that converts Markdown into plain-text
//! [`Document`]s with [`pulldown-cmark`](https://crates.io/crates/pulldown-cmark).
//!
//! * Formatting is dropped, link text is kept, code blocks are copied verbatim, list
//!   items are placed on their own lines and table cells are tab-separated.
//! * `split_on_headings: true` (default) cuts the file into sections at every heading
//!   whose level is `<= heading_level` (default `1`, i.e. `#`). Each section becomes a
//!   document whose `title` and `_meta.section` are the heading text; text before the
//!   first heading becomes a section of its own. With `split_on_headings: false` a
//!   single document is produced, titled after the first `#` heading.
//! * `front_matter: true` (default) parses a leading `---` YAML block into `fields`
//!   (a `title` key becomes the document title).
//!
//! The front matter is copied onto every section and YAML aliases repeat their value,
//! so a small file can ask for gigabytes: everything built is charged to the worker's
//! [`DecodeLimits`] first. A file that nests more than [`MAX_NESTING`] quotes and lists
//! is refused, because the parser walks all of them on every line that follows, and so
//! is one whose lines add up to more than [`MAX_CONTAINER_STEPS`] of those walks.

use std::fmt;

use meili_ingest_plugin_sdk::DecodeLimits;
use meili_ingest_plugin_sdk::limits::{DecodeBudget, NODE_BYTES, decoded_size, document_size};
use meili_ingest_plugin_sdk::prelude::*;
use pulldown_cmark::{Event, HeadingLevel, Options, Parser, Tag, TagEnd};
use serde::Deserialize;
use serde::de::{DeserializeSeed, EnumAccess, MapAccess, SeqAccess, VariantAccess};

/// Plugin name, as referenced by `steps[].plugin`.
pub const NAME: &str = "markdown_extractor";

/// Number of finished sections between two heartbeats.
const HEARTBEAT_EVERY_SECTIONS: usize = 10;

/// Number of parser events between two cancellation checks.
const CANCEL_CHECK_EVERY_EVENTS: usize = 1_000;

/// Number of lines between two cancellation checks before parsing.
const CANCEL_CHECK_EVERY_LINES: usize = 10_000;

/// Most block quotes and list items open inside each other. Hand-written Markdown nests
/// a handful; a quoted mail thread, some dozens.
const MAX_NESTING: usize = 1_000;

/// Most open quotes and list items the lines of a file may add up to. The parser walks
/// them on every line, at about 5 ns each, before it gives its first event.
const MAX_CONTAINER_STEPS: usize = 500_000_000;

/// Markdown extensions the parser reads. [`parser_nodes`] knows the markup of these only.
const OPTIONS: Options = Options::ENABLE_TABLES
    .union(Options::ENABLE_FOOTNOTES)
    .union(Options::ENABLE_STRIKETHROUGH)
    .union(Options::ENABLE_TASKLISTS)
    .union(Options::ENABLE_DEFINITION_LIST);

/// Memory one node of the parser's tree takes ([`parser_nodes`]).
const PARSER_NODE_BYTES: u64 = 48;

/// What `bytes` of working memory count for in a [`DecodeBudget`]: half, because the
/// budget draws everything twice from the worker's memory. What is decoded can take twice
/// its size once allocated; this is what the allocator hands out already.
fn working(bytes: u64) -> u64 {
    bytes.div_ceil(2)
}

/// What a copy of `doc` counts for: its decoded size, or its memory when that is more.
fn copy_size(doc: &Document) -> u64 {
    let fields = doc.fields.iter();
    let decoded: u64 = fields
        .map(|(key, value)| {
            std::mem::size_of::<String>() as u64 + key.len() as u64 + decoded_size(value)
        })
        .sum();
    decoded.max(working(document_size(doc)))
}

/// The Markdown extractor plugin. Stateless; construct with [`MarkdownExtractorPlugin::new`].
#[derive(Debug, Clone, Default)]
pub struct MarkdownExtractorPlugin {
    limits: DecodeLimits,
}

impl MarkdownExtractorPlugin {
    /// Create the plugin.
    pub fn new() -> Self {
        Self::default()
    }

    /// Create the plugin with the worker's [`DecodeLimits`].
    pub fn with_limits(limits: DecodeLimits) -> Self {
        Self { limits }
    }
}

/// Step configuration for [`MarkdownExtractorPlugin`].
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Config {
    /// Emit one document per heading section.
    split_on_headings: bool,
    /// Deepest heading level that starts a new section (1 = `#`, 2 = `##`, ...).
    heading_level: u8,
    /// Parse a leading YAML front matter block into `fields`.
    front_matter: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            split_on_headings: true,
            heading_level: 1,
            front_matter: true,
        }
    }
}

fn parse_config(value: serde_json::Value) -> Result<Config, PluginError> {
    let cfg: Config = if value.is_null() {
        Config::default()
    } else {
        serde_json::from_value(value).map_err(|e| PluginError::InvalidConfig(e.to_string()))?
    };
    if !(1..=6).contains(&cfg.heading_level) {
        return Err(PluginError::InvalidConfig(format!(
            "heading_level must be between 1 and 6, got {}",
            cfg.heading_level
        )));
    }
    Ok(cfg)
}

/// Meilisearch-safe id derived from the blob's filename stem (a UUID when unknown).
fn base_id(blob: &Blob) -> String {
    blob.id_stem("")
}

/// Provenance metadata shared by every document produced from `blob`.
fn base_meta(blob: &Blob) -> DocumentMeta {
    DocumentMeta {
        source: blob.filename.clone(),
        filename: blob.filename.clone(),
        mime: Some(blob.mime.clone()),
        ..DocumentMeta::default()
    }
}

/// Split `---\n<yaml>\n---\n<body>` into `(yaml, body)`; `None` when there is no
/// well-formed leading front matter block.
fn split_front_matter(text: &str) -> Option<(&str, &str)> {
    let rest = text.strip_prefix("---")?;
    let rest = rest
        .strip_prefix("\r\n")
        .or_else(|| rest.strip_prefix('\n'))?;
    let mut offset = 0;
    for line in rest.split_inclusive('\n') {
        let delimiter = line.trim_end_matches(['\r', '\n']);
        if delimiter == "---" || delimiter == "..." {
            return Some((&rest[..offset], &rest[offset + line.len()..]));
        }
        offset += line.len();
    }
    None
}

/// Walks a YAML document without building it, charging `budget` for what
/// [`parse_front_matter`] is about to build: the YAML value and its JSON copy. Aliases
/// are followed, so their repetitions count.
struct Measure<'b> {
    budget: &'b mut DecodeBudget,
    /// The budget's refusal, which the YAML error type cannot carry.
    refused: &'b mut Option<PluginError>,
}

impl Measure<'_> {
    fn reborrow(&mut self) -> Measure<'_> {
        Measure {
            budget: self.budget,
            refused: self.refused,
        }
    }

    fn charge<E: serde::de::Error>(&mut self, text: usize) -> Result<(), E> {
        let node = std::mem::size_of::<serde_yaml::Value>() as u64 + NODE_BYTES;
        self.budget.add_bytes(node + 2 * text as u64).map_err(|e| {
            *self.refused = Some(e);
            E::custom("front matter too large")
        })
    }
}

impl<'de> DeserializeSeed<'de> for Measure<'_> {
    type Value = ();

    fn deserialize<D: serde::Deserializer<'de>>(self, de: D) -> Result<(), D::Error> {
        de.deserialize_any(self)
    }
}

impl<'de> serde::de::Visitor<'de> for Measure<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any YAML value")
    }

    fn visit_bool<E: serde::de::Error>(mut self, _: bool) -> Result<(), E> {
        self.charge(0)
    }

    fn visit_i64<E: serde::de::Error>(mut self, _: i64) -> Result<(), E> {
        self.charge(0)
    }

    fn visit_u64<E: serde::de::Error>(mut self, _: u64) -> Result<(), E> {
        self.charge(0)
    }

    fn visit_f64<E: serde::de::Error>(mut self, _: f64) -> Result<(), E> {
        self.charge(0)
    }

    fn visit_unit<E: serde::de::Error>(mut self) -> Result<(), E> {
        self.charge(0)
    }

    fn visit_none<E: serde::de::Error>(mut self) -> Result<(), E> {
        self.charge(0)
    }

    fn visit_str<E: serde::de::Error>(mut self, s: &str) -> Result<(), E> {
        self.charge(s.len())
    }

    fn visit_seq<A: SeqAccess<'de>>(mut self, mut seq: A) -> Result<(), A::Error> {
        self.charge(0)?;
        while seq.next_element_seed(self.reborrow())?.is_some() {}
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(mut self, mut map: A) -> Result<(), A::Error> {
        self.charge(0)?;
        while map.next_key_seed(self.reborrow())?.is_some() {
            map.next_value_seed(self.reborrow())?;
        }
        Ok(())
    }

    fn visit_enum<A: EnumAccess<'de>>(mut self, data: A) -> Result<(), A::Error> {
        let (tag, contents) = data.variant::<String>()?;
        self.charge(tag.len())?;
        contents.newtype_variant_seed(self)
    }
}

/// Parse a YAML front matter block into a JSON object. Non-mapping or invalid YAML
/// yields `None` (the block is then treated as ordinary Markdown); a block that decodes
/// into more than `budget` allows fails.
fn parse_front_matter(
    yaml: &str,
    budget: &mut DecodeBudget,
) -> Result<Option<serde_json::Map<String, serde_json::Value>>, PluginError> {
    let mut refused = None;
    let measure = Measure {
        budget,
        refused: &mut refused,
    };
    let measured = measure.deserialize(serde_yaml::Deserializer::from_str(yaml));
    if let Some(e) = refused {
        return Err(e);
    }
    if let Err(e) = measured {
        tracing::warn!(plugin = NAME, error = %e, "ignoring invalid YAML front matter");
        return Ok(None);
    }
    Ok(front_matter_object(yaml))
}

/// The JSON object a front matter block holds, if it is one.
fn front_matter_object(yaml: &str) -> Option<serde_json::Map<String, serde_json::Value>> {
    let value: serde_yaml::Value = match serde_yaml::from_str(yaml) {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!(plugin = NAME, error = %e, "ignoring invalid YAML front matter");
            return None;
        }
    };
    match serde_json::to_value(value) {
        Ok(serde_json::Value::Object(map)) => Some(map),
        Ok(_) => None,
        Err(e) => {
            tracing::warn!(plugin = NAME, error = %e, "ignoring non-JSON-compatible front matter");
            None
        }
    }
}

/// Markers and blanks with nothing else in between.
#[derive(Clone, Copy, Default)]
struct Run {
    markers: usize,
    /// Columns of blanks, a tab counting for four.
    blanks: usize,
}

impl Run {
    /// Most quotes and list items open after this run, when `open` were before the line.
    ///
    /// Each marker opens one or continues a quote. An open list item is continued by two
    /// columns of indentation at least, besides the blank that follows a marker.
    fn depth(self, open: usize) -> usize {
        let indent = self.blanks.saturating_sub(self.markers);
        self.markers + open.min(indent / 2)
    }
}

/// Refuse a file that nests more than [`MAX_NESTING`] quotes and list items, or whose
/// lines walk more than [`MAX_CONTAINER_STEPS`] of them in total: the parser does that in
/// one go, which cancellation cannot stop.
///
/// Counts runs of `>`, `-`, `+`, `*`, `:` and `1.` markers with nothing but blanks in
/// between, wherever they are in the line. That is more than what opens a container
/// (`- - -` is also a rule), but only by constructs no real file repeats that often. A
/// footnote label (`[^a]:`) is a marker too, whatever it holds.
fn check_nesting(ctx: &ActivityContext, body: &str) -> Result<(), PluginError> {
    let bytes = body.as_bytes();
    let mut run = Run::default();
    // The run a footnote label interrupted, taken up again if the label ends in `]:`.
    let mut before_label = None;
    // Most containers open before this line, and after what was read of it.
    let mut open = 0;
    let mut deepest = 0;
    let mut line_is_blank = true;
    let mut after_blank = true;
    let mut lines = 0_usize;
    let mut steps = 0_usize;
    let mut i = 0;
    while let Some(&b) = bytes.get(i) {
        let digits = bytes[i..].iter().take_while(|b| b.is_ascii_digit()).count();
        let marker = &bytes[i + digits..];
        let after_marker = matches!(marker.get(1), None | Some(b' ' | b'\t' | b'\n' | b'\r'));
        match b {
            b'\r' if marker.get(1) == Some(&b'\n') => {
                i += 1;
                continue;
            }
            b'\n' | b'\r' => {
                deepest = deepest.max(run.depth(open));
                steps = steps.saturating_add(open.max(deepest));
                if steps > MAX_CONTAINER_STEPS {
                    return Err(PluginError::InvalidInput(format!(
                        "{NAME}: the file has too many lines inside deeply nested quotes or \
                         lists for this plugin to parse; nothing was indexed. Reduce the \
                         nesting, or split the file"
                    )));
                }
                if !line_is_blank {
                    // Text right after a paragraph continues it whatever its indentation,
                    // and leaves everything open.
                    open = if after_blank {
                        deepest
                    } else {
                        open.max(deepest)
                    };
                }
                // The parser does not always take a lone `\r` for a blank line.
                after_blank = line_is_blank && b == b'\n';
                line_is_blank = true;
                deepest = 0;
                before_label = None;
                run = Run::default();
                lines += 1;
                if lines.is_multiple_of(CANCEL_CHECK_EVERY_LINES) {
                    ctx.check_cancelled()?;
                }
                i += 1;
                continue;
            }
            b'[' if marker.get(1) == Some(&b'^') && before_label.is_none() => {
                before_label = Some(run);
            }
            b']' if marker.get(1) == Some(&b':')
                && let Some(before) = before_label.take() =>
            {
                run = before;
                run.markers += 1;
                i += 2;
                continue;
            }
            _ => {}
        }
        let is_marker = match marker.first() {
            Some(b'>') => digits == 0,
            Some(b'-' | b'+' | b'*') => digits == 0 && after_marker,
            // Needs no blank after it, but opens one definition per line at most.
            Some(b':') => digits == 0 && (i == 0 || bytes[i - 1] != b':'),
            Some(b'.' | b')') => digits > 0 && after_marker,
            _ => false,
        };
        match b {
            b' ' => run.blanks += 1,
            b'\t' => run.blanks += 4,
            _ => {
                line_is_blank = false;
                run.markers += usize::from(is_marker);
                deepest = deepest.max(run.depth(open));
                if deepest > MAX_NESTING {
                    return Err(PluginError::InvalidInput(format!(
                        "{NAME}: the file nests more than {MAX_NESTING} quotes or lists inside \
                         each other, the most this plugin parses; nothing was indexed. Remove \
                         the repeated markers"
                    )));
                }
                if !is_marker {
                    run = Run::default();
                }
            }
        }
        i += digits + 1;
    }
    ctx.check_cancelled()
}

/// Most nodes the parser's tree can have for `body`. The parser builds all of it before
/// it gives its first event, so this has to be known without it.
///
/// Counts only what makes nodes: line breaks, inline markup and the markers that open
/// quotes and lists. Other punctuation is text to the parser, and code, JSON and prose
/// are full of it.
fn parser_nodes(body: &str) -> u64 {
    let bytes = body.as_bytes();
    let mut nodes = 1;
    // Nothing on this line yet but blanks and markers.
    let mut leading = true;
    for (i, &b) in bytes.iter().enumerate() {
        let previous = i.checked_sub(1).and_then(|i| bytes.get(i)).copied();
        let next = bytes.get(i + 1).copied();
        let after_marker = matches!(next, None | Some(b' ' | b'\t' | b'\n' | b'\r'));
        nodes += match b {
            // The other half of a line break.
            b'\n' if previous == Some(b'\r') => 0,
            // A block, the text before the break and the break.
            b'\n' | b'\r' => 3,
            // A list and its item.
            b'>' | b':' if leading => 2,
            b'-' | b'+' if leading && after_marker => 2,
            b'.' | b')' if leading && previous.is_some_and(|p| p.is_ascii_digit()) => 2,
            // Blanks left over from a tab become a text of their own.
            b'\t' if leading => 1,
            // One node each, and one for the text before the run.
            b'*' | b'_' | b'~' if previous == Some(b) => 1,
            // A run of them is one node.
            b'`' if previous == Some(b) => 0,
            // Only escapes, entities and images split the text.
            b'\\' if !next.is_some_and(|n| n.is_ascii_punctuation()) => 0,
            b'&' if !next.is_some_and(|n| n == b'#' || n.is_ascii_alphabetic()) => 0,
            b'!' if next != Some(b'[') => 0,
            b'*' | b'_' | b'~' | b'`' | b'\\' | b'&' | b'!' | b'[' | b']' | b'<' | b'|' => 2,
            _ => 0,
        };
        leading = match b {
            b'\n' | b'\r' => true,
            // The label of a footnote, whose text can start with more markers.
            b':' if previous == Some(b']') => true,
            b' ' | b'\t' | b'>' | b'-' | b'+' | b'*' | b':' | b'.' | b')' => leading,
            _ => leading && b.is_ascii_digit(),
        };
    }
    nodes
}

/// One heading-delimited part of the file.
#[derive(Debug, Default)]
struct Section {
    heading: Option<String>,
    buf: String,
}

impl Section {
    /// Trim and squeeze runs of blank lines down to one.
    fn content(&self) -> String {
        let mut out = String::with_capacity(self.buf.len());
        let mut blank_pending = false;
        for line in self.buf.lines() {
            if line.trim().is_empty() {
                blank_pending = !out.is_empty();
                continue;
            }
            if blank_pending {
                out.push_str("\n\n");
                blank_pending = false;
            } else if !out.is_empty() {
                out.push('\n');
            }
            out.push_str(line.trim_end());
        }
        out
    }
}

/// Event-driven plain-text renderer.
struct Renderer<'c> {
    cfg: &'c Config,
    sections: Vec<Section>,
    /// Open heading: its level and the text collected so far.
    heading: Option<(HeadingLevel, String)>,
    /// Nesting stack of open lists: `None` for bullets, `Some(next_number)` for ordered.
    lists: Vec<Option<u64>>,
    /// A list-item marker was just written; the next paragraph continues on that line.
    pending_marker: bool,
    /// Index of the current cell in the current table row.
    cell_index: usize,
    /// First `#` heading seen, used as document title when not splitting.
    first_h1: Option<String>,
}

impl<'c> Renderer<'c> {
    fn new(cfg: &'c Config) -> Self {
        Self {
            cfg,
            sections: vec![Section::default()],
            heading: None,
            lists: Vec::new(),
            pending_marker: false,
            cell_index: 0,
            first_h1: None,
        }
    }

    fn buf(&mut self) -> &mut String {
        if self.sections.is_empty() {
            self.sections.push(Section::default());
        }
        let last = self.sections.len() - 1;
        &mut self.sections[last].buf
    }

    /// Append text to the open heading or the current section.
    fn text(&mut self, s: &str) {
        if let Some((_, h)) = &mut self.heading {
            h.push_str(s);
        } else {
            self.pending_marker = false;
            self.buf().push_str(s);
        }
    }

    /// Make sure the current section ends with a newline (or is empty).
    fn ensure_line(&mut self) {
        let buf = self.buf();
        if !buf.is_empty() && !buf.ends_with('\n') {
            buf.push('\n');
        }
    }

    /// Make sure the current section ends with a blank line (or is empty).
    fn ensure_blank(&mut self) {
        let buf = self.buf();
        if buf.is_empty() || buf.ends_with("\n\n") {
            return;
        }
        if buf.ends_with('\n') {
            buf.push('\n');
        } else {
            buf.push_str("\n\n");
        }
    }

    fn start_block(&mut self) {
        if self.pending_marker {
            self.pending_marker = false;
        } else {
            self.ensure_blank();
        }
    }

    fn end_heading(&mut self, level: HeadingLevel) {
        let Some((_, raw)) = self.heading.take() else {
            return;
        };
        // Word by word: a list of the words first would take many times the text when
        // they are short.
        let mut text = String::new();
        for word in raw.split_whitespace() {
            if !text.is_empty() {
                text.push(' ');
            }
            text.push_str(word);
        }
        if text.is_empty() {
            return;
        }
        if !self.cfg.split_on_headings && level == HeadingLevel::H1 && self.first_h1.is_none() {
            self.first_h1 = Some(text.clone());
        }
        if self.cfg.split_on_headings && (level as u8) <= self.cfg.heading_level {
            self.sections.push(Section {
                heading: Some(text),
                buf: String::new(),
            });
        } else {
            self.ensure_blank();
            self.buf().push_str(&text);
            self.buf().push_str("\n\n");
        }
    }

    fn start_item(&mut self) {
        self.ensure_line();
        let depth = self.lists.len().saturating_sub(1);
        let marker = match self.lists.last_mut() {
            Some(Some(n)) => {
                let m = format!("{n}. ");
                *n += 1;
                m
            }
            _ => "- ".to_owned(),
        };
        let buf = self.buf();
        for _ in 0..depth {
            buf.push_str("  ");
        }
        buf.push_str(&marker);
        self.pending_marker = true;
    }

    fn event(&mut self, event: Event<'_>) {
        match event {
            Event::Start(tag) => self.start(tag),
            Event::End(tag) => self.end(tag),
            Event::Text(t) | Event::Code(t) | Event::InlineMath(t) | Event::DisplayMath(t) => {
                self.text(&t)
            }
            Event::Html(_) | Event::InlineHtml(_) => {}
            Event::FootnoteReference(label) => self.text(&format!("[{label}]")),
            Event::SoftBreak => self.text(" "),
            Event::HardBreak => self.text("\n"),
            Event::Rule => self.ensure_blank(),
            Event::TaskListMarker(checked) => self.text(if checked { "[x] " } else { "[ ] " }),
        }
    }

    fn start(&mut self, tag: Tag<'_>) {
        match tag {
            Tag::Heading { level, .. } => self.heading = Some((level, String::new())),
            Tag::Paragraph => self.start_block(),
            Tag::CodeBlock(_) | Tag::BlockQuote(_) | Tag::HtmlBlock | Tag::Table(_) => {
                self.ensure_blank()
            }
            Tag::List(start) => {
                self.ensure_line();
                self.lists.push(start);
            }
            Tag::Item => self.start_item(),
            Tag::TableHead | Tag::TableRow => {
                self.cell_index = 0;
            }
            Tag::TableCell => {
                if self.cell_index > 0 {
                    self.buf().push('\t');
                }
                self.cell_index += 1;
            }
            Tag::FootnoteDefinition(label) => {
                self.ensure_line();
                let line = format!("[{label}]: ");
                self.buf().push_str(&line);
                self.pending_marker = true;
            }
            Tag::DefinitionList | Tag::DefinitionListTitle | Tag::DefinitionListDefinition => {
                self.ensure_line()
            }
            // Inline containers: keep their text, drop the markup.
            Tag::Emphasis
            | Tag::Strong
            | Tag::Strikethrough
            | Tag::Superscript
            | Tag::Subscript
            | Tag::Link { .. }
            | Tag::Image { .. }
            | Tag::MetadataBlock(_) => {}
        }
    }

    fn end(&mut self, tag: TagEnd) {
        match tag {
            TagEnd::Heading(level) => self.end_heading(level),
            TagEnd::Paragraph | TagEnd::CodeBlock | TagEnd::BlockQuote(_) | TagEnd::Table => {
                self.ensure_blank()
            }
            TagEnd::List(_) => {
                self.lists.pop();
                self.ensure_line();
                if self.lists.is_empty() {
                    self.ensure_blank();
                }
            }
            TagEnd::Item | TagEnd::TableHead | TagEnd::TableRow | TagEnd::FootnoteDefinition => {
                self.ensure_line()
            }
            TagEnd::DefinitionList
            | TagEnd::DefinitionListTitle
            | TagEnd::DefinitionListDefinition => self.ensure_line(),
            TagEnd::HtmlBlock
            | TagEnd::TableCell
            | TagEnd::Emphasis
            | TagEnd::Strong
            | TagEnd::Strikethrough
            | TagEnd::Superscript
            | TagEnd::Subscript
            | TagEnd::Link
            | TagEnd::Image
            | TagEnd::MetadataBlock(_) => {}
        }
    }
}

/// Turn one Markdown file into its documents. CPU-bound, and may wait for memory: runs
/// inside [`run_blocking`].
fn extract(
    ctx: &ActivityContext,
    blob: Blob,
    cfg: &Config,
    limits: DecodeLimits,
) -> Result<Vec<Document>, PluginError> {
    let base = base_id(&blob);
    let meta = base_meta(&blob);

    let mut budget = DecodeBudget::new(limits, NAME).with_memory(ctx.memory().clone());
    budget.add_bytes(working(blob.data.len() as u64))?;
    let source = blob.text_lossy();
    drop(blob);
    // Next to it, the text; then, in place of the blob, what is rendered.
    budget.add_bytes(working(source.len() as u64))?;
    let source = source.strip_prefix('\u{feff}').unwrap_or(&source);

    let (mut fields, body) = match split_front_matter(source).filter(|_| cfg.front_matter) {
        Some((yaml, body)) => match parse_front_matter(yaml, &mut budget)? {
            Some(map) => (map, body),
            None => (serde_json::Map::new(), source),
        },
        None => (serde_json::Map::new(), source),
    };
    let fm_title = match fields.remove("title") {
        Some(serde_json::Value::String(s)) => {
            let s = s.trim().to_owned();
            (!s.is_empty()).then_some(s)
        }
        Some(other) => Some(other.to_string()),
        None => None,
    };

    check_nesting(ctx, body)?;
    budget.add_bytes(working(parser_nodes(body) * PARSER_NODE_BYTES))?;
    let mut renderer = Renderer::new(cfg);
    let mut sections_seen = 1;
    for (i, event) in Parser::new_ext(body, OPTIONS).enumerate() {
        if i.is_multiple_of(CANCEL_CHECK_EVERY_EVENTS) {
            ctx.check_cancelled()?;
        }
        if matches!(event, Event::Start(Tag::Item)) {
            // The indentation `start_item` writes, which the source need not contain.
            budget.add_bytes(working(2 * renderer.lists.len() as u64))?;
        }
        renderer.event(event);
        if renderer.sections.len() > sections_seen {
            budget.add_bytes(std::mem::size_of::<Section>() as u64)?;
            sections_seen = renderer.sections.len();
            if sections_seen.is_multiple_of(HEARTBEAT_EVERY_SECTIONS) {
                ctx.heartbeat(format!("section {sections_seen}"));
            }
        }
    }
    ctx.check_cancelled()?;

    // What every document carries besides its own texts.
    let template = Document {
        fields,
        meta,
        ..Document::default()
    };
    let copied = copy_size(&template);
    let mut docs = Vec::new();
    if cfg.split_on_headings {
        // One by one, so that the text of a section goes as its document comes.
        for section in renderer.sections {
            let heading = section.heading.as_ref();
            let own = section.buf.len() + 2 * heading.map_or(0, String::len) + base.len();
            budget.add_bytes(copied + own as u64)?;
            let content = section.content();
            if content.is_empty() {
                continue;
            }
            let mut doc = template.clone();
            doc.id = Document::with_id(format!("{base}_s{}", docs.len() + 1), "").id;
            doc.content = content;
            doc.title = section.heading.clone().or_else(|| fm_title.clone());
            doc.meta.section = section.heading;
            docs.push(doc);
        }
    } else {
        // The document that joins the sections; each goes as it is added.
        let text: usize = renderer.sections.iter().map(|s| s.buf.len() + 2).sum();
        budget.add_bytes(copied + text as u64)?;
        let mut content = String::new();
        for section in renderer.sections {
            let part = section.content();
            if content.is_empty() {
                content = part;
            } else if !part.is_empty() {
                content.push_str("\n\n");
                content.push_str(&part);
            }
        }
        if !content.is_empty() {
            let mut doc = template;
            doc.id = Document::with_id(base, "").id;
            doc.content = content;
            doc.title = fm_title.or(renderer.first_h1);
            docs.push(doc);
        }
    }
    tracing::debug!(plugin = NAME, documents = docs.len(), "extracted markdown");
    Ok(docs)
}

#[async_trait]
impl Plugin for MarkdownExtractorPlugin {
    fn manifest(&self) -> PluginManifest {
        PluginManifest::new(NAME, env!("CARGO_PKG_VERSION"))
            .description(
                "Converts Markdown to plain text, one document per heading section by \
                 default, with YAML front matter parsed into fields.",
            )
            .accepts([InputKind::Bytes])
            .produces(OutputKind::Documents)
            .content_types(["text/markdown", "text/x-markdown"])
            .config_schema(serde_json::json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "split_on_headings": {
                        "type": "boolean",
                        "default": true,
                        "description": "Emit one document per heading section."
                    },
                    "heading_level": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 6,
                        "default": 1,
                        "description": "Deepest heading level that starts a new section (1 = `#`, 2 = `##`)."
                    },
                    "front_matter": {
                        "type": "boolean",
                        "default": true,
                        "description": "Parse a leading `---` YAML block into fields (and `title`)."
                    }
                }
            }))
    }

    async fn execute(
        &self,
        ctx: &ActivityContext,
        input: PluginInput,
        config: serde_json::Value,
    ) -> Result<PluginOutput, PluginError> {
        let cfg = parse_config(config)?;
        let blob = input.into_bytes()?;
        let limits = self.limits;
        let ctx = ctx.clone();
        let docs = run_blocking(move || extract(&ctx, blob, &cfg, limits)).await??;
        Ok(PluginOutput::Documents(docs))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const README: &str = r#"---
title: Getting Started
tags: [intro, setup]
version: 2
---
Welcome to the **project**. See [the docs](https://example.com/docs).

# Install

Run the following:

```sh
cargo install thing   # keep   spacing
```

- first step
- second step
  1. nested one
  2. nested two

## Requirements

Rust 1.92 or later.

# Usage

| Flag | Meaning |
| ---- | ------- |
| `-v` | verbose |

Line one
continued here.\
Hard break above.
"#;

    fn input(md: &str) -> PluginInput {
        PluginInput::Bytes(Blob::new(
            md.as_bytes().to_vec(),
            "text/markdown",
            Some("guides/Getting Started.md".into()),
        ))
    }

    async fn run(md: &str, config: serde_json::Value) -> Vec<Document> {
        MarkdownExtractorPlugin::new()
            .execute(&ActivityContext::noop(), input(md), config)
            .await
            .unwrap()
            .into_documents()
            .unwrap()
    }

    #[test]
    fn manifest_is_well_formed() {
        let m = MarkdownExtractorPlugin::new().manifest();
        assert_eq!(m.name, NAME);
        assert!(m.accepts_kind(InputKind::Bytes));
        assert_eq!(m.produces, OutputKind::Documents);
        assert!(m.content_types.iter().any(|c| c == "text/markdown"));
        assert_eq!(
            m.config_schema["properties"]["split_on_headings"]["default"],
            true
        );
        assert_eq!(m.config_schema["properties"]["heading_level"]["default"], 1);
        assert_eq!(
            m.config_schema["properties"]["front_matter"]["default"],
            true
        );
    }

    #[test]
    fn front_matter_splitting() {
        assert_eq!(
            split_front_matter("---\na: 1\n---\nbody"),
            Some(("a: 1\n", "body"))
        );
        assert_eq!(
            split_front_matter("---\r\na: 1\r\n---\r\nbody"),
            Some(("a: 1\r\n", "body"))
        );
        assert_eq!(split_front_matter("---\na: 1\n...\n"), Some(("a: 1\n", "")));
        assert_eq!(split_front_matter("--- not front matter\n---\n"), None);
        assert_eq!(split_front_matter("---\nnever closed\n"), None);
        assert_eq!(split_front_matter("no front matter"), None);
    }

    #[tokio::test]
    async fn splits_on_h1_with_front_matter_by_default() {
        let docs = run(README, serde_json::json!({})).await;
        assert_eq!(docs.len(), 3, "{docs:#?}");

        let preamble = &docs[0];
        assert_eq!(preamble.id, "guides_Getting_Started_s1");
        assert_eq!(preamble.title.as_deref(), Some("Getting Started"));
        assert_eq!(preamble.meta.section, None);
        assert_eq!(preamble.content, "Welcome to the project. See the docs.");
        assert_eq!(
            preamble.fields["tags"],
            serde_json::json!(["intro", "setup"])
        );
        assert_eq!(preamble.fields["version"], 2);
        assert!(!preamble.fields.contains_key("title"));
        assert_eq!(
            preamble.meta.filename.as_deref(),
            Some("guides/Getting Started.md")
        );
        assert_eq!(preamble.meta.mime.as_deref(), Some("text/markdown"));

        let install = &docs[1];
        assert_eq!(install.id, "guides_Getting_Started_s2");
        assert_eq!(install.title.as_deref(), Some("Install"));
        assert_eq!(install.meta.section.as_deref(), Some("Install"));
        assert_eq!(install.fields["version"], 2);
        assert_eq!(
            install.content,
            "Run the following:\n\ncargo install thing   # keep   spacing\n\n- first step\n- second step\n  1. nested one\n  2. nested two\n\nRequirements\n\nRust 1.92 or later."
        );

        let usage = &docs[2];
        assert_eq!(usage.title.as_deref(), Some("Usage"));
        assert_eq!(
            usage.content,
            "Flag\tMeaning\n-v\tverbose\n\nLine one continued here.\nHard break above."
        );
    }

    #[tokio::test]
    async fn config_controls_splitting_level_and_front_matter() {
        // No splitting: one document titled from the front matter.
        let docs = run(README, serde_json::json!({"split_on_headings": false})).await;
        assert_eq!(docs.len(), 1);
        assert_eq!(docs[0].id, "guides_Getting_Started");
        assert_eq!(docs[0].title.as_deref(), Some("Getting Started"));
        assert!(
            docs[0].content.starts_with(
                "Welcome to the project. See the docs.\n\nInstall\n\nRun the following:"
            )
        );
        assert!(docs[0].content.contains("\n\nRequirements\n\n"));
        assert!(docs[0].content.contains("\n\nUsage\n\n"));

        // Splitting down to `##`.
        let docs = run(README, serde_json::json!({"heading_level": 2})).await;
        let titles: Vec<_> = docs
            .iter()
            .map(|d| d.title.as_deref().unwrap_or(""))
            .collect();
        assert_eq!(
            titles,
            vec!["Getting Started", "Install", "Requirements", "Usage"]
        );
        assert_eq!(docs[2].content, "Rust 1.92 or later.");

        // Front matter disabled: no fields, title falls back to the first H1.
        let docs = run(
            README,
            serde_json::json!({"front_matter": false, "split_on_headings": false}),
        )
        .await;
        assert_eq!(docs.len(), 1);
        assert!(docs[0].fields.is_empty());
        assert_eq!(docs[0].title.as_deref(), Some("Install"));
        assert!(docs[0].content.contains("title: Getting Started"));
    }

    #[tokio::test]
    async fn empty_and_invalid_front_matter_are_handled() {
        assert!(run("", serde_json::json!({})).await.is_empty());
        assert!(run("\n\n   \n", serde_json::json!({})).await.is_empty());

        // Invalid YAML is kept as ordinary text rather than failing the step.
        let docs = run("---\n: : not yaml [\n---\n# T\nbody", serde_json::json!({})).await;
        assert!(
            docs.iter()
                .any(|d| d.title.as_deref() == Some("T") && d.content == "body")
        );
        assert!(docs.iter().all(|d| d.fields.is_empty()));
    }

    async fn refused(md: &str, max_decoded_bytes: u64) -> String {
        let limits = DecodeLimits {
            max_decoded_bytes,
            ..DecodeLimits::default()
        };
        let err = MarkdownExtractorPlugin::with_limits(limits)
            .execute(&ActivityContext::noop(), input(md), serde_json::json!({}))
            .await
            .unwrap_err();
        match err {
            PluginError::InvalidInput(m) => m,
            other => panic!("expected InvalidInput, got {other:?}"),
        }
    }

    const MIB: u64 = 1024 * 1024;

    #[tokio::test]
    async fn front_matter_copied_onto_every_section_is_charged() {
        let md = format!(
            "---\nv: {}\n---\n{}",
            "x".repeat(20_000),
            "# h\nt\n".repeat(1_000)
        );
        let m = refused(&md, 4 * MIB).await;
        assert!(m.contains("PARSER_MAX_DECODED_MB"), "{m}");
        // The same file is fine when the limit leaves room for the 20 MB of copies.
        assert_eq!(run(&md, serde_json::json!({})).await.len(), 1_000);
    }

    #[test]
    fn yaml_aliases_are_charged_before_they_are_expanded() {
        let yaml = format!(
            "a: &a [{}]\nb: [{}]\n",
            "x,".repeat(1_000),
            "*a,".repeat(1_000)
        );
        let limits = DecodeLimits {
            max_decoded_bytes: 4 * MIB,
            ..DecodeLimits::default()
        };
        let mut budget = DecodeBudget::new(limits, NAME);
        let err = parse_front_matter(&yaml, &mut budget).unwrap_err();
        assert!(matches!(err, PluginError::InvalidInput(_)), "{err:?}");
        assert!(
            budget.bytes() < 5 * MIB,
            "stopped at the limit, not after the expansion"
        );
    }

    #[tokio::test]
    async fn every_kind_of_front_matter_value_is_kept() {
        let docs = run(
            "---\na: &a [1, -2, 1.5, true, null, x]\nb: *a\nc: !tag {k: v}\n3: three\n---\ntext",
            serde_json::json!({}),
        )
        .await;
        let list = serde_json::json!([1, -2, 1.5, true, null, "x"]);
        assert_eq!(docs[0].fields["a"], list);
        assert_eq!(docs[0].fields["b"], list);
        assert_eq!(docs[0].fields["c"], serde_json::json!({"!tag": {"k": "v"}}));
        assert_eq!(docs[0].fields["3"], "three");
    }

    /// Each lazy line walks all the open containers, and each list item is indented by
    /// its depth: both grew with the square of the file.
    #[tokio::test]
    async fn absurdly_nested_quotes_and_lists_are_refused() {
        for marker in [">", "> ", "- ", "1. ", "* ", "+\t", ">- ", "[^a]: > "] {
            let md = format!("intro\n\n{}a\nlazy\n", marker.repeat(2_000));
            let m = refused(&md, 512 * MIB).await;
            assert!(m.contains("quotes or lists"), "{marker:?}: {m}");
        }
    }

    /// Each line continues the lists of the previous ones by indentation, and opens more.
    #[tokio::test]
    async fn nesting_that_grows_over_several_lines_is_refused() {
        for (indent, marker) in [("  ", "- "), ("\t", "- "), ("  ", "[^a]: - ")] {
            for between in ["\n", "\r\n", "\r", "\n\n"] {
                let md: String = (0..5)
                    .map(|i| format!("{}{}a{between}", indent.repeat(300 * i), marker.repeat(300)))
                    .collect();
                let m = refused(&md, 512 * MIB).await;
                assert!(m.contains("nests more than"), "{indent:?} {between:?}: {m}");
            }
        }
    }

    /// 900 levels are accepted, but not walked again by each of a million lines.
    #[tokio::test]
    async fn too_many_lines_inside_deep_nesting_are_refused() {
        let md = format!("{}a\n{}", "> ".repeat(900), "a\n".repeat(1_000_000));
        let m = refused(&md, 512 * MIB).await;
        assert!(m.contains("too many lines"), "{m}");
        // Once a blank line closes the quotes, the rest costs nothing.
        let md = format!("{}a\n\n{}", "> ".repeat(900), "a\n".repeat(1_000_000));
        check_nesting(&ActivityContext::noop(), &md).unwrap();
    }

    #[test]
    fn long_lines_and_indentation_are_not_nesting() {
        let ctx = ActivityContext::noop();
        for md in [
            format!("- a\n\n{}code\n", " ".repeat(5_000)),
            format!("{}- a\n", " ".repeat(5_000)),
            format!("- a\n{}- b\n", "\t".repeat(900)).repeat(200),
            format!("{}text\n", "> ".repeat(700)).repeat(100),
            format!("{}a\n\n", "- ".repeat(900)).repeat(20),
        ] {
            check_nesting(&ctx, &md).unwrap();
        }
    }

    #[test]
    fn a_cancelled_step_stops_before_the_parser_starts() {
        let ctx = ActivityContext::noop();
        ctx.cancellation_flag()
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let err = check_nesting(&ctx, "a\n").unwrap_err();
        assert!(matches!(err, PluginError::Cancelled), "{err:?}");
        let err = check_nesting(&ctx, &"a\n".repeat(CANCEL_CHECK_EVERY_LINES)).unwrap_err();
        assert!(matches!(err, PluginError::Cancelled), "{err:?}");
    }

    /// Punctuation is text to the parser: counted as nodes, it made files of 30 MB refused
    /// with the default limits.
    #[tokio::test]
    async fn code_and_prose_full_of_punctuation_are_not_refused() {
        let line =
            r#"{"ts":"2024-01-01T00:00:00.000Z","level":"info","path":"/api/v1/items","ms":7}"#;
        let log = format!(
            "# Logs\n\n```json\n{}```\n",
            format!("{line}\n").repeat(10_000)
        );
        let prose = "Well, \"yes\" (or no); it's 3.5% - a/b: done.\n".repeat(20_000);
        for md in [log, prose] {
            let limits = DecodeLimits {
                max_decoded_bytes: 4 * md.len() as u64,
                ..DecodeLimits::default()
            };
            let docs = MarkdownExtractorPlugin::with_limits(limits)
                .execute(&ActivityContext::noop(), input(&md), serde_json::json!({}))
                .await
                .unwrap()
                .into_documents()
                .unwrap();
            assert!(docs[0].content.len() > md.len() / 2);
        }
    }

    #[tokio::test]
    async fn markup_that_fills_the_parser_tree_is_charged() {
        // 600 KB, for 29 MB of tree.
        for md in ["*a", "[a]", "a\n\n", "- a\n", "|a"] {
            let m = refused(&md.repeat(600_000 / md.len()), 6 * MIB).await;
            assert!(m.contains("PARSER_MAX_DECODED_MB"), "{md:?}: {m}");
        }
    }

    /// The parser keeps its nodes to itself, but gives at least one event for each that
    /// is left in the end.
    #[test]
    fn the_tree_is_never_larger_than_expected() {
        for md in [
            README,
            "a\r\nb\r\n\r\nc",
            "> > - 1. a\n",
            "[^a]: - > b\n\n",
            "|a|b|\n|-|-|\n|c|d|\n\n",
            "```\na\n```\n",
            "*a* __b__ ~~c~~ `d` &amp; \\* ![e](f) <b>\n",
            "term\n: one\n: two\n\n",
            "\tcode\n",
        ] {
            let md = md.repeat(20);
            let nodes = Parser::new_ext(&md, OPTIONS)
                .filter(|e| !matches!(e, Event::End(_)))
                .count() as u64;
            assert!(nodes <= parser_nodes(&md), "{nodes} {:.40?}", md);
        }
    }

    #[tokio::test]
    async fn a_heading_of_many_words_is_collapsed() {
        let docs = run("#  a \t b  *c*  \ntext", serde_json::json!({})).await;
        assert_eq!(docs[0].title.as_deref(), Some("a b c"));
    }

    #[tokio::test]
    async fn the_indentation_of_nested_lists_is_charged() {
        // Each 1.8 KB line renders as 900 items, 810 KB of indentation.
        let md = format!("{}a\n\n", "- ".repeat(900)).repeat(20);
        let m = refused(&md, 8 * MIB).await;
        assert!(m.contains("PARSER_MAX_DECODED_MB"), "{m}");
    }

    #[tokio::test]
    async fn rules_tables_and_ordinary_nesting_are_not_refused() {
        let md = format!(
            "{}\n\n{}\n\n{}\n\n> > > quoted\n\n- a\n  - b\n    - c\n\n|{}\n|{}\n",
            "- ".repeat(200),
            "-".repeat(5_000),
            ">- 1. x ".repeat(5_000),
            " a |".repeat(2_000),
            " - |".repeat(2_000),
        );
        let docs = run(&md, serde_json::json!({})).await;
        assert!(docs[0].content.contains("quoted\n\n- a\n  - b\n    - c"));
    }

    #[tokio::test]
    async fn invalid_config_is_rejected() {
        let plugin = MarkdownExtractorPlugin::new();
        let err = plugin
            .execute(
                &ActivityContext::noop(),
                input(README),
                serde_json::json!({"heading_level": 9}),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::InvalidConfig(_)), "got {err:?}");
        let err = plugin
            .execute(
                &ActivityContext::noop(),
                input(README),
                serde_json::json!({"front_matter": "maybe"}),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::InvalidConfig(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn wrong_input_kind_is_invalid_input() {
        let err = MarkdownExtractorPlugin::new()
            .execute(
                &ActivityContext::noop(),
                PluginInput::Many(vec![]),
                serde_json::json!({}),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::InvalidInput(_)), "got {err:?}");
    }
}
