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
use meili_ingest_plugin_sdk::limits::{
    DecodeBudget, NODE_BYTES, map_memory, text_memory, value_memory,
};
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
        // Twice: map nodes are half empty, and small texts take a whole block.
        let node = 2 * (std::mem::size_of::<serde_yaml::Value>() as u64 + NODE_BYTES);
        self.budget.hold(node + 4 * text as u64).map_err(|e| {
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
    let before = budget.held();
    let measure = Measure {
        budget: &mut *budget,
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
    let object = front_matter_object(yaml);
    budget.release(budget.held() - before);
    if let Some(map) = &object {
        let values = map.iter();
        let texts: u64 = values
            .map(|(key, value)| text_memory(key.len()) + value_memory(value))
            .sum();
        budget.hold(map_memory(map.len()) + texts)?;
    }
    Ok(object)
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

/// Tags that open an HTML block wherever they start a line. The parser knows more; a tag
/// missing here only makes [`Blocks`] less sure of what follows it.
const BLOCK_TAGS: [&str; 24] = [
    "blockquote",
    "center",
    "details",
    "div",
    "dl",
    "figure",
    "h1",
    "h2",
    "h3",
    "h4",
    "h5",
    "h6",
    "hr",
    "li",
    "ol",
    "p",
    "section",
    "summary",
    "table",
    "tbody",
    "td",
    "th",
    "tr",
    "ul",
];

/// The start of an HTML block the parser ends at a text of its own, and that text.
const RAW_HTML: [(&str, &str); 7] = [
    ("pre", "</pre>"),
    ("style", "</style>"),
    ("script", "</script>"),
    ("textarea", "</textarea>"),
    ("!--", "-->"),
    ("?", "?>"),
    ("![CDATA[", "]]>"),
];

/// Kinds of HTML blocks: [`RAW_HTML`], `<!DOCTYPE`, and those a blank line ends.
const HTML_KINDS: usize = RAW_HTML.len() + 2;
const HTML_DECLARATION: usize = RAW_HTML.len();
const HTML_UNTIL_BLANK: usize = RAW_HTML.len() + 1;

/// The start of a line, up to its first character that is neither a blank nor a marker.
struct Line<'a> {
    /// Columns of blanks it starts with.
    blanks: usize,
    /// What follows them, without the line break.
    rest: &'a str,
    /// The same up to the next `\n`: some blocks go on after a lone `\r`.
    whole: &'a str,
    /// Bytes of the line, with its break.
    len: usize,
    /// Column of what follows the markers, and that text.
    column: usize,
    content: &'a str,
    markers: usize,
    has_quote: bool,
    has_tab: bool,
    /// Quotes, when there is no other marker.
    quotes: usize,
    /// The marker of its first list item, and the blanks before it.
    item: Option<(u8, usize)>,
}

impl<'a> Line<'a> {
    /// The line `text` starts with; `text` goes up to the next `\n`.
    fn new(text: &'a str) -> Self {
        let end = text.find(['\n', '\r']).unwrap_or(text.len());
        let line = &text[..end];
        let bytes = line.as_bytes();
        let ends_text = matches!(&text[end..], "" | "\n" | "\r" | "\r\n");
        let mut new = Line {
            blanks: 0,
            rest: "",
            whole: "",
            len: if ends_text { text.len() } else { end + 1 },
            column: 0,
            content: "",
            markers: 0,
            has_quote: false,
            has_tab: false,
            quotes: 0,
            item: None,
        };
        let mut only_quotes = true;
        let mut start = None;
        let mut i = 0;
        while let Some(&b) = bytes.get(i) {
            let digits = bytes[i..].iter().take_while(|b| b.is_ascii_digit()).count();
            let after = matches!(bytes.get(i + digits + 1), None | Some(b' ' | b'\t'));
            let width = match (b, bytes.get(i + digits)) {
                (b' ', _) => 1,
                (b'\t', _) => {
                    new.has_tab = true;
                    new.column += 3 - new.column % 4;
                    1
                }
                (b'>' | b':', _) => 1,
                (b'-' | b'+' | b'*', _) if after => 1,
                (_, Some(b'.' | b')')) if digits > 0 && after => digits + 1,
                _ => break,
            };
            if !matches!(b, b' ' | b'\t') {
                if start.is_none() && !matches!(b, b'>' | b':') {
                    new.item = Some((bytes[i + digits], new.column));
                }
                start.get_or_insert((new.column, i));
                new.markers += 1;
                new.has_quote |= b == b'>';
                only_quotes &= b == b'>';
                new.quotes += 1;
            }
            new.column += width;
            i += width;
        }
        let (blanks, at) = start.unwrap_or((new.column, i));
        new.blanks = blanks;
        new.rest = &line[at..];
        new.whole = &text[at..];
        new.content = &line[i..];
        if !only_quotes || blanks >= 4 {
            new.quotes = 0;
        }
        // Further to the right it may be text, and what follows it code.
        if blanks >= 4 || new.column > blanks + 5 {
            new.item = None;
        }
        new
    }

    fn is_blank(&self) -> bool {
        self.rest
            .trim_matches([' ', '\t', '\x0b', '\x0c'])
            .is_empty()
    }

    /// Whether it ends a paragraph: the parser goes on over some other blanks.
    fn is_empty(&self) -> bool {
        self.rest.is_empty()
    }

    /// Nodes it makes at most when it is blank: none for spaces and tabs in text, and its
    /// line break when it has nothing else, in code.
    fn blank_nodes(&self, may_be_code: bool, has_cr: bool) -> u64 {
        match (self.is_empty(), may_be_code) {
            (false, _) => 4,
            (true, false) => 0,
            (true, true) if self.blanks > 0 => 4,
            (true, true) => 1 + u64::from(has_cr),
        }
    }

    /// Whether it may be a footnote, whose label is not read as a marker.
    fn may_be_footnote(&self) -> bool {
        self.content.starts_with("[^")
    }

    /// Column of the text of the list item it surely opens, when no other is open before it.
    fn opens_item(&self) -> Option<usize> {
        let (mark, _) = self.item.filter(|_| self.markers == 1)?;
        // Blank, or a rule.
        let is_rule = |b| b == mark || matches!(b, b' ' | b'\t' | b'\x0b' | b'\x0c');
        (!self.content.bytes().all(is_rule) && !self.may_be_footnote()).then_some(self.column)
    }

    /// What follows its first `quotes` quotes, if it surely has them.
    fn unquoted(&self, quotes: usize) -> Option<&'a str> {
        let mut rest = self.rest;
        for nth in 0..quotes {
            let blanks = rest.len() - rest.trim_start_matches(' ').len();
            if nth > 0 && blanks <= 3 {
                rest = &rest[blanks..];
            }
            rest = rest.strip_prefix('>')?;
            rest = rest.strip_prefix(' ').unwrap_or(rest);
        }
        Some(rest)
    }

    /// Whether its text surely follows quotes, too close to be in a list inside them.
    fn starts_in_quotes(&self) -> bool {
        self.quotes > 0 && self.unquoted(self.quotes) == Some(self.content)
    }

    /// Whether `needle` is in `from`, an end of this line, or after it up to the next `\n`.
    /// `None` when that is too far to tell: every part of a long line asks for it.
    fn goes_on_with(&self, needle: &str, from: &str) -> Option<bool> {
        let rest = &self.whole.as_bytes()[self.rest.len() - from.len()..];
        let most = from.len() + MAX_LOOK_AFTER_CR;
        let near = &rest[..rest.len().min(most)];
        let found = near.windows(needle.len()).any(|w| w == needle.as_bytes());
        (found || rest.len() <= most).then_some(found)
    }
}

/// How far after a lone `\r` a line is read again for what comes later in it.
const MAX_LOOK_AFTER_CR: usize = 256;

/// A block that may be open, whose lines the parser does not look into.
#[derive(Clone, Copy, PartialEq)]
struct Verbatim {
    /// Fewest and most columns the lists around it may ask of every line.
    least: usize,
    most: usize,
    /// It is in a quote, which ends at the first line without a `>`.
    quoted: bool,
    /// How many quotes, when it is surely in these and nothing else since.
    quotes: usize,
    /// The parser takes blanks or quotes off its lines, which keeps them apart.
    stripped: bool,
}

impl Verbatim {
    /// One that `line` may open. The lists around it ask for `columns`, if that is known.
    fn opened_by(line: &Line<'_>, columns: Option<usize>) -> Self {
        let (least, most) = match columns {
            Some(columns) if line.markers == 0 => (columns, columns),
            // The text of an item starts right where the block does.
            _ if line.markers > 0 => (line.column, line.column),
            _ => (line.column.saturating_sub(3), line.column),
        };
        Self {
            least,
            most,
            quoted: line.has_quote,
            quotes: 0,
            stripped: line.column > 0,
        }
    }

    /// The same block, if it may be `other` as well.
    fn or(self, other: Self) -> Self {
        Self {
            least: self.least.min(other.least),
            most: self.most.max(other.most),
            stripped: self.stripped || other.stripped,
            ..self
        }
    }

    /// Whether `line` may end what is around the block, and the block with it.
    fn may_end_before(&self, line: &Line<'_>) -> bool {
        if self.quotes > 0 {
            let is_quote = (self.most..=self.least + 3).contains(&line.blanks);
            !is_quote || line.unquoted(self.quotes).is_none()
        } else if self.quoted {
            !line.has_quote
        } else {
            !line.rest.is_empty() && line.blanks < self.most
        }
    }

    fn ends_before(&self, line: &Line<'_>) -> bool {
        if self.quoted {
            !line.has_quote
        } else {
            !line.rest.is_empty() && line.blanks < self.least
        }
    }
}

/// A run of three or more backticks or tildes: which, and how many.
type FenceMark = (u8, usize);

/// The fence `text` starts with, and what follows it.
fn fence_mark(text: &str) -> Option<(FenceMark, &str)> {
    let mark = *text.as_bytes().first()?;
    let len = text.bytes().take_while(|&b| b == mark).count();
    (matches!(mark, b'`' | b'~') && len >= 3).then(|| ((mark, len), &text[len..]))
}

/// The kind of HTML block that starts with `text`, and whether that is certain.
fn html_kind(text: &str) -> Option<(usize, bool)> {
    let tag = text.strip_prefix('<')?;
    let starts_with = |name: &str| {
        let (start, after) = tag.as_bytes().split_at_checked(name.len())?;
        let same = start.eq_ignore_ascii_case(name.as_bytes());
        same.then(|| after.first().copied())
    };
    for (kind, (name, _)) in RAW_HTML.iter().enumerate() {
        let open = match starts_with(name) {
            Some(None | Some(b' ' | b'\t' | b'\x0b' | b'\x0c' | b'>')) => true,
            Some(_) => !name.as_bytes()[0].is_ascii_alphabetic(),
            None => false,
        };
        if open {
            return Some((kind, true));
        }
    }
    let mut bytes = tag.bytes();
    match bytes.next()? {
        b'!' if bytes.next()?.is_ascii_alphabetic() => Some((HTML_DECLARATION, true)),
        b'/' => Some((HTML_UNTIL_BLANK, false)),
        b if b.is_ascii_alphabetic() => {
            let known = BLOCK_TAGS
                .iter()
                .any(|name| matches!(starts_with(name), Some(None | Some(b' ' | b'\t' | b'>'))));
            Some((HTML_UNTIL_BLANK, known))
        }
        _ => None,
    }
}

/// Most different fences that may be open at once.
const MAX_FENCES: usize = 6;

/// What the parser may be in after the lines read so far. Several can be possible: which
/// one it is can depend on the lists around it, which are not all followed.
struct Blocks {
    /// Anything the parser looks into for markup.
    text: bool,
    /// The same, but from the next `\n` on: a lone `\r` ends no line of what it is in now.
    text_later: bool,
    fences: [Option<(FenceMark, Verbatim)>; MAX_FENCES],
    /// By kind, out of a quote and in one.
    html: [[Option<Verbatim>; 2]; HTML_KINDS],
    /// Columns the lists around the text ask of a line, when that is certain: none is open,
    /// or a single item.
    columns: Option<usize>,
    /// The last line was surely code, by its indentation.
    code: bool,
    /// The last line that is not blank may be code, which keeps the blanks after it.
    may_be_code: bool,
    /// Too many possibilities to follow: every line counts as text from here on.
    lost: bool,
}

impl Blocks {
    fn new(text: bool) -> Self {
        Self {
            text,
            text_later: false,
            fences: [None; MAX_FENCES],
            html: [[None; 2]; HTML_KINDS],
            columns: text.then_some(0),
            code: false,
            may_be_code: false,
            lost: false,
        }
    }

    fn add_fence(&mut self, mark: FenceMark, new: Verbatim) {
        for fence in &mut self.fences {
            match fence {
                Some((known, open))
                    if *known == mark && open.quoted == new.quoted && open.quotes == new.quotes =>
                {
                    *open = open.or(new);
                    return;
                }
                Some(_) => {}
                None => {
                    *fence = Some((mark, new));
                    return;
                }
            }
        }
        self.lost = true;
    }

    fn add_html(&mut self, kind: usize, new: Verbatim) {
        match &mut self.html[kind][usize::from(new.quoted)] {
            Some(open) => *open = open.or(new),
            open => *open = Some(new),
        }
    }

    /// Whether `line` ends an HTML block of `kind`, itself included.
    fn ends_html(kind: usize, line: &Line<'_>) -> bool {
        match kind {
            HTML_UNTIL_BLANK => line.is_blank(),
            HTML_DECLARATION => line.whole.contains('>'),
            _ => line.whole.contains(RAW_HTML[kind].1),
        }
    }

    fn has_verbatim(&self) -> bool {
        self.fences[0].is_some() || self.html.iter().flatten().any(Option::is_some)
    }

    /// Whether the parser may take what follows a lone `\r` for a line.
    fn splits_at_cr(&self) -> bool {
        self.text || self.lost
    }

    /// The next line starts after a `\n`.
    fn end_line(&mut self) {
        // What follows a lone `\r` in code is code as well.
        self.may_be_code |= self.text_later;
        self.text |= std::mem::take(&mut self.text_later);
    }

    /// Read `line`, which starts after a lone `\r` unless `is_first`. `Some` when the parser
    /// cannot look for markup in it: the nodes it makes at most, up to the next `\n`.
    fn read(
        &mut self,
        line: &Line<'_>,
        has_cr: bool,
        is_first: bool,
        after_blank: bool,
    ) -> Option<u64> {
        if self.lost {
            return None;
        }
        let mut next = Blocks::new(false);
        next.text_later = self.text_later;
        let mut as_text = self.text;
        let mut stripped = false;
        if !is_first {
            next.fences = self.fences;
            next.html = self.html;
        }
        for (mark, open) in self.fences.iter().flatten().filter(|_| is_first) {
            as_text |= open.may_end_before(line);
            if !open.ends_before(line) {
                stripped |= open.stripped;
                let unquoted = line.unquoted(open.quotes).filter(|_| open.quotes > 0);
                let text = match unquoted {
                    Some(text) => text.trim_start_matches([' ', '\t']),
                    None if open.quoted => line.content,
                    None => line.rest,
                };
                let closes = matches!(fence_mark(text), Some(((b, len), after))
                    if b == mark.0 && len >= mark.1 && after.bytes().all(|b| b == b' '));
                let may_close = open.quoted || (line.markers == 0 && line.blanks < open.most + 4);
                let must_close = match unquoted {
                    Some(unquoted) => !unquoted.starts_with("    ") && !line.has_tab,
                    None => !open.quoted && line.blanks < open.least + 4,
                };
                next.text |= closes && may_close;
                if !(closes && may_close && must_close) {
                    next.add_fence(*mark, *open);
                }
            }
        }
        for (kind, open) in self.html.iter().enumerate().filter(|_| is_first) {
            for open in open.iter().flatten() {
                as_text |= open.may_end_before(line);
                if !open.ends_before(line) {
                    stripped |= open.stripped;
                    if !Self::ends_html(kind, line) {
                        next.add_html(kind, *open);
                        // Nothing after the quotes may be what ends it.
                        next.text |= kind == HTML_UNTIL_BLANK
                            && open.quoted
                            && line.content.trim_ascii().is_empty();
                    } else if kind == HTML_UNTIL_BLANK {
                        next.text = true;
                    } else {
                        next.text_later = true;
                    }
                }
            }
        }
        let only_fence = self.html.iter().flatten().all(Option::is_none);
        next.columns = self.columns;
        let mut opens = false;
        if as_text {
            let only_text = !next.text && !next.text_later && !next.has_verbatim();
            if !only_text {
                next.columns = None;
            } else if !line.is_empty() {
                next.follow_lists(line, after_blank, self.code);
            } else {
                next.code = self.code;
            }
            next.may_be_code =
                line.column >= 4 || line.may_be_footnote() || (line.is_blank() && self.may_be_code);
            if next.code && !line.is_empty() {
                next.text_later = true;
            } else {
                opens = next.read_text(line);
            }
        }
        let is_kept_blank = line.is_blank() && next.has_verbatim();
        let is_code = next.code && !line.is_empty();
        let was_code = self.code;
        next.lost |= self.lost;
        *self = next;
        let own_line = 1 + u64::from(has_cr) + 2 * u64::from(line.has_tab && stripped);
        if is_code {
            // The block, if this is its first line, and what is left of a tab.
            Some(1 + u64::from(has_cr) + u64::from(!was_code) + u64::from(line.has_tab))
        } else if as_text && is_kept_blank {
            Some(own_line.max(u64::from(self.may_be_code) * line.blank_nodes(true, has_cr)))
        } else if !as_text {
            // Lines the parser takes nothing off join into one text.
            let joins = only_fence && !stripped && !has_cr;
            Some(if joins { 0 } else { own_line })
        } else {
            // The block, its first line, the blanks before it, the quotes around it, and what
            // a fence says of its language.
            let blanks = 2 * u64::from(line.blanks > 0);
            let language = u64::from(!line.rest.starts_with('<'));
            opens.then_some(own_line + 1 + blanks + line.quotes as u64 + language)
        }
    }

    /// Update `columns` and `code` for `line`, which is surely text.
    fn follow_lists(&mut self, line: &Line<'_>, after_blank: bool, was_code: bool) {
        let blanks = line.blanks;
        self.columns = match self.columns {
            // Nothing goes on from before a blank line without its indentation.
            _ if after_blank && blanks == 0 => Some(0),
            Some(columns) if blanks >= columns => Some(columns),
            Some(_) if after_blank => Some(0),
            // It may continue a paragraph, or end the list.
            _ => None,
        };
        self.code = (after_blank || was_code)
            && !line.is_blank()
            && self.columns.is_some_and(|c| blanks >= c + 4);
        if self.code || (line.markers == 0 && !line.may_be_footnote()) {
            return;
        }
        self.columns = match self.columns {
            Some(0) if after_blank => line.opens_item(),
            _ => None,
        };
    }

    /// Add what `line` leads to when it is read as text. True when it surely starts a block
    /// the parser does not look into.
    fn read_text(&mut self, line: &Line<'_>) -> bool {
        let columns = self.columns.filter(|_| line.markers == 0);
        // Further to the right, it may as well continue a paragraph or be code.
        let certain = line.markers == 0
            && (line.blanks < 4 || columns.is_some_and(|c| (c..c + 4).contains(&line.blanks)));
        let mut new = Verbatim::opened_by(line, columns);
        let fence = fence_mark(line.content).map(|(mark, after)| {
            // Backticks after the fence make it text.
            let is_text = match mark.0 {
                b'`' => line.goes_on_with("`", after),
                _ => Some(false),
            };
            (mark, is_text)
        });
        if let Some((mark, is_text @ (None | Some(false)))) = fence {
            let in_quotes = line.starts_in_quotes();
            let certain = is_text.is_some() && (certain || in_quotes);
            if in_quotes {
                new.quotes = line.quotes;
                new.least = line.blanks.saturating_sub(3);
                new.most = line.blanks;
            }
            self.add_fence(mark, new);
            self.may_be_text(!certain);
            return certain;
        }
        if let Some((kind, known)) = html_kind(line.content) {
            let certain = certain && known;
            let ends = match kind {
                HTML_UNTIL_BLANK => Some(false),
                HTML_DECLARATION => line.goes_on_with(">", line.content),
                _ => line.goes_on_with(RAW_HTML[kind].1, line.content),
            };
            self.text_later |= ends != Some(false);
            if ends != Some(true) {
                self.add_html(kind, new);
            }
            self.may_be_text(!certain);
            return certain;
        }
        self.text = true;
        self.text_later |= self.may_be_code;
        false
    }

    fn may_be_text(&mut self, may_be: bool) {
        self.text |= may_be;
        self.text_later |= may_be;
    }
}

/// Most nodes the parser's tree can have for `body`. The parser builds all of it before
/// it gives its first event, so this has to be known without it.
///
/// Counts only what makes nodes: lines, inline markup and the markers that open quotes
/// and lists. Other punctuation is text to the parser, and code, JSON and prose are full
/// of it. Inside a fence or an HTML block markup is text too ([`Blocks`]).
///
/// Also returns how many lines are link definitions, which make no node: the parser keeps
/// them in a table ([`definitions_memory`]).
fn parser_nodes(body: &str) -> (u64, u64) {
    let mut blocks = Blocks::new(true);
    let mut nodes = 1;
    let mut definitions = 0;
    // No paragraph is open that the line would be part of.
    let mut starts_block = true;
    let mut after_blank = true;
    // Of the line before: the nodes it makes, those more it would make as a table row, and
    // its quotes and list item.
    let mut previous = 0;
    let mut previous_row = 0;
    let mut quotes = 0;
    let mut quote_blanks = 0;
    let mut item = None;
    let mut in_table = false;
    for whole in body.split_inclusive('\n') {
        let has_cr = whole.ends_with("\r\n");
        let mut start = 0;
        while start < whole.len() && (start == 0 || blocks.splits_at_cr()) {
            let line = Line::new(&whole[start..]);
            let is_first = start == 0;
            let text = &whole[start..start + line.len];
            start += line.len;
            let started_block = std::mem::replace(&mut starts_block, line.is_empty());
            let was_blank = std::mem::replace(&mut after_blank, line.is_empty());
            if let Some(n) = blocks.read(&line, has_cr, is_first, was_blank) {
                nodes += n;
                previous_row = 0;
                quotes = 0;
                item = None;
                in_table = false;
                continue;
            }
            if line.is_blank() {
                nodes += line.blank_nodes(blocks.may_be_code, has_cr);
                previous_row = 0;
                quotes = 0;
                in_table = false;
                continue;
            }
            if started_block && !blocks.lost && is_definition(text.trim_end_matches(['\n', '\r'])) {
                definitions += 1;
                previous = 0;
                previous_row = 0;
                quotes = 0;
                item = None;
                in_table = false;
                starts_block = true;
                continue;
            }
            let (mut n, cells) = line_nodes(text, line.item.is_some());
            n += 2 * u64::from(line.has_tab);
            // The `\n` after a `\r` is on its own in code.
            n += u64::from(has_cr && blocks.may_be_code);
            // Quotes the line before had open already, unless they were in a list.
            if line.blanks >= quote_blanks {
                n -= line.quotes.min(quotes) as u64;
            }
            quotes = line.quotes;
            quote_blanks = line.blanks;
            // One more item of the same list.
            n -= u64::from(line.item.is_some() && line.item == item);
            item = line.item;
            let is_rule = |b| matches!(b, b'|' | b'-' | b':' | b' ' | b'\t');
            if previous_row > 0 && line.content.bytes().all(is_rule) && text.contains('-') {
                // The line before was the header: it is read a second time, as one.
                in_table = true;
                n += previous + previous_row;
            }
            let row = if text.contains('|') { 1 + cells } else { 0 };
            if in_table {
                n += row.max(2);
            }
            previous_row = row;
            nodes += n;
            previous = n;
        }
        blocks.end_line();
    }
    (nodes, definitions)
}

/// Whether `line` is all of a link definition in its plainest form:
/// `[label]: destination "title"`.
fn is_definition(line: &str) -> bool {
    let plain = |s: &str, not: &[char]| !s.is_empty() && !s.contains(not);
    let Some((label, rest)) = line.strip_prefix('[').and_then(|l| l.split_once("]:")) else {
        return false;
    };
    let rest = rest.trim_matches([' ', '\t']);
    let (destination, title) = rest.split_once([' ', '\t']).unwrap_or((rest, "\"\""));
    let title = title.trim_start_matches([' ', '\t']);
    let title = title.strip_prefix('"').and_then(|t| t.strip_suffix('"'));
    let destination = destination
        .strip_prefix('<')
        .and_then(|d| d.strip_suffix('>'))
        .unwrap_or(destination);
    !label.starts_with('^')
        && !label.trim().is_empty()
        && plain(label, &['[', ']', '\\'])
        && plain(destination, &['<', '>', '(', ')', '\\'])
        && title.is_some_and(|t| !t.contains(['"', '\\']))
}

/// Memory one slot of the parser's table of link definitions takes.
const DEFINITION_BYTES: u64 = 89;

/// Memory of the parser's table of `count` link definitions. It is a power of two in size,
/// seven eighths full at most, and next to the one half its size while it grows.
fn definitions_memory(count: u64) -> u64 {
    match count {
        0 => 0,
        _ => (count.div_ceil(7) * 8).next_power_of_two() * DEFINITION_BYTES * 3 / 2,
    }
}

/// Most nodes a line the parser reads as text makes, without those of its tabs; and how many
/// more its cells make if it is in a table. `is_item` when it surely starts with a list item.
fn line_nodes(line: &str, is_item: bool) -> (u64, u64) {
    let bytes = line.as_bytes();
    let is_blank = |b: Option<u8>| b.is_none_or(|b| matches!(b, b' ' | b'\t' | b'\n' | b'\r'));
    // Its text, and either the block it starts or the break before the next line.
    let mut nodes = 2;
    let mut cells = 0;
    // The box of a task is one node, brackets and all.
    let marker = bytes.iter().position(|b| !b" \t0123456789".contains(b));
    let box_end = marker
        .filter(|_| is_item)
        .and_then(|m| match bytes.get(m..m + 6) {
            Some(
                [
                    b'-' | b'+' | b'*' | b'.' | b')',
                    b' ',
                    b'[',
                    b' ' | b'x' | b'X',
                    b']',
                    b' ',
                ],
            ) => Some(m + 4),
            _ => None,
        });
    // Nothing yet but blanks and markers.
    let mut leading = true;
    // No text since the start of the line, or since the last node.
    let mut no_text = true;
    let mut escaped = false;
    let mut after_escaped = false;
    for (i, &b) in bytes.iter().enumerate() {
        let previous = i.checked_sub(1).and_then(|i| bytes.get(i)).copied();
        let next = bytes.get(i + 1).copied();
        // A node, and one for the text before it.
        let node = 1 + u64::from(!no_text);
        let was_escaped = std::mem::take(&mut escaped);
        let after_escaped = std::mem::replace(&mut after_escaped, was_escaped);
        let mut ends_node = false;
        nodes += match b {
            // Escaped, it is text; but a run of backticks is still a node.
            _ if was_escaped && b != b'`' => 0,
            b'>' if leading => 1,
            // A list and its item.
            b':' if leading => 2,
            b'-' | b'+' | b'*' if leading && is_blank(next) => 2,
            b'.' | b')' if leading && previous.is_some_and(|p| p.is_ascii_digit()) => 2,
            // One node each, and one for the text before the run.
            b'*' | b'_' | b'~' if previous == Some(b) && !after_escaped => 1,
            // Neither opens nor closes anything.
            b'*' | b'_' | b'~' if is_blank(previous) && is_blank(next) => 0,
            b'_' if previous.is_some_and(|p| p.is_ascii_alphanumeric())
                && next.is_some_and(|n| n.is_ascii_alphanumeric()) =>
            {
                0
            }
            b'*' | b'_' | b'~' => node,
            // A run of them is one node.
            b'`' => {
                ends_node = true;
                if previous == Some(b) && !was_escaped {
                    0
                } else {
                    node
                }
            }
            // Escapes split the text.
            b'\\' if next.is_some_and(|n| n.is_ascii_punctuation()) => {
                escaped = true;
                1
            }
            // With the character an entity stands for, kept aside.
            b'&' if next.is_some_and(|n| n == b'#' || n.is_ascii_alphabetic()) => node + 1,
            // One node with the `[` after it, which counts the text before both.
            b'!' if next == Some(b'[') => {
                ends_node = no_text;
                0
            }
            b']' if Some(i) == box_end => {
                ends_node = true;
                0
            }
            b'[' | b']' | b'<' => {
                ends_node = true;
                node
            }
            // A cell and its text, if any; those at both ends of a row only close it.
            b'|' if !leading => {
                let cell = bytes[i + 1..].trim_ascii_start();
                cells += match cell.first() {
                    None => 0,
                    Some(b'|') => 1,
                    Some(_) => 2,
                };
                0
            }
            _ => 0,
        };
        let is_marker = match b {
            b'>' | b':' => true,
            b'-' | b'+' | b'*' => is_blank(next),
            _ => false,
        };
        no_text = ends_node || (no_text && leading && (is_marker || is_blank(Some(b))));
        leading = !was_escaped
            && match b {
                // The label of a footnote, whose text can start with more markers.
                b':' if previous == Some(b']') => true,
                b' ' | b'\t' | b'.' | b')' => leading,
                _ => leading && (is_marker || b.is_ascii_digit()),
            };
    }
    (nodes, cells)
}

/// One heading-delimited part of the file.
#[derive(Debug, Default)]
struct Section {
    heading: Option<String>,
    buf: String,
}

impl Section {
    /// Memory it takes besides its rendered text. The unused end of a large one is never
    /// touched, so it is not counted.
    fn spare_memory(&self) -> u64 {
        const LARGE: usize = 128 * 1024;
        let block = text_memory(self.buf.capacity().min(self.buf.len() + LARGE));
        let heading = self
            .heading
            .as_ref()
            .map_or(0, |h| text_memory(h.capacity()));
        let len = self.buf.len() as u64;
        std::mem::size_of::<Self>() as u64 + heading + block.saturating_sub(len)
    }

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
    let input = blob.data.len() as u64;
    budget.hold_leased(input)?;
    let text = blob.text_lossy();
    budget.hold(text.len() as u64)?;
    drop(blob);
    budget.release(input);
    let source = text.strip_prefix('\u{feff}').unwrap_or(&text);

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
    let (nodes, definitions) = parser_nodes(body);
    let tree = nodes * PARSER_NODE_BYTES + definitions_memory(definitions);
    budget.hold(tree)?;
    let mut renderer = Renderer::new(cfg);
    let mut sections_seen = 1;
    // Text of the current section, as counted.
    let mut rendered = 0;
    for (i, event) in Parser::new_ext(body, OPTIONS).enumerate() {
        if i.is_multiple_of(CANCEL_CHECK_EVERY_EVENTS) {
            ctx.check_cancelled()?;
        }
        renderer.event(event);
        if renderer.sections.len() > sections_seen {
            // The one just finished takes more than its text.
            let finished = &renderer.sections[sections_seen - 1];
            budget.hold((finished.buf.len() - rendered) as u64 + finished.spare_memory())?;
            rendered = 0;
            sections_seen = renderer.sections.len();
            if sections_seen.is_multiple_of(HEARTBEAT_EVERY_SECTIONS) {
                ctx.heartbeat(format!("section {sections_seen}"));
            }
        }
        let text = renderer.buf().len();
        budget.hold(text.saturating_sub(rendered) as u64)?;
        rendered = rendered.max(text);
    }
    ctx.check_cancelled()?;
    budget.release(tree + text.len() as u64);
    drop(text);

    // What every document carries besides its own texts.
    let template = Document {
        fields,
        meta,
        ..Document::default()
    };
    let mut docs = Vec::new();
    if cfg.split_on_headings {
        // One by one, so that the text of a section goes as its document comes.
        for section in renderer.sections {
            let rendered = section.buf.len() as u64;
            let content = section.content();
            if content.is_empty() {
                continue;
            }
            let mut doc = template.clone();
            doc.id = Document::with_id(format!("{base}_s{}", docs.len() + 1), "").id;
            doc.content = content;
            doc.title = section.heading.clone().or_else(|| fm_title.clone());
            doc.meta.section = section.heading;
            budget.release(rendered);
            budget.hold_document(&doc)?;
            docs.push(doc);
        }
    } else {
        // The document that joins the sections; each goes as it is added.
        let rendered: usize = renderer.sections.iter().map(|s| s.buf.len() + 2).sum();
        budget.hold(rendered as u64)?;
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
            budget.release(2 * rendered as u64);
            budget.hold_document(&doc)?;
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
            budget.held() <= limits.max_memory(),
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
        for md in ["*a", "[a]", "a\n\n", "- a\n", "a|a\n-|-\n\n"] {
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
            "| a | b | c |\n|---|---|---|\n|  | |x|\n||  ||\n",
            "a\rb\r\r| c | |\r|-|-|\r| d | |\r\n",
            "    a\r\n\tb\rc\r\n\r\n      \td\r\n",
            "10. a\n\n    ```\n    b\n    ```\n\n        c\n",
            "> ```\n> \ta\r\n>  ```\n\n",
            "```\n\na\n```\n",
            "*a* __b__ ~~c~~ `d` &amp; \\* ![e](f) <b>\n",
            "term\n: one\n: two\n\n",
            "\tcode\n",
            "    a\n\n\n    b\n",
            "[^1]: a\n\n    b\n\n",
            "- a\n\n  b\n\n  - c\n\n    d\n\n",
        ] {
            let md = md.repeat(20);
            let nodes = Parser::new_ext(&md, OPTIONS)
                .filter(|e| !matches!(e, Event::End(_)))
                .count() as u64;
            assert!(nodes <= parser_nodes(&md).0, "{nodes} {:.40?}", md);
        }
        let md = format!("[^a]: <script>\r\n{}", "\r\n".repeat(1_000));
        let nodes = Parser::new_ext(&md, OPTIONS)
            .filter(|e| !matches!(e, Event::End(_)))
            .count() as u64;
        assert!(nodes <= parser_nodes(&md).0, "{nodes}");
    }

    #[test]
    fn blank_lines_in_text_are_not_counted() {
        for (blank, text) in [
            ("Text\n \n", "Text\n\n"),
            ("Text\r\n  \r\n", "Text\r\n\r\n"),
            ("- a\n  \n", "- a\n\n"),
            ("## a\n \nb\n \n", "## a\n\nb\n\n"),
        ] {
            let nodes = [blank, text].map(|md| parser_nodes(&md.repeat(1_000)));
            assert_eq!(nodes[0], nodes[1], "{blank:?}");
        }
    }

    #[test]
    fn markup_is_counted_wherever_a_fence_or_an_html_block_may_have_ended() {
        for start in [
            // Closed by its fence, or by the end of the list or quote around it.
            "```\na\n```\n",
            "  ~~~~ js\n~~~\n ~~~~~  \n",
            "- a\n  ```\n  b\n",
            "> ```\n> a\n\n",
            "- > ```\n",
            "- a\n\n    ```\n    b\n    ```\n",
            // Not a fence.
            "``` a`b\n",
            "a\n    ```\n",
            "\\```\n",
            // An HTML block hides the fence, then ends.
            "<div>\n```\n\n",
            "<!-- a\n\n```\n-->\n",
            "<pre>\n```\n</pre>\n",
            "- <div>\n",
            "> <!--\n\n",
            "<!-- a -->\n",
            "a\n<b>\n",
            "a\r```\r",
            "a\u{b}\n- b\n  ```\n\u{b}\n",
            "```\ra\n```\n",
            "```\na\n```\rb\n",
            "    ```\n",
            "-  a\n\n       ```\n",
            "> - a\n>   ```\n> b\n",
            "> ```\n> a\n>  ```\n",
            "<!-- a\r-->\n",
            // More different fences than are followed.
            "- a\n  ```\n- a\n  ````\n- a\n  `````\n- a\n  ~~~\n- a\n  ~~~~\n- a\n  ~~~~~\n- a\n  ~~~~~~\n",
        ] {
            let md = format!("{start}{}", "*b* `c` [d]\n".repeat(100));
            let nodes = Parser::new_ext(&md, OPTIONS)
                .filter(|e| !matches!(e, Event::End(_)))
                .count() as u64;
            assert!(nodes > 150, "{start:?} leaves markup open: {nodes}");
            assert!(nodes <= parser_nodes(&md).0, "{start:?}");
        }
    }

    #[tokio::test]
    async fn text_the_parser_does_not_look_into_is_not_counted_as_markup() {
        let fence = |lines: &str, times| format!("# a\n\n```\n{}```\n", lines.repeat(times));
        let coordinates = fence("\t\t\t\t[\n\t\t\t\t\t2.35,\n\t\t\t\t],\n", 40_000);
        for md in [
            coordinates.clone(),
            fence("/******************************/\nvoid f(void);\n", 20_000),
            fence("| col_a | col_b | 1 |\n", 40_000),
            fence("card=************4242\n", 40_000),
            "```js\nconst a = [1, 2]; // *x* _y_ <b>\n```\n\n".repeat(20_000),
            "<div><b>a</b><i>b</i><img src='*_*'></div>\n\nb\n\n".repeat(20_000),
            format!("<!--\n{}\n\n<d>\n-->\n", "**a** [b] `c` ".repeat(9)).repeat(10_000),
            // Whatever came before.
            format!("50%\r100%\n\n{coordinates}"),
            format!("- a\n  - b\n\n    ````\n    ```\n    c\n    ```\n    ````\n\n{coordinates}"),
            format!("- a\n  - b\n\n    ```\n    ```\n\n    ~~~\n    ~~~\n\n{coordinates}"),
            fence("\x1b[2K\r\x1b[32m[INFO]\x1b[0m layer: [==>  ]\n", 40_000),
            "\tif (a[1] < b) { *p = `x`; }\n".repeat(40_000),
            format!(
                "> ```\n{}> ```\n\n",
                "> {\"id\": [1], \"a_b\": *x*, `y`}\n".repeat(9)
            )
            .repeat(4_000),
            format!(
                "1.  a\n\n    ```\n{}    ```\n\n",
                "    [\"a_b\", *c*, `d`]\n".repeat(9)
            )
            .repeat(4_000),
        ] {
            let limits = DecodeLimits {
                max_decoded_bytes: 3 * md.len() as u64,
                ..DecodeLimits::default()
            };
            let docs = MarkdownExtractorPlugin::with_limits(limits)
                .execute(&ActivityContext::noop(), input(&md), serde_json::json!({}))
                .await;
            assert!(docs.is_ok(), "{:?}: {:?}", &md[..40], docs.err());
        }
    }

    /// Six million of them take 1.1 GB, and their file is let through.
    #[test]
    fn link_definitions_are_counted_for_their_table() {
        let md = "[1]: https://e.com/a_b\n[a b]: </x> \"A *t*\"\n\n[c]: d\n";
        assert_eq!(parser_nodes(&md.repeat(1_000)), (1, 3_000));
        let limit = DecodeLimits::default().max_memory();
        assert!(definitions_memory(6_000_000) < limit * 2 / 3);
        assert!(definitions_memory(8_000_000) > limit);
        // Those that may be text are counted as such.
        for text in ["a\n[b]: c\n", "[^a]: b\n", "[a]: b c\n", "[a](b)]: c\n"] {
            assert_eq!(parser_nodes(text).1, 0, "{text:?}");
        }
    }

    #[test]
    fn ordinary_blocks_are_counted_for_the_nodes_they_make() {
        for (md, nodes) in [
            ("> > quoted mail line\n> reply\n\n", 6),
            ("## Section\n\nIts text, in one line.\n\n", 4),
            ("![alt](https://cdn.example.com/1.png \"title\")\n\n", 5),
            ("A \\_escaped\\_ \\*char\\*\n", 6),
            ("<https://example.com/1> and https://e.com/a_b_c_1\n", 3),
            ("- [x] done\n- [ ] todo\n", 8),
            ("123456\n", 2),
            ("a | b * c\n", 2),
            ("<details>\n<summary>*a*</summary>\n[b]\n</details>\n\n", 6),
            ("```js\na = [b, *c]\n```\n\n", 3),
            // A lone `\r` ends a line, and says nothing of the next ones.
            ("## A\r\rb\r\r", 4),
            ("a\r\r\n", 2),
            ("*a*\rb\n\n", 7),
        ] {
            let (counted, _) = parser_nodes(&md.repeat(1_000));
            assert!(counted <= nodes * 1_000 + 10, "{md:?}: {counted}");
        }
    }

    #[test]
    fn blank_cells_are_counted_for_the_only_node_they_make() {
        let (nodes, _) = parser_nodes(&format!(
            "|a|b|c|d|\n|-|-|-|-|\n{}",
            "|1| | ||\n".repeat(1_000)
        ));
        assert!(nodes <= 7 * 1_000 + 40, "{nodes}");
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
