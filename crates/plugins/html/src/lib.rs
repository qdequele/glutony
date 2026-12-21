//! # `html_extractor`
//!
//! Built-in meili-ingest plugin that turns an HTML page into one text [`Document`]
//! using [`scraper`](https://crates.io/crates/scraper).
//!
//! * `title` comes from `<title>`, falling back to the first `<h1>`.
//! * Boilerplate (`script, style, noscript, nav, footer, header, aside, template,
//!   svg`) is removed, then text is taken from `<main>` or `<article>` when present,
//!   else `<body>`, else the whole document.
//! * Block-level elements become separate lines; whitespace is collapsed.
//! * `fields.description` (from `<meta name="description">`) when
//!   `include_meta_description` (default true), `fields.links` (list of `href`s in
//!   the content root) when `extract_links` (default false).
//! * `_meta.language` from `<html lang>` or `<meta name="language">`.
//!
//! The HTML standard gives parsers steps that scan every open element, or rebuild
//! every unclosed formatting element, once per tag. A crafted page of a few hundred KB
//! can turn them into hours of CPU or gigabytes of nodes, so the page is parsed one tag
//! at a time ([`parse_page`]), off the async runtime, and refused when it nests deeper
//! than [`MAX_DEPTH`], gives one tag more than [`MAX_ATTRIBUTES`] attributes, or takes
//! more memory than the worker's [`DecodeLimits`] allow.

use std::collections::HashSet;

use ego_tree::NodeRef;
use ego_tree::iter::Edge;
use html5ever::tendril::{StrTendril, TendrilSink};
use html5ever::{ParseOpts, parse_document};
use meili_ingest_plugin_sdk::DecodeLimits;
use meili_ingest_plugin_sdk::limits::DecodeBudget;
use meili_ingest_plugin_sdk::prelude::*;
use scraper::{ElementRef, Html, HtmlTreeSink, Node, Selector};
use serde::Deserialize;

/// Plugin name, as referenced by `steps[].plugin`.
pub const NAME: &str = "html_extractor";

/// Elements dropped before text extraction.
const NOISE_SELECTOR: &str = "script, style, noscript, nav, footer, header, aside, template, svg";

/// Elements that start a new line in the extracted text.
const BLOCK_TAGS: &[&str] = &[
    "address",
    "article",
    "aside",
    "blockquote",
    "br",
    "dd",
    "details",
    "dialog",
    "div",
    "dl",
    "dt",
    "fieldset",
    "figcaption",
    "figure",
    "footer",
    "form",
    "h1",
    "h2",
    "h3",
    "h4",
    "h5",
    "h6",
    "header",
    "hgroup",
    "hr",
    "li",
    "main",
    "nav",
    "ol",
    "p",
    "pre",
    "section",
    "summary",
    "table",
    "tbody",
    "tfoot",
    "thead",
    "tr",
    "ul",
];

/// Elements separated from their siblings by a tab (table cells).
const CELL_TAGS: &[&str] = &["td", "th"];

/// Deepest nesting a page may have. Browsers flatten a page past 512 levels, and real
/// pages stay under 100; the margin is for old pages that never close their `<font>`s,
/// each of which nests the rest of the page one level deeper.
const MAX_DEPTH: usize = 2_048;

/// Tags between two looks at the depth, which walks up from the last node made.
const DEPTH_CHECK_EVERY: usize = 16;

/// Most attributes one tag may carry. The tokenizer compares each new attribute with
/// all the previous ones; real tags have a few dozen at most.
const MAX_ATTRIBUTES: usize = 20_000;

/// Most bytes handed to the parser between two looks at the tree and at cancellation.
const PIECE_BYTES: usize = 64 * 1024;

/// Memory one node of the parsed tree takes before its attributes: the node, and its
/// links to its parent, siblings and children.
const TREE_NODE_BYTES: u64 =
    (std::mem::size_of::<Node>() + 5 * std::mem::size_of::<usize>()) as u64;

/// Memory one attribute takes: its qualified name and its value.
const ATTRIBUTE_BYTES: u64 = std::mem::size_of::<(html5ever::QualName, StrTendril)>() as u64;

/// The HTML extractor plugin. Stateless; construct with [`HtmlExtractorPlugin::new`].
#[derive(Debug, Clone, Default)]
pub struct HtmlExtractorPlugin {
    limits: DecodeLimits,
}

impl HtmlExtractorPlugin {
    /// Create the plugin.
    pub fn new() -> Self {
        Self::default()
    }

    /// Create the plugin with the worker's [`DecodeLimits`].
    pub fn with_limits(limits: DecodeLimits) -> Self {
        Self { limits }
    }
}

/// Step configuration for [`HtmlExtractorPlugin`].
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Config {
    /// Collect the `href` of every `<a>` in the content root into `fields.links`.
    extract_links: bool,
    /// Copy `<meta name="description">` into `fields.description`.
    include_meta_description: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            extract_links: false,
            include_meta_description: true,
        }
    }
}

fn parse_config(value: serde_json::Value) -> Result<Config, PluginError> {
    if value.is_null() {
        return Ok(Config::default());
    }
    serde_json::from_value(value).map_err(|e| PluginError::InvalidConfig(e.to_string()))
}

/// Meilisearch-safe id derived from the blob's filename stem (a UUID when unknown).
fn base_id(blob: &Blob) -> String {
    blob.id_stem("")
}

/// Provenance metadata for the document produced from `blob`.
fn base_meta(blob: &Blob) -> DocumentMeta {
    DocumentMeta {
        source: blob.filename.clone(),
        filename: blob.filename.clone(),
        mime: Some(blob.mime.clone()),
        ..DocumentMeta::default()
    }
}

/// How far into the page the `<meta charset>` prescan looks, as in the HTML spec.
const PRESCAN_BYTES: usize = 1024;

/// Decode the page's bytes into text.
///
/// In order: a byte order mark; then UTF-8 when the bytes are valid UTF-8 (servers
/// and templates often declare a legacy charset for pages that are really UTF-8,
/// and honouring it would garble them); then `transport_charset`, the `charset` of
/// the HTTP `Content-Type` the page was served with ([`Blob::charset`]), which the
/// HTML standard ranks above `<meta>`; then the charset a `<meta>` in the first
/// [`PRESCAN_BYTES`] declares; and lossy UTF-8 when nothing usable is declared.
/// Unknown labels are skipped. A UTF-16 `Content-Type` is honoured, while a `<meta>`
/// declaring UTF-16 is read as UTF-8, as the spec says.
fn decode_html(bytes: &[u8], transport_charset: Option<&str>) -> String {
    if let Some((encoding, bom_len)) = encoding_rs::Encoding::for_bom(bytes) {
        return encoding
            .decode_without_bom_handling(&bytes[bom_len..])
            .0
            .into_owned();
    }
    if let Ok(text) = std::str::from_utf8(bytes) {
        return text.to_owned();
    }
    let transport =
        transport_charset.and_then(|label| encoding_rs::Encoding::for_label(label.as_bytes()));
    match transport.or_else(|| declared_charset(&bytes[..bytes.len().min(PRESCAN_BYTES)])) {
        Some(encoding) => encoding.decode_without_bom_handling(bytes).0.into_owned(),
        None => String::from_utf8_lossy(bytes).into_owned(),
    }
}

/// The encoding a `<meta charset=…>` or `<meta http-equiv="Content-Type"
/// content="…; charset=…">` in `head` names, when it is a known WHATWG label.
///
/// A declared UTF-16 is read as UTF-8, as the spec says: a page whose bytes reached
/// this point is not UTF-16, or it would have carried a byte order mark.
fn declared_charset(head: &[u8]) -> Option<&'static encoding_rs::Encoding> {
    let lower = head.to_ascii_lowercase();
    let mut rest = lower.as_slice();
    while let Some(start) = find(rest, b"<meta") {
        let tag = &rest[start + 5..];
        let end = tag.iter().position(|&b| b == b'>').unwrap_or(tag.len());
        let tag = &tag[..end];
        rest = &rest[start + 5 + end..];

        let Some(at) = find(tag, b"charset") else {
            continue;
        };
        let value = tag[at + 7..].trim_ascii_start();
        let Some(value) = value.strip_prefix(b"=") else {
            continue;
        };
        let value = value.trim_ascii_start();
        let value = value
            .strip_prefix(b"\"")
            .or_else(|| value.strip_prefix(b"'"))
            .unwrap_or(value);
        let len = value
            .iter()
            .position(|b| matches!(b, b'"' | b'\'' | b';' | b'/' | b'>') || b.is_ascii_whitespace())
            .unwrap_or(value.len());
        let Some(encoding) = encoding_rs::Encoding::for_label(&value[..len]) else {
            continue;
        };
        if encoding == encoding_rs::UTF_16BE || encoding == encoding_rs::UTF_16LE {
            return Some(encoding_rs::UTF_8);
        }
        return Some(encoding);
    }
    None
}

/// Index of the first occurrence of `needle` in `haystack`.
fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// Where [`check_attributes`] is inside a tag.
#[derive(Clone, Copy, PartialEq)]
enum TagState {
    BeforeName,
    Name,
    AfterName,
    BeforeValue,
    Quoted(u8),
    Unquoted,
}

/// Refuse a page with a tag of more than [`MAX_ATTRIBUTES`] attributes, in one linear
/// pass over the source. The attributes of repeated `<html>` and `<body>` tags are
/// counted together, since the parser merges them into one element.
///
/// Comments and the text of scripts and styles are skipped: what looks like a tag there
/// is not one.
fn check_attributes(source: &str) -> Result<(), PluginError> {
    let bytes = source.as_bytes();
    let mut merged = 0;
    let mut i = 0;
    while let Some(at) = bytes[i..].iter().position(|&b| b == b'<') {
        i += at + 1;
        if bytes[i..].starts_with(b"!--") {
            i = source[i..].find("-->").map_or(bytes.len(), |p| i + p);
            continue;
        }
        if !bytes.get(i).is_some_and(u8::is_ascii_alphabetic) {
            continue;
        }
        let name_len = bytes[i..]
            .iter()
            .position(|b| matches!(b, b'/' | b'>') || b.is_ascii_whitespace())
            .unwrap_or(bytes.len() - i);
        let name = &bytes[i..i + name_len];
        i += name_len;

        let mut count = 0;
        let mut state = TagState::BeforeName;
        while let Some(&b) = bytes.get(i) {
            let space = b.is_ascii_whitespace();
            state = match state {
                TagState::Quoted(q) if b == q => TagState::BeforeName,
                TagState::Quoted(q) => TagState::Quoted(q),
                _ if b == b'>' => break,
                TagState::BeforeValue if space => TagState::BeforeValue,
                TagState::BeforeValue if matches!(b, b'"' | b'\'') => TagState::Quoted(b),
                TagState::BeforeValue => TagState::Unquoted,
                TagState::Unquoted if space => TagState::BeforeName,
                TagState::Unquoted => TagState::Unquoted,
                TagState::Name | TagState::AfterName if b == b'=' => TagState::BeforeValue,
                TagState::Name if space => TagState::AfterName,
                TagState::AfterName if space => TagState::AfterName,
                _ if b == b'/' => TagState::BeforeName,
                TagState::Name => TagState::Name,
                TagState::BeforeName if space => TagState::BeforeName,
                TagState::BeforeName | TagState::AfterName => {
                    count += 1;
                    TagState::Name
                }
            };
            i += 1;
        }
        if name.eq_ignore_ascii_case(b"html") || name.eq_ignore_ascii_case(b"body") {
            merged += count;
            count = merged;
        }
        if count > MAX_ATTRIBUTES {
            return Err(PluginError::InvalidInput(format!(
                "{NAME}: a tag of the page has more than {MAX_ATTRIBUTES} attributes, the most \
                 this plugin parses; nothing was indexed. Remove them from the page"
            )));
        }
        for raw in ["script", "style"] {
            if name.eq_ignore_ascii_case(raw.as_bytes()) {
                i = end_of_raw_text(bytes, i, raw.as_bytes());
            }
        }
    }
    Ok(())
}

/// Index of the `</name` that closes the raw text starting at `from`, or the end.
fn end_of_raw_text(bytes: &[u8], from: usize, name: &[u8]) -> usize {
    let from = from.min(bytes.len());
    bytes[from..]
        .windows(name.len() + 2)
        .position(|w| w.starts_with(b"</") && w[2..].eq_ignore_ascii_case(name))
        .map_or(bytes.len(), |p| from + p)
}

/// Parse a page as [`Html::parse_document`] does, one tag at a time, so that it can be
/// stopped: by cancellation, by a page nested deeper than [`MAX_DEPTH`], or by a tree
/// that outgrows `budget`.
///
/// The depth is read from the tree rather than from the tags, so an unclosed `<p>` or
/// `<li>`, which the parser closes itself, does not count. Nodes are charged after the
/// tag that made them: one tag adds at most [`MAX_DEPTH`] of them.
fn parse_page(
    ctx: &ActivityContext,
    source: &str,
    budget: &mut DecodeBudget,
) -> Result<Html, PluginError> {
    check_attributes(source)?;
    let bytes = source.as_bytes();
    let mut parser = parse_document(
        HtmlTreeSink::new(Html::new_document()),
        ParseOpts::default(),
    );
    let mut start = 0;
    let mut nodes_seen = 0;
    let mut tags = 0_usize;
    while start < source.len() {
        ctx.check_cancelled()?;
        let limit = source.floor_char_boundary(start.saturating_add(PIECE_BYTES));
        let end = bytes[start + 1..limit]
            .iter()
            .position(|&b| b == b'<')
            .map_or(limit, |p| start + 1 + p);
        parser.process(StrTendril::from_slice(&source[start..end]));
        start = end;
        tags += 1;

        let html = parser.tokenizer.sink.sink.0.borrow();
        let nodes = html.tree.nodes();
        let added = nodes.len() - nodes_seen;
        if added == 0 {
            continue;
        }
        nodes_seen = nodes.len();
        let attributes: usize = nodes
            .rev()
            .take(added)
            .filter_map(|n| n.value().as_element())
            .map(|e| e.attrs.len())
            .sum();
        budget.add_bytes(added as u64 * TREE_NODE_BYTES + attributes as u64 * ATTRIBUTE_BYTES)?;
        // The last node made is the deepest of those a tag adds.
        let deepest = html.tree.nodes().next_back();
        if tags.is_multiple_of(DEPTH_CHECK_EVERY)
            && deepest.is_some_and(|n| n.ancestors().nth(MAX_DEPTH).is_some())
        {
            return Err(PluginError::InvalidInput(format!(
                "{NAME}: the page nests more than {MAX_DEPTH} elements inside each other, the \
                 most this plugin parses; nothing was indexed. Close the tags the page leaves \
                 open"
            )));
        }
    }
    Ok(parser.finish())
}

/// Parse a CSS selector; the selectors used here are constants, so failure is a bug.
fn selector(css: &str) -> Result<Selector, PluginError> {
    Selector::parse(css)
        .map_err(|e| PluginError::NonRetryable(format!("invalid selector {css:?}: {e}")))
}

/// Collapse all whitespace runs into single spaces and trim.
fn collapse(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Text of the first element matching `css`, collapsed; `None` when missing or blank.
fn first_text(doc: &Html, css: &str) -> Result<Option<String>, PluginError> {
    let sel = selector(css)?;
    Ok(doc
        .select(&sel)
        .map(|e| collapse(&e.text().collect::<String>()))
        .find(|t| !t.is_empty()))
}

/// Elements matching `sel` that are still attached to the document, in document order.
///
/// [`Html::select`] walks every node of the arena, including the descendants of the
/// subtrees [`remove_noise`] detached, so after removal it would still find an
/// `<h1>` inside a dropped `<header>`. Selecting from the root element walks the
/// live tree only.
fn live_select<'a, 'b>(
    doc: &'a Html,
    sel: &'b Selector,
) -> impl Iterator<Item = ElementRef<'a>> + use<'a, 'b> {
    doc.tree
        .root()
        .children()
        .filter_map(ElementRef::wrap)
        .flat_map(move |root| root.select(sel))
}

/// `attr` of the first element matching `css`, trimmed; `None` when missing or blank.
fn first_attr(doc: &Html, css: &str, attr: &str) -> Result<Option<String>, PluginError> {
    let sel = selector(css)?;
    Ok(doc
        .select(&sel)
        .filter_map(|e| e.value().attr(attr))
        .map(|v| v.trim().to_owned())
        .find(|v| !v.is_empty()))
}

/// Detach every element matching [`NOISE_SELECTOR`] from the tree.
fn remove_noise(doc: &mut Html) -> Result<(), PluginError> {
    let sel = selector(NOISE_SELECTOR)?;
    let ids: Vec<_> = doc.select(&sel).map(|e| e.id()).collect();
    for id in ids {
        if let Some(mut node) = doc.tree.get_mut(id) {
            node.detach();
        }
    }
    Ok(())
}

/// Walk `node` in document order, appending text and line/cell separators to `out`.
///
/// Iterative on purpose: the parser puts no limit on nesting depth, and a walk that
/// recursed once per level would overflow the thread stack (aborting the worker
/// process) on a page of a few hundred thousand nested tags.
fn append_text(node: NodeRef<'_, Node>, out: &mut String) {
    for edge in node.traverse() {
        match edge {
            Edge::Open(n) => match n.value() {
                // Newlines inside a text node are plain whitespace in HTML; only
                // block elements start new lines.
                Node::Text(t) => out.push_str(&t.replace(['\n', '\r'], " ")),
                Node::Element(el) => {
                    let name = el.name();
                    if BLOCK_TAGS.contains(&name) {
                        out.push('\n');
                    } else if CELL_TAGS.contains(&name) {
                        out.push('\t');
                    }
                }
                // Comments, doctype, processing instructions and the document root.
                _ => {}
            },
            Edge::Close(n) => {
                if let Node::Element(el) = n.value()
                    && BLOCK_TAGS.contains(&el.name())
                {
                    out.push('\n');
                }
            }
        }
    }
}

/// Extract readable text under `root`: one line per block, whitespace collapsed
/// within a line, blank lines dropped.
fn text_of(root: NodeRef<'_, Node>) -> String {
    let mut raw = String::new();
    append_text(root, &mut raw);
    raw.lines()
        .map(|line| {
            line.split('\t')
                .map(collapse)
                .filter(|cell| !cell.is_empty())
                .collect::<Vec<_>>()
                .join("\t")
        })
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

/// Unique, non-empty `href`s of the `<a>` elements under `root`, in document order.
fn links_of(root: ElementRef<'_>) -> Result<Vec<String>, PluginError> {
    let sel = selector("a[href]")?;
    let mut seen = HashSet::new();
    let mut links = Vec::new();
    for a in root.select(&sel) {
        if let Some(href) = a
            .value()
            .attr("href")
            .map(str::trim)
            .filter(|h| !h.is_empty())
            && seen.insert(href.to_owned())
        {
            links.push(href.to_owned());
        }
    }
    Ok(links)
}

/// The element whose text is the page content: `<main>`, else `<article>`, else `<body>`.
fn content_root(doc: &Html) -> Result<Option<ElementRef<'_>>, PluginError> {
    for css in ["main", "article", "body"] {
        let sel = selector(css)?;
        if let Some(el) = live_select(doc, &sel).next() {
            return Ok(Some(el));
        }
    }
    Ok(None)
}

/// Turn one page into its document; `None` when it holds neither text nor a title.
/// CPU-bound, and may wait for memory: runs inside [`run_blocking`].
fn extract(
    ctx: &ActivityContext,
    blob: &Blob,
    cfg: &Config,
    limits: DecodeLimits,
) -> Result<Option<Document>, PluginError> {
    let base = base_id(blob);
    let mut meta = base_meta(blob);
    let mut budget = DecodeBudget::new(limits, NAME).with_memory(ctx.memory().clone());
    budget.add_bytes(blob.data.len() as u64)?;
    let source = decode_html(&blob.data, blob.charset.as_deref());
    // The copy the tree's texts are made of, and the text extracted from it.
    budget.add_bytes(2 * source.len() as u64)?;

    let mut doc = parse_page(ctx, &source, &mut budget)?;
    ctx.check_cancelled()?;

    // Head-level information first: it may live inside elements we are about to drop.
    let title_tag = first_text(&doc, "title")?;
    let description = if cfg.include_meta_description {
        first_attr(&doc, r#"meta[name="description" i]"#, "content")?
    } else {
        None
    };
    let language = first_attr(&doc, "html[lang]", "lang")?
        .or(first_attr(&doc, r#"meta[name="language" i]"#, "content")?)
        .or(first_attr(
            &doc,
            r#"meta[http-equiv="content-language" i]"#,
            "content",
        )?);

    remove_noise(&mut doc)?;
    ctx.check_cancelled()?;

    let title = match title_tag {
        Some(t) => Some(t),
        None => {
            let h1 = selector("h1")?;
            live_select(&doc, &h1)
                .map(|e| collapse(&e.text().collect::<String>()))
                .find(|t| !t.is_empty())
        }
    };

    let (content, links) = match content_root(&doc)? {
        Some(root) => {
            let links = if cfg.extract_links {
                links_of(root)?
            } else {
                Vec::new()
            };
            (text_of(*root), links)
        }
        None => (text_of(doc.tree.root()), Vec::new()),
    };
    ctx.heartbeat("html parsed");

    if content.is_empty() && title.is_none() {
        return Ok(None);
    }

    meta.language = language;
    let mut document = Document::with_id(base, content);
    document.title = title;
    document.meta = meta;
    if let Some(d) = description {
        document
            .fields
            .insert("description".into(), serde_json::Value::String(d));
    }
    if cfg.extract_links {
        document
            .fields
            .insert("links".into(), serde_json::Value::from(links));
    }
    tracing::debug!(
        plugin = NAME,
        chars = document.content.len(),
        "extracted html"
    );
    budget.add_document(&document)?;
    Ok(Some(document))
}

#[async_trait]
impl Plugin for HtmlExtractorPlugin {
    fn manifest(&self) -> PluginManifest {
        PluginManifest::new(NAME, env!("CARGO_PKG_VERSION"))
            .description(
                "Extracts the title and readable text of an HTML page (boilerplate such as \
                 scripts, styles, navigation and footers removed), plus optional meta \
                 description and links.",
            )
            .accepts([InputKind::Bytes])
            .produces(OutputKind::Documents)
            .content_types(["text/html", "application/xhtml+xml"])
            .config_schema(serde_json::json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "extract_links": {
                        "type": "boolean",
                        "default": false,
                        "description": "Collect the href of every link in the content into `links`."
                    },
                    "include_meta_description": {
                        "type": "boolean",
                        "default": true,
                        "description": "Copy <meta name=\"description\"> into `description`."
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
        let document = run_blocking(move || extract(&ctx, &blob, &cfg, limits)).await??;
        Ok(PluginOutput::Documents(document.into_iter().collect()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PAGE: &str = r#"<!doctype html>
<html lang="fr-FR">
<head>
  <title>  Guide   d'installation </title>
  <meta name="description" content="Comment installer le produit.">
  <style>body { color: red }</style>
  <script>console.log("noise")</script>
</head>
<body>
  <header><h1>Site header</h1><a href="/home">Home</a></header>
  <nav><a href="/a">A</a><a href="/b">B</a></nav>
  <main>
    <h1>Installation</h1>
    <p>Étape   <b>une</b> : télécharger
       l'archive.</p>
    <p>Étape deux : lancer <a href="https://example.com/run">le script</a>
       ou <a href="https://example.com/run">le même lien</a> et <a href="/docs">la doc</a>.</p>
    <ul><li>Premier</li><li>Second</li></ul>
    <table><tr><th>Clé</th><th>Valeur</th></tr><tr><td>a</td><td>1</td></tr></table>
    <script>alert(1)</script>
  </main>
  <aside>Sidebar noise</aside>
  <footer>Copyright</footer>
</body>
</html>"#;

    fn input(html: &str) -> PluginInput {
        PluginInput::Bytes(Blob::new(
            html.as_bytes().to_vec(),
            "text/html",
            Some("docs/install guide.html".into()),
        ))
    }

    #[test]
    fn manifest_is_well_formed() {
        let m = HtmlExtractorPlugin::new().manifest();
        assert_eq!(m.name, NAME);
        assert!(m.accepts_kind(InputKind::Bytes));
        assert_eq!(m.produces, OutputKind::Documents);
        assert!(m.content_types.iter().any(|c| c == "text/html"));
        assert_eq!(
            m.config_schema["properties"]["extract_links"]["default"],
            false
        );
        assert_eq!(
            m.config_schema["properties"]["include_meta_description"]["default"],
            true
        );
    }

    #[tokio::test]
    async fn extracts_title_text_description_and_language() {
        let out = HtmlExtractorPlugin::new()
            .execute(&ActivityContext::noop(), input(PAGE), serde_json::json!({}))
            .await
            .unwrap();
        let docs = out.into_documents().unwrap();
        assert_eq!(docs.len(), 1);
        let doc = &docs[0];
        assert_eq!(doc.id, "docs_install_guide");
        assert_eq!(doc.title.as_deref(), Some("Guide d'installation"));
        assert_eq!(doc.fields["description"], "Comment installer le produit.");
        assert!(!doc.fields.contains_key("links"));
        assert_eq!(doc.meta.language.as_deref(), Some("fr-FR"));
        assert_eq!(
            doc.meta.filename.as_deref(),
            Some("docs/install guide.html")
        );
        assert_eq!(doc.meta.mime.as_deref(), Some("text/html"));
        assert_eq!(
            doc.content,
            "Installation\nÉtape une : télécharger l'archive.\nÉtape deux : lancer le script ou le même lien et la doc.\nPremier\nSecond\nClé\tValeur\na\t1"
        );
        for noise in [
            "Site header",
            "Sidebar",
            "Copyright",
            "console.log",
            "alert",
            "color: red",
        ] {
            assert!(
                !doc.content.contains(noise),
                "{noise:?} leaked into {:?}",
                doc.content
            );
        }
    }

    #[tokio::test]
    async fn config_controls_links_and_description() {
        let out = HtmlExtractorPlugin::new()
            .execute(
                &ActivityContext::noop(),
                input(PAGE),
                serde_json::json!({"extract_links": true, "include_meta_description": false}),
            )
            .await
            .unwrap();
        let docs = out.into_documents().unwrap();
        let doc = &docs[0];
        assert!(!doc.fields.contains_key("description"));
        assert_eq!(
            doc.fields["links"],
            serde_json::json!(["https://example.com/run", "/docs"])
        );
    }

    #[tokio::test]
    async fn falls_back_to_h1_and_body_without_main() {
        let html =
            "<html><body><h1>Only Heading</h1><div>Some <i>text</i></div><p></p></body></html>";
        let out = HtmlExtractorPlugin::new()
            .execute(&ActivityContext::noop(), input(html), serde_json::json!({}))
            .await
            .unwrap();
        let docs = out.into_documents().unwrap();
        assert_eq!(docs[0].title.as_deref(), Some("Only Heading"));
        assert_eq!(docs[0].content, "Only Heading\nSome text");
        assert_eq!(docs[0].meta.language, None);
        assert!(!docs[0].fields.contains_key("description"));
    }

    #[tokio::test]
    async fn empty_page_yields_no_documents() {
        let out = HtmlExtractorPlugin::new()
            .execute(
                &ActivityContext::noop(),
                input("<html><body><script>x()</script></body></html>"),
                serde_json::json!({}),
            )
            .await
            .unwrap();
        assert_eq!(out, PluginOutput::Documents(vec![]));
    }

    #[tokio::test]
    async fn invalid_config_is_rejected() {
        let err = HtmlExtractorPlugin::new()
            .execute(
                &ActivityContext::noop(),
                input(PAGE),
                serde_json::json!({"extract_links": 1}),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::InvalidConfig(_)), "got {err:?}");
    }

    /// The walk used to recurse once per level, so a page nested deeper than the thread
    /// stack aborted the whole worker process. The deepest page accepted must fit a
    /// small stack.
    #[test]
    fn the_deepest_accepted_page_does_not_overflow_the_stack() {
        let depth = MAX_DEPTH - 10;
        let html = format!(
            "<html><body>{}deep text{}</body></html>",
            "<div>".repeat(depth),
            "</div>".repeat(depth)
        );
        let doc = std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(move || {
                let blob = Blob::new(html.into_bytes(), "text/html", None);
                super::extract(
                    &ActivityContext::noop(),
                    &blob,
                    &Config::default(),
                    DecodeLimits::default(),
                )
            })
            .unwrap()
            .join()
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(doc.content, "deep text");
    }

    async fn refused(html: &str, limits: DecodeLimits) -> String {
        let err = HtmlExtractorPlugin::with_limits(limits)
            .execute(&ActivityContext::noop(), input(html), serde_json::json!({}))
            .await
            .unwrap_err();
        match err {
            PluginError::InvalidInput(m) => m,
            other => panic!("expected InvalidInput, got {other:?}"),
        }
    }

    /// Each `<div>` makes the parser scan all the open ones: 400 KB took seconds, and a
    /// few MB would have taken hours.
    #[tokio::test]
    async fn an_absurdly_nested_page_is_refused() {
        let m = refused(&"<div>".repeat(20_000), DecodeLimits::default()).await;
        assert!(m.contains("nests more than 2048"), "{m}");
    }

    /// Every `<p>` reopens all the unclosed formatting elements, so nodes multiply:
    /// this 19 KB page makes 2 million of them.
    #[tokio::test]
    async fn reopened_formatting_elements_are_charged_as_they_multiply() {
        let html = format!(
            "<p>{}{}",
            (0..1_000).map(|i| format!("<b a{i}>")).collect::<String>(),
            "<p>x".repeat(2_000)
        );
        let limits = DecodeLimits {
            max_decoded_bytes: 4 * 1024 * 1024,
            ..DecodeLimits::default()
        };
        let m = refused(&html, limits).await;
        assert!(m.contains("PARSER_MAX_DECODED_MB"), "{m}");
    }

    #[tokio::test]
    async fn a_tag_with_absurdly_many_attributes_is_refused() {
        let attrs: String = (0..=MAX_ATTRIBUTES).map(|i| format!(" a{i}")).collect();
        let m = refused(&format!("<p{attrs}>x"), DecodeLimits::default()).await;
        assert!(m.contains("attributes"), "{m}");
        // `<` does not end a tag, and repeated <body> tags are merged into one element.
        let m = refused(
            &format!("<p{}>x", attrs.replace(" a", " <a")),
            DecodeLimits::default(),
        )
        .await;
        assert!(m.contains("attributes"), "{m}");
        let bodies: String = (0..=MAX_ATTRIBUTES)
            .map(|i| format!("<body a{i}>"))
            .collect();
        let m = refused(&bodies, DecodeLimits::default()).await;
        assert!(m.contains("attributes"), "{m}");
    }

    #[test]
    fn long_values_scripts_and_comments_are_not_attributes() {
        let words = "word ".repeat(MAX_ATTRIBUTES + 1);
        for page in [
            format!("<p title=\"{words}\">x</p>"),
            format!("<p title = '{words}'>x</p>"),
            format!("<p>{words}</p>"),
            format!("<script>if (a<b) {{ {words} }}</SCRIPT><p>x"),
            format!("<!-- a <b {words} --><p>x"),
            format!("{}<p>x", "<img src=a alt=b/>".repeat(MAX_ATTRIBUTES)),
        ] {
            check_attributes(&page).unwrap();
        }
    }

    #[tokio::test]
    async fn a_cancelled_step_stops_the_parse() {
        let ctx = ActivityContext::noop();
        ctx.cancellation_flag()
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let mut budget = DecodeBudget::new(DecodeLimits::default(), NAME);
        let err = parse_page(&ctx, PAGE, &mut budget).unwrap_err();
        assert!(matches!(err, PluginError::Cancelled), "{err:?}");
    }

    /// Unclosed `<p>`, `<li>`, `<td>` and `<option>`, void elements, inline scripts and
    /// sloppy formatting, tens of thousands of times over.
    fn large_sloppy_page() -> String {
        let mut html = String::from("<!doctype html><title>Big</title><body><main><ul>");
        for i in 0..20_000 {
            html.push_str(&format!(
                "<li>item {i} &amp; <a href=/i/{i}>link<br><img src=x.png><input>\n"
            ));
        }
        html.push_str("</ul><table>");
        for i in 0..10_000 {
            html.push_str(&format!("<tr><td>r{i}<td><b>bold</b><td><font size=2>é"));
        }
        html.push_str("</table><script>for (i=0;i<n;i++) { a('<div>') }</script>");
        for i in 0..20_000 {
            html.push_str(&format!("<p>para {i} <i>it</i><hr><div>block</div>"));
        }
        html
    }

    #[tokio::test]
    async fn a_large_sloppy_page_is_extracted_with_the_default_limits() {
        let doc = extract(&large_sloppy_page()).await;
        assert!(doc.content.starts_with("item 0 & link\nitem 1"));
        assert!(doc.content.contains("para 19999 it"));
    }

    #[test]
    fn parsing_tag_by_tag_builds_the_same_tree() {
        let long_text = format!("<p>{}</p>", "é日本語 a&lt;b ".repeat(20_000));
        let pages = [
            PAGE,
            "",
            "plain é",
            "é<p>a < b &am",
            "<pre>\n\na</pre><textarea>\n<p></textarea>a&l",
            "<!-- <p> --><script>a<b</script><p title='<b>'>x<",
            "<table>x<b>y<tr><td>z</table><p><b>1<p>2</b>3",
            "a\r\n<p>b\r<p>c",
            &long_text,
        ];
        for page in pages {
            let mut budget = DecodeBudget::new(DecodeLimits::default(), NAME);
            let ours = parse_page(&ActivityContext::noop(), page, &mut budget).unwrap();
            let theirs = Html::parse_document(page);
            assert_eq!(ours.html(), theirs.html(), "{:.80}", page);
        }
    }

    async fn extract(html: &str) -> Document {
        let out = HtmlExtractorPlugin::new()
            .execute(&ActivityContext::noop(), input(html), serde_json::json!({}))
            .await
            .unwrap();
        out.into_documents().unwrap().remove(0)
    }

    async fn extract_bytes(bytes: &[u8]) -> Document {
        let out = HtmlExtractorPlugin::new()
            .execute(
                &ActivityContext::noop(),
                PluginInput::Bytes(Blob::new(bytes.to_vec(), "text/html", None)),
                serde_json::json!({}),
            )
            .await
            .unwrap();
        out.into_documents().unwrap().remove(0)
    }

    #[tokio::test]
    async fn a_page_declared_in_a_legacy_charset_is_decoded_with_it() {
        let doc = extract_bytes(
            b"<html><head><meta charset=\"windows-1252\"><title>Caf\xE9 r\xE9sum\xE9</title>\
              </head><body><p>Caf\xE9 r\xE9sum\xE9</p></body></html>",
        )
        .await;
        assert_eq!(doc.title.as_deref(), Some("Café résumé"));
        assert_eq!(doc.content, "Café résumé");

        // `iso-8859-1` is a WHATWG label for windows-1252, declared the http-equiv way.
        let doc = extract_bytes(
            b"<html><head><META HTTP-EQUIV='Content-Type' CONTENT='text/html; charset=ISO-8859-1'>\
              </head><body><p>na\xEFve</p></body></html>",
        )
        .await;
        assert_eq!(doc.content, "naïve");
    }

    async fn extract_served_as(bytes: &[u8], charset: &str) -> Document {
        let blob =
            Blob::new(bytes.to_vec(), "text/html", None).with_charset(Some(charset.to_owned()));
        let out = HtmlExtractorPlugin::new()
            .execute(
                &ActivityContext::noop(),
                PluginInput::Bytes(blob),
                serde_json::json!({}),
            )
            .await
            .unwrap();
        out.into_documents().unwrap().remove(0)
    }

    #[tokio::test]
    async fn the_http_content_type_charset_decodes_an_undeclared_page() {
        let doc = extract_served_as(
            b"<html><head><title>Caf\xE9</title></head><body><p>r\xE9sum\xE9</p></body></html>",
            "windows-1252",
        )
        .await;
        assert_eq!(doc.title.as_deref(), Some("Café"));
        assert_eq!(doc.content, "résumé");
    }

    #[tokio::test]
    async fn the_http_content_type_charset_wins_over_a_meta_declaration() {
        // Shift_JIS bytes for 日本語, served as Shift_JIS by a page whose template
        // wrongly says windows-1252.
        let doc = extract_served_as(
            b"<html><head><meta charset=\"windows-1252\"></head>\
              <body><p>\x93\xfa\x96{\x8c\xea</p></body></html>",
            "shift_jis",
        )
        .await;
        assert_eq!(doc.content, "日本語");
    }

    #[tokio::test]
    async fn an_unknown_http_charset_falls_back_to_the_meta_declaration() {
        let page =
            b"<html><head><meta charset=\"windows-1252\"></head><body><p>Caf\xE9</p></body></html>";
        assert_eq!(extract_served_as(page, "x-made-up").await.content, "Café");
    }

    #[tokio::test]
    async fn a_utf16_page_without_bom_is_decoded_with_the_http_charset() {
        let page: Vec<u8> = "<html><body><p>日本語</p></body></html>"
            .encode_utf16()
            .flat_map(u16::to_le_bytes)
            .collect();
        assert_eq!(extract_served_as(&page, "utf-16le").await.content, "日本語");
    }

    #[tokio::test]
    async fn valid_utf8_and_a_bom_win_over_the_http_charset() {
        let page = "<html><body><p>Café</p></body></html>".as_bytes();
        assert_eq!(extract_served_as(page, "shift_jis").await.content, "Café");

        let mut bytes = vec![0xEF, 0xBB, 0xBF];
        bytes.extend_from_slice(page);
        assert_eq!(
            extract_served_as(&bytes, "windows-1252").await.content,
            "Café"
        );
    }

    #[tokio::test]
    async fn a_shift_jis_page_is_decoded() {
        let doc = extract_bytes(
            b"<html><head><meta http-equiv=\"Content-Type\" content=\"text/html; charset=Shift_JIS\">\
              </head><body><p>\x93\xfa\x96{\x8c\xea</p></body></html>",
        )
        .await;
        assert_eq!(doc.content, "日本語");
    }

    #[tokio::test]
    async fn a_byte_order_mark_wins_and_is_stripped() {
        let mut bytes = vec![0xEF, 0xBB, 0xBF];
        bytes.extend_from_slice(
            "<html><head><meta charset=\"windows-1252\"></head><body><p>Café</p></body></html>"
                .as_bytes(),
        );
        let doc = extract_bytes(&bytes).await;
        assert_eq!(doc.content, "Café");
    }

    #[tokio::test]
    async fn valid_utf8_is_kept_despite_a_wrong_legacy_declaration() {
        let doc = extract_bytes(
            "<html><head><meta charset=\"iso-8859-1\"></head><body><p>Café</p></body></html>"
                .as_bytes(),
        )
        .await;
        assert_eq!(doc.content, "Café");
    }

    #[tokio::test]
    async fn the_h1_title_fallback_ignores_removed_boilerplate() {
        let doc = extract(
            "<html><body><header><h1>Acme Corp</h1></header>\
             <main><h1>Pricing</h1><p>Plans</p></main></body></html>",
        )
        .await;
        assert_eq!(doc.title.as_deref(), Some("Pricing"));
    }

    #[tokio::test]
    async fn the_content_root_ignores_removed_boilerplate() {
        let doc = extract(
            "<html><body><aside><article>Related teaser</article></aside>\
             <article>Real post</article></body></html>",
        )
        .await;
        assert_eq!(doc.content, "Real post");

        let doc =
            extract("<html><body><header><main>x</main></header><p>Body</p></body></html>").await;
        assert_eq!(doc.content, "Body");
    }

    #[tokio::test]
    async fn blocks_and_cells_nested_in_inline_elements_keep_their_separators() {
        let html = "<html><body><span><div>one<p>two</p>three</div></span>\
                    <table><tr><td><span>a</span></td><td><b>b</b></td></tr></table>\
                    <div><div><br>four</div></div></body></html>";
        let out = HtmlExtractorPlugin::new()
            .execute(&ActivityContext::noop(), input(html), serde_json::json!({}))
            .await
            .unwrap();
        let docs = out.into_documents().unwrap();
        assert_eq!(docs[0].content, "one\ntwo\nthree\na\tb\nfour");
    }

    #[tokio::test]
    async fn wrong_input_kind_is_invalid_input() {
        let err = HtmlExtractorPlugin::new()
            .execute(
                &ActivityContext::noop(),
                PluginInput::Documents(vec![Document::new("x")]),
                serde_json::json!({}),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::InvalidInput(_)), "got {err:?}");
    }
}
