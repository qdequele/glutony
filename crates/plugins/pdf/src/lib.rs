//! # `pdf_extractor`
//!
//! Built-in meili-ingest plugin that turns a PDF into text [`Document`]s using the
//! [`pdf-extract`](https://crates.io/crates/pdf-extract) crate.
//!
//! * `per_page: true` (default) → one document per non-empty page, `meta.page` set
//!   to the 1-based page number and id `<filename_stem>_p<page>`.
//! * `per_page: false` → a single document with the whole text, id `<filename_stem>`.
//! * `max_pages` caps the number of pages that are read (in both modes): pages past
//!   the cap are never rendered.
//!
//! Extracted text is whitespace-normalised: runs of blanks collapse into one space,
//! lines are trimmed and at most one blank line separates blocks.
//!
//! `pdf-extract` trusts its input, so it never sees the file: `load` reads it within
//! limits, and `page` gives `pdf-extract` a copy of one page at a time, once what rendering
//! it takes is counted.
//!
//! Every page whose text is extracted is reported as one `UsageUnits::pages` unit,
//! blank pages included: extracting a page is the work, whether or not it yields a
//! document.

use std::cell::RefCell;

use meili_ingest_plugin_sdk::limits::{DecodeBudget, DecodeLimits, document_size};
use meili_ingest_plugin_sdk::prelude::*;
use pdf_extract::PlainTextOutput;
use serde::Deserialize;

mod font;
#[cfg(test)]
mod hostile;
mod lex;
mod load;
mod page;

use page::{PageBuilder, Text};

/// Plugin name, as referenced by `steps[].plugin`.
pub const NAME: &str = "pdf_extractor";

/// Number of pages between two heartbeats.
const HEARTBEAT_EVERY: usize = 10;

/// The PDF extractor plugin. Stateless; construct with [`PdfExtractorPlugin::new`].
#[derive(Debug, Clone, Default)]
pub struct PdfExtractorPlugin {
    limits: DecodeLimits,
}

impl PdfExtractorPlugin {
    /// Create the plugin.
    pub fn new() -> Self {
        Self::default()
    }

    /// Create the plugin with the worker's [`DecodeLimits`].
    pub fn with_limits(limits: DecodeLimits) -> Self {
        Self { limits }
    }
}

/// Step configuration for [`PdfExtractorPlugin`].
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Config {
    /// Emit one document per page (default) instead of one for the whole file.
    per_page: bool,
    /// Stop after this many pages.
    max_pages: Option<u32>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            per_page: true,
            max_pages: None,
        }
    }
}

/// The text of the document, one string per page when `per_page`, else a single one, with
/// the number of pages read.
///
/// Pages past `max_pages` are never rendered. Text the pages of a whole document share is
/// written by one output, like `pdf_extract::extract_text_from_mem` does; with a page cap
/// they are rendered apart and joined.
fn extract_text(
    ctx: &ActivityContext,
    data: Vec<u8>,
    cfg: &Config,
    limits: DecodeLimits,
    budget: DecodeBudget,
) -> Result<(Vec<String>, u64, DecodeBudget), PluginError> {
    let memory = ctx.memory().clone();
    let (document, budget) = load::load(data, limits, budget, &memory)?;
    let budget = RefCell::new(budget);
    let apart = cfg.per_page || cfg.max_pages.is_some();
    let ids = document
        .page_iter()
        .filter(|id| document.get_dictionary(*id).is_ok())
        .take(cfg.max_pages.map_or(usize::MAX, |max| max as usize));

    let mut texts = Vec::new();
    let mut pages_read = 0u64;
    let mut whole = Text::new(&budget);
    let mut failed = None;
    {
        let mut whole_output = PlainTextOutput::new(&mut whole as &mut dyn std::io::Write);
        for (index, id) in ids.enumerate() {
            ctx.check_cancelled()?;
            let number = index + 1;
            if number.is_multiple_of(HEARTBEAT_EVERY) {
                ctx.heartbeat(format!("page {number}"));
            }
            budget.borrow_mut().add_rows(1)?;
            let builder = PageBuilder::new(&document, &budget, limits, &memory);
            if apart {
                let mut text = Text::new(&budget);
                let rendered = {
                    let mut output = PlainTextOutput::new(&mut text as &mut dyn std::io::Write);
                    page::render(builder, id, number, &mut output)
                };
                // The limit it passed says more than the write that failed.
                texts.push(text.finish()?);
                rendered?;
            } else if let Err(e) = page::render(builder, id, number, &mut whole_output) {
                failed = Some(e);
                break;
            }
            pages_read += 1;
        }
    }
    if !apart {
        // As above, a limit passed comes first.
        texts.push(whole.finish()?);
    }
    if let Some(e) = failed {
        return Err(e);
    }
    Ok((texts, pages_read, budget.into_inner()))
}

/// Whole synchronous extraction. Runs inside [`run_blocking`]: `pdf-extract` is CPU-bound,
/// and the budget may wait for the worker's memory.
fn extract(
    ctx: &ActivityContext,
    blob: Blob,
    cfg: &Config,
    limits: DecodeLimits,
) -> Result<Vec<Document>, PluginError> {
    let base = base_id(&blob);
    let meta = base_meta(&blob);
    let budget = DecodeBudget::new(limits, NAME).with_memory(ctx.memory().clone());
    let (texts, pages_read, mut budget) = extract_text(ctx, blob.data, cfg, limits, budget)?;
    // Blank pages included: rendering a page is the billable work, whether or not it
    // yields a document.
    ctx.record_usage(UsageUnits::pages(pages_read));

    let mut docs = Vec::new();
    if cfg.per_page {
        for (page, text) in (1u32..).zip(texts) {
            let text = normalize_whitespace(&text);
            if text.is_empty() {
                continue;
            }
            let mut doc = Document::with_id(format!("{base}_p{page}"), text);
            doc.meta = meta.clone();
            doc.meta.page = Some(page);
            // Its row was counted with the page.
            budget.add_bytes(document_size(&doc))?;
            docs.push(doc);
        }
        return Ok(docs);
    }
    let text = texts
        .iter()
        .map(|text| normalize_whitespace(text))
        .filter(|text| !text.is_empty())
        .collect::<Vec<_>>()
        .join("\n\n");
    if !text.is_empty() {
        let mut doc = Document::with_id(base, text);
        doc.meta = meta;
        budget.add_bytes(document_size(&doc))?;
        docs.push(doc);
    }
    Ok(docs)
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

/// Provenance metadata shared by every document produced from `blob`.
fn base_meta(blob: &Blob) -> DocumentMeta {
    DocumentMeta {
        source: blob.filename.clone(),
        filename: blob.filename.clone(),
        mime: Some(blob.mime.clone()),
        ..DocumentMeta::default()
    }
}

/// Collapse runs of blanks, trim every line and squeeze blank lines down to one.
fn normalize_whitespace(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut pending_blank = false;
    for raw_line in text.split(['\n', '\x0c']) {
        let line = raw_line.split_whitespace().collect::<Vec<_>>().join(" ");
        if line.is_empty() {
            pending_blank = !out.is_empty();
            continue;
        }
        if pending_blank {
            out.push_str("\n\n");
            pending_blank = false;
        } else if !out.is_empty() {
            out.push('\n');
        }
        out.push_str(&line);
    }
    out
}

#[async_trait]
impl Plugin for PdfExtractorPlugin {
    fn manifest(&self) -> PluginManifest {
        PluginManifest::new(NAME, env!("CARGO_PKG_VERSION"))
            .description(
                "Extracts text from PDF files, one document per page by default, \
                 with the page number in `_meta.page`.",
            )
            .accepts([InputKind::Bytes])
            .produces(OutputKind::Documents)
            .content_types(["application/pdf"])
            .config_schema(serde_json::json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "per_page": {
                        "type": "boolean",
                        "default": true,
                        "description": "Emit one document per page instead of one per file."
                    },
                    "max_pages": {
                        "type": ["integer", "null"],
                        "minimum": 1,
                        "default": null,
                        "description": "Stop reading after this many pages."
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
        let ctx = ctx.clone();
        let limits = self.limits;
        let docs = run_blocking(move || extract(&ctx, blob, &cfg, limits)).await??;
        tracing::debug!(plugin = NAME, documents = docs.len(), "extracted pdf");
        Ok(PluginOutput::Documents(docs))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lopdf::content::{Content, Operation};
    use lopdf::{Document as PdfDocument, Object, Stream, dictionary};

    /// Build a small valid PDF with one page per entry of `pages`, each containing the text.
    fn make_pdf(pages: &[&str]) -> Vec<u8> {
        make_pdf_with(pages, usize::MAX)
    }

    /// [`make_pdf`], except that page `broken` (0-based) has no `MediaBox`, which makes
    /// `pdf-extract` panic when it renders that page.
    fn make_pdf_with(pages: &[&str], broken: usize) -> Vec<u8> {
        let mut doc = PdfDocument::with_version("1.5");
        let pages_id = doc.new_object_id();
        let font_id = doc.add_object(dictionary! {
            "Type" => "Font",
            "Subtype" => "Type1",
            "BaseFont" => "Helvetica",
        });
        let resources_id = doc.add_object(dictionary! {
            "Font" => dictionary! { "F1" => font_id },
        });
        let mut kids = Vec::new();
        for (index, text) in pages.iter().enumerate() {
            let content = Content {
                operations: vec![
                    Operation::new("BT", vec![]),
                    Operation::new("Tf", vec!["F1".into(), 24.into()]),
                    Operation::new("Td", vec![72.into(), 700.into()]),
                    Operation::new("Tj", vec![Object::string_literal(*text)]),
                    Operation::new("ET", vec![]),
                ],
            };
            let content_id = doc.add_object(Stream::new(dictionary! {}, content.encode().unwrap()));
            let mut page = dictionary! {
                "Type" => "Page",
                "Parent" => pages_id,
                "Contents" => content_id,
                "Resources" => resources_id,
            };
            if index != broken {
                page.set("MediaBox", vec![0.into(), 0.into(), 595.into(), 842.into()]);
            }
            let page_id = doc.add_object(page);
            kids.push(page_id.into());
        }
        let count = kids.len() as i64;
        doc.objects.insert(
            pages_id,
            Object::Dictionary(dictionary! {
                "Type" => "Pages",
                "Kids" => kids,
                "Count" => count,
            }),
        );
        let catalog_id = doc.add_object(dictionary! {
            "Type" => "Catalog",
            "Pages" => pages_id,
        });
        doc.trailer.set("Root", catalog_id);
        let mut out = Vec::new();
        doc.save_to(&mut out).unwrap();
        out
    }

    fn input(bytes: Vec<u8>) -> PluginInput {
        PluginInput::Bytes(Blob::new(
            bytes,
            "application/pdf",
            Some("Annual Report.pdf".into()),
        ))
    }

    #[test]
    fn manifest_is_well_formed() {
        let m = PdfExtractorPlugin::new().manifest();
        assert_eq!(m.name, NAME);
        assert!(m.accepts_kind(InputKind::Bytes));
        assert_eq!(m.produces, OutputKind::Documents);
        assert_eq!(m.content_types, vec!["application/pdf"]);
        assert!(m.config_schema["properties"]["per_page"].is_object());
        assert!(m.config_schema["properties"]["max_pages"].is_object());
    }

    #[tokio::test]
    async fn extracts_one_document_per_page_by_default() {
        let pdf = make_pdf(&["Hello first page", "Second page here"]);
        let out = PdfExtractorPlugin::new()
            .execute(&ActivityContext::noop(), input(pdf), serde_json::json!({}))
            .await
            .unwrap();
        let docs = out.into_documents().unwrap();
        assert_eq!(docs.len(), 2);
        assert_eq!(docs[0].id, "Annual_Report_p1");
        assert_eq!(docs[0].meta.page, Some(1));
        assert_eq!(docs[0].meta.filename.as_deref(), Some("Annual Report.pdf"));
        assert_eq!(docs[0].meta.mime.as_deref(), Some("application/pdf"));
        assert!(
            docs[0].content.contains("Hello"),
            "content was {:?}",
            docs[0].content
        );
        assert!(
            docs[0].content.contains("first"),
            "content was {:?}",
            docs[0].content
        );
        assert_eq!(docs[1].id, "Annual_Report_p2");
        assert_eq!(docs[1].meta.page, Some(2));
        assert!(
            docs[1].content.contains("Second"),
            "content was {:?}",
            docs[1].content
        );
    }

    #[tokio::test]
    async fn whole_document_mode_and_max_pages() {
        let pdf = make_pdf(&["Alpha page", "Beta page", "Gamma page"]);
        let plugin = PdfExtractorPlugin::new();
        let ctx = ActivityContext::noop();

        let out = plugin
            .execute(
                &ctx,
                input(pdf.clone()),
                serde_json::json!({"per_page": false}),
            )
            .await
            .unwrap();
        let docs = out.into_documents().unwrap();
        assert_eq!(docs.len(), 1);
        assert_eq!(docs[0].id, "Annual_Report");
        assert_eq!(docs[0].meta.page, None);
        assert!(docs[0].content.contains("Alpha") && docs[0].content.contains("Gamma"));

        let out = plugin
            .execute(
                &ctx,
                input(pdf.clone()),
                serde_json::json!({"max_pages": 2}),
            )
            .await
            .unwrap();
        assert_eq!(out.document_count(), 2);

        let out = plugin
            .execute(
                &ctx,
                input(pdf),
                serde_json::json!({"per_page": false, "max_pages": 1}),
            )
            .await
            .unwrap();
        let docs = out.into_documents().unwrap();
        assert_eq!(docs.len(), 1);
        assert!(docs[0].content.contains("Alpha"));
        assert!(!docs[0].content.contains("Beta"));
    }

    /// `max_pages` bounds the work, not just the output: pages past the cap are never
    /// rendered, so a page that would make `pdf-extract` fail is not reached.
    #[tokio::test]
    async fn pages_past_max_pages_are_not_read() {
        let pdf = make_pdf_with(&["Alpha page", "Beta page", "Gamma page"], 2);
        let plugin = PdfExtractorPlugin::new();

        let ctx = ActivityContext::noop();
        let out = plugin
            .execute(
                &ctx,
                input(pdf.clone()),
                serde_json::json!({"max_pages": 2}),
            )
            .await
            .unwrap();
        assert_eq!(out.document_count(), 2);
        assert_eq!(ctx.usage().pages, 2);

        let out = plugin
            .execute(
                &ActivityContext::noop(),
                input(pdf),
                serde_json::json!({"per_page": false, "max_pages": 2}),
            )
            .await
            .unwrap();
        let docs = out.into_documents().unwrap();
        assert!(docs[0].content.contains("Beta"), "{:?}", docs[0].content);
    }

    #[tokio::test]
    async fn records_one_page_unit_per_extracted_page() {
        let pdf = make_pdf(&["Alpha page", "Beta page", "Gamma page"]);
        let plugin = PdfExtractorPlugin::new();

        // Per page (the default): one unit per page of the real document.
        let ctx = ActivityContext::noop();
        let out = plugin
            .execute(&ctx, input(pdf.clone()), serde_json::json!({}))
            .await
            .unwrap();
        assert_eq!(out.document_count(), 3);
        assert_eq!(ctx.usage().pages, 3);
        assert_eq!(ctx.usage().llm_requests, 0);

        // Capped: only the pages actually read are billed.
        let ctx = ActivityContext::noop();
        plugin
            .execute(
                &ctx,
                input(pdf.clone()),
                serde_json::json!({"max_pages": 2}),
            )
            .await
            .unwrap();
        assert_eq!(ctx.usage().pages, 2);

        // Whole-document mode still knows how many pages it consumed.
        let ctx = ActivityContext::noop();
        plugin
            .execute(
                &ctx,
                input(pdf.clone()),
                serde_json::json!({"per_page": false}),
            )
            .await
            .unwrap();
        assert_eq!(ctx.usage().pages, 3);

        let ctx = ActivityContext::noop();
        plugin
            .execute(
                &ctx,
                input(pdf),
                serde_json::json!({"per_page": false, "max_pages": 1}),
            )
            .await
            .unwrap();
        assert_eq!(ctx.usage().pages, 1);
    }

    #[tokio::test]
    async fn a_failed_extraction_records_no_pages() {
        let ctx = ActivityContext::noop();
        PdfExtractorPlugin::new()
            .execute(
                &ctx,
                input(b"%PDF-1.4 this is not really a pdf".to_vec()),
                serde_json::json!({}),
            )
            .await
            .unwrap_err();
        assert!(ctx.usage().is_empty());
    }

    #[tokio::test]
    async fn invalid_config_is_rejected() {
        let pdf = make_pdf(&["x"]);
        let err = PdfExtractorPlugin::new()
            .execute(
                &ActivityContext::noop(),
                input(pdf.clone()),
                serde_json::json!({"per_page": "yes"}),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::InvalidConfig(_)), "got {err:?}");
        let err = PdfExtractorPlugin::new()
            .execute(
                &ActivityContext::noop(),
                input(pdf),
                serde_json::json!({"unknown_key": 1}),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::InvalidConfig(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn wrong_input_kind_is_invalid_input() {
        let err = PdfExtractorPlugin::new()
            .execute(
                &ActivityContext::noop(),
                PluginInput::Documents(vec![]),
                serde_json::json!({}),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::InvalidInput(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn corrupt_pdf_is_non_retryable() {
        let err = PdfExtractorPlugin::new()
            .execute(
                &ActivityContext::noop(),
                input(b"%PDF-1.4 this is not really a pdf".to_vec()),
                serde_json::json!({}),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, PluginError::NonRetryable(_)), "got {err:?}");
    }

    fn whole_text(pdf: &[u8]) -> Result<(String, u64), PluginError> {
        let cfg = Config {
            per_page: false,
            max_pages: None,
        };
        let limits = DecodeLimits::default();
        let budget = DecodeBudget::new(limits, NAME);
        let (mut texts, pages, _) =
            extract_text(&ActivityContext::noop(), pdf.to_vec(), &cfg, limits, budget)?;
        Ok((texts.remove(0), pages))
    }

    #[test]
    fn whole_text_matches_pdf_extract() {
        let pdf = make_pdf(&["First page", "Second page", "Third page"]);
        let (text, pages) = whole_text(&pdf).unwrap();
        assert_eq!(text, pdf_extract::extract_text_from_mem(&pdf).unwrap());
        assert_eq!(pages, 3);
        assert!(whole_text(b"%PDF-1.4 not a pdf").is_err());
    }

    #[test]
    fn whitespace_normalisation() {
        assert_eq!(
            normalize_whitespace("  a   b \n\n\n\n c\t d  \n"),
            "a b\n\nc d"
        );
        assert_eq!(normalize_whitespace("\n\n  \n"), "");
        assert_eq!(normalize_whitespace("x\x0cy"), "x\ny");
    }
}
