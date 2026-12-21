//! Read the main part of a `.docx` package, refusing what `docx-rs` cannot take safely.
//!
//! Uploads arrive from untrusted tenants, and `docx-rs` protects itself against nothing:
//! it inflates every part whole, recurses on nested tables, content controls and text
//! boxes until the stack overflows (which kills the worker process, not just the step),
//! and loops forever on an element that is never closed. So this module opens the
//! package itself, and hands the parser only the bytes it has checked. There is no
//! second reader whose idea of the archive could differ: a package this module cannot
//! read is refused.

use std::io::{Cursor, Read, Seek};

use docx_rs::{EventReader, FromXML, Rels, XmlEvent};
use meili_ingest_plugin_sdk::PluginError;
use meili_ingest_plugin_sdk::limits::DecodeBudget;
use zip::ZipArchive;

use crate::NAME;

/// Largest inflated size accepted for one XML part.
///
/// Deflate reaches ratios of ~1000:1, so a small `.docx` can expand to gigabytes ("zip
/// bomb"). Real `word/document.xml` parts are a few megabytes; 64 MiB is far past any
/// legitimate document.
pub(crate) const MAX_PART_BYTES: u64 = 64 * 1024 * 1024;

/// How deep tables, content controls, text boxes and tracked changes may nest in each
/// other.
///
/// `docx-rs` recurses through every one of them. Writers that lay pages out with tables
/// reach 5 or 6 levels. An optimised build parses the deepest accepted document in about
/// 512 KiB, a quarter of the stack of the blocking thread it runs on: see
/// `the_deepest_accepted_nesting_fits_the_stack`.
const MAX_NESTING: usize = 32;

/// How deep any elements may nest, whatever they are. [`MAX_NESTING`] tables take 100
/// levels; equations and grouped drawings, the other deep structures in real files, a few
/// dozen.
const MAX_ELEMENT_DEPTH: usize = 160;

/// Relationship type of the main document part.
const DOCUMENT_TYPE: &str =
    "http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument";

/// The main part's XML, checked and ready for `docx_rs::Document::from_xml`. `budget` is
/// charged for the inflated parts and for the tree `docx-rs` builds from them.
pub(crate) fn document_xml(data: &[u8], budget: &mut DecodeBudget) -> Result<Vec<u8>, PluginError> {
    let mut archive = ZipArchive::new(Cursor::new(data)).map_err(|e| {
        PluginError::NonRetryable(format!("not a readable .docx (OOXML zip) file: {e}"))
    })?;
    let rels = read_part(&mut archive, "_rels/.rels", budget)?;
    check_xml(&rels, "_rels/.rels", budget)?;
    let rels = Rels::from_xml(&rels[..])
        .map_err(|e| PluginError::NonRetryable(format!("failed to parse DOCX: {e}")))?;
    let part = rels
        .find_target(DOCUMENT_TYPE)
        .map_or("word/document.xml", |(_, _, target)| target.as_str())
        .replace('\\', "/");
    let part = part.trim_start_matches('/');
    let xml = read_part(&mut archive, part, budget)?;
    check_xml(&xml, part, budget)?;
    Ok(xml)
}

/// Inflate one part, bounded by [`MAX_PART_BYTES`] and `budget`.
fn read_part<R: Read + Seek>(
    archive: &mut ZipArchive<R>,
    name: &str,
    budget: &mut DecodeBudget,
) -> Result<Vec<u8>, PluginError> {
    let unreadable =
        |e: String| PluginError::NonRetryable(format!("cannot read `{name}` from the docx: {e}"));
    let entry = archive
        .by_name(name)
        .map_err(|e| unreadable(e.to_string()))?;
    let declared = entry.size();
    if declared > MAX_PART_BYTES {
        return Err(PluginError::NonRetryable(format!(
            "docx part `{name}` declares {declared} bytes, above the {MAX_PART_BYTES} byte limit; \
             refusing to decompress (possible zip bomb)"
        )));
    }
    budget.add_bytes(declared)?;
    let mut data = Vec::new();
    // One byte past the declared size tells a header that understates it from an exact fit.
    entry
        .take(declared.saturating_add(1))
        .read_to_end(&mut data)
        .map_err(|e| unreadable(e.to_string()))?;
    if data.len() as u64 > declared {
        return Err(PluginError::NonRetryable(format!(
            "docx part `{name}` inflates past its declared {declared} bytes; refusing to \
             continue (possible zip bomb)"
        )));
    }
    if data.starts_with(b"\xef\xbb\xbf") {
        data.drain(..3);
    }
    Ok(data)
}

/// Walk `xml` with the parser `docx-rs` uses, but without recursion: refuse nesting past
/// the caps and XML that is malformed or cut short, and charge `budget` for the tree.
fn check_xml(xml: &[u8], part: &str, budget: &mut DecodeBudget) -> Result<(), PluginError> {
    let malformed = |e: String| {
        PluginError::NonRetryable(format!("malformed XML in `{part}` of the docx: {e}"))
    };
    let too_deep = |what: &str, max: usize| {
        PluginError::InvalidInput(format!(
            "{NAME}: `{part}` nests {what} more than {max} levels deep, the most this extractor \
             reads; nothing was indexed. Flatten the document and send it again"
        ))
    };
    let mut reader = EventReader::new(xml);
    let mut depth = 0usize;
    let mut nesting = 0usize;
    loop {
        match reader.next_event().map_err(|e| malformed(e.to_string()))? {
            XmlEvent::StartElement { name, .. } => {
                depth += 1;
                if is_container(&name.local_name) {
                    nesting += 1;
                }
                if nesting > MAX_NESTING {
                    return Err(too_deep(
                        "tables, content controls, text boxes or tracked changes",
                        MAX_NESTING,
                    ));
                }
                if depth > MAX_ELEMENT_DEPTH {
                    return Err(too_deep("elements", MAX_ELEMENT_DEPTH));
                }
                budget.add_bytes(element_cost(&name.local_name))?;
            }
            // The parser checks that end tags match, so neither count can underflow.
            XmlEvent::EndElement { name } => {
                depth = depth.saturating_sub(1);
                if is_container(&name.local_name) {
                    nesting = nesting.saturating_sub(1);
                }
            }
            XmlEvent::EndDocument if depth > 0 => {
                return Err(malformed("an element is never closed".into()));
            }
            XmlEvent::EndDocument => return Ok(()),
            _ => {}
        }
    }
}

/// Whether this element is on a cycle of `docx-rs`' readers: every way they recurse goes
/// through one of these.
fn is_container(local_name: &str) -> bool {
    matches!(
        local_name,
        "tbl" | "sdt" | "txbxContent" | "ins" | "del" | "pPrChange"
    )
}

/// Estimated memory of what `docx-rs` builds for one element: the node, its child slot in
/// a `Vec` that may be half empty, and a few small strings.
fn element_cost(local_name: &str) -> u64 {
    const SMALL: usize = 128;
    let node = match local_name {
        "p" => size_of::<docx_rs::Paragraph>(),
        "r" => size_of::<docx_rs::Run>(),
        "tbl" => size_of::<docx_rs::Table>(),
        "tr" => size_of::<docx_rs::TableRow>(),
        "tc" => size_of::<docx_rs::TableCell>(),
        "sdt" => size_of::<docx_rs::StructuredDataTag>(),
        _ => 0,
    };
    (node + SMALL) as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use meili_ingest_plugin_sdk::limits::DecodeLimits;
    use std::io::Write;
    use zip::write::SimpleFileOptions;

    const RELS: &str =
        r#"<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"/>"#;

    fn package(document: &str) -> Vec<u8> {
        let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
        for (name, xml) in [("_rels/.rels", RELS), ("word/document.xml", document)] {
            writer
                .start_file(name, SimpleFileOptions::default())
                .unwrap();
            writer.write_all(xml.as_bytes()).unwrap();
        }
        writer.finish().unwrap().into_inner()
    }

    fn read(data: &[u8], limits: DecodeLimits) -> Result<Vec<u8>, PluginError> {
        document_xml(data, &mut DecodeBudget::new(limits, NAME))
    }

    fn message(result: Result<Vec<u8>, PluginError>) -> String {
        match result {
            Err(PluginError::NonRetryable(m) | PluginError::InvalidInput(m)) => m,
            other => panic!("expected a permanent error, got {other:?}"),
        }
    }

    /// `open` and `close` around `depth` copies of themselves and one paragraph.
    fn nested(open: &str, close: &str, depth: usize) -> String {
        format!(
            "<w:document><w:body>{}<w:p><w:r><w:t>deep</w:t></w:r></w:p>{}</w:body></w:document>",
            open.repeat(depth),
            close.repeat(depth)
        )
    }

    /// Every way `docx-rs` recurses: (opening tags, closing tags, containers and elements
    /// per level).
    const RECURSIONS: [(&str, &str, usize, usize); 5] = [
        ("<w:tbl><w:tr><w:tc>", "</w:tc></w:tr></w:tbl>", 1, 3),
        (
            "<w:tbl><w:tr><w:tc><w:sdt><w:sdtContent>",
            "</w:sdtContent></w:sdt></w:tc></w:tr></w:tbl>",
            2,
            5,
        ),
        (
            "<w:p><w:r><w:drawing><wp:anchor><a:graphic><a:graphicData><wps:wsp><wps:txbx><w:txbxContent>",
            "</w:txbxContent></wps:txbx></wps:wsp></a:graphicData></a:graphic></wp:anchor></w:drawing></w:r></w:p>",
            1,
            9,
        ),
        (
            "<w:p><w:r><w:rPr><w:ins>",
            "</w:ins></w:rPr></w:r></w:p>",
            1,
            4,
        ),
        (
            "<w:p><w:pPr><w:pPrChange>",
            "</w:pPrChange></w:pPr></w:p>",
            1,
            3,
        ),
    ];

    /// How many times a recursion fits under both caps. `w:document`, `w:body` and the
    /// innermost paragraph take 5 elements.
    fn deepest(containers: usize, elements: usize) -> usize {
        (MAX_NESTING / containers).min((MAX_ELEMENT_DEPTH - 5) / elements)
    }

    #[test]
    fn the_deepest_accepted_nesting_fits_the_stack() {
        // Unoptimised frames are several times larger, so a debug build gets more. The
        // release figure is half of what a blocking thread has.
        let stack = if cfg!(debug_assertions) { 8 } else { 1 } * 1024 * 1024;
        for (open, close, containers, elements) in RECURSIONS {
            let xml = nested(open, close, deepest(containers, elements));
            let xml = read(&package(&xml), DecodeLimits::default()).unwrap();
            std::thread::Builder::new()
                .stack_size(stack)
                .spawn(move || {
                    crate::collect_blocks(&docx_rs::Document::from_xml(&xml[..]).unwrap()).len()
                })
                .unwrap()
                .join()
                .unwrap();
        }
    }

    #[test]
    fn nesting_past_the_caps_is_refused() {
        for (open, close, containers, elements) in RECURSIONS {
            for depth in [deepest(containers, elements) + 1, 5000] {
                let message = message(read(
                    &package(&nested(open, close, depth)),
                    DecodeLimits::default(),
                ));
                assert!(message.contains("levels deep"), "{open}: {message}");
            }
        }
    }

    /// zip 8, which `docx-rs` uses, opens an archive whose end record miscounts its
    /// entries; the zip crate of this module does not. The part must not get through.
    #[test]
    fn an_archive_only_another_reader_opens_is_refused() {
        let mut data = package(&nested("", "", 0));
        assert!(read(&data, DecodeLimits::default()).is_ok());
        let end = data
            .windows(4)
            .rposition(|w| w == b"PK\x05\x06")
            .expect("end of central directory");
        data[end + 10] += 1;
        let message = message(read(&data, DecodeLimits::default()));
        assert!(message.contains("not a readable .docx"), "{message}");
    }

    #[test]
    fn a_part_that_cannot_be_read_is_refused() {
        let good = package(&nested("", "", 0));
        // The CRC of the document part, in its central directory header.
        let header = good
            .windows(4)
            .rposition(|w| w == b"PK\x01\x02")
            .expect("central directory");
        let mut data = good;
        data[header + 16] ^= 0xff;
        let message = message(read(&data, DecodeLimits::default()));
        assert!(
            message.contains("cannot read `word/document.xml`"),
            "{message}"
        );
    }

    /// `docx-rs` never returns from an element that is not closed.
    #[test]
    fn truncated_xml_is_refused() {
        for xml in [
            "<w:document><w:body><w:tbl><w:tblPr><w:tblPrChange>",
            "<w:document><w:body><w:p><w:moveFrom>",
            "<w:document><w:body><w:p></w:tbl></w:body></w:document>",
        ] {
            let message = message(read(&package(xml), DecodeLimits::default()));
            assert!(message.contains("malformed XML"), "{xml}: {message}");
        }
    }

    #[test]
    fn the_tree_is_charged_before_it_is_built() {
        let xml = nested("", "", 0).replace("<w:p>", &format!("{}<w:p>", "<w:p/>".repeat(1000)));
        let limits = DecodeLimits {
            max_decoded_bytes: 1024 * 1024,
            ..DecodeLimits::default()
        };
        assert!(xml.len() < 16 * 1024);
        let message = message(read(&package(&xml), limits));
        assert!(message.contains("PARSER_MAX_DECODED_MB"), "{message}");
    }

    #[test]
    fn an_understated_or_oversized_part_is_refused() {
        let xml = nested("", "", 0);
        let mut data = package(&xml);
        let header = data
            .windows(4)
            .rposition(|w| w == b"PK\x01\x02")
            .expect("central directory");
        data[header + 24..header + 28].copy_from_slice(&10u32.to_le_bytes());
        let understated = message(read(&data, DecodeLimits::default()));
        assert!(understated.contains("docx"), "{understated}");
        data[header + 24..header + 28].copy_from_slice(&(MAX_PART_BYTES as u32 + 1).to_le_bytes());
        let oversized = message(read(&data, DecodeLimits::default()));
        assert!(oversized.contains("possible zip bomb"), "{oversized}");
    }
}
