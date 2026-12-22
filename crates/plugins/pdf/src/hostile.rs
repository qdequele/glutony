//! Files made to exhaust the memory or the stack of a worker. Every test runs with limits
//! small enough that a regression fails instead of taking the machine down.

use lopdf::dictionary;
use lopdf::{
    Document as PdfDocument, EncryptionState, EncryptionVersion, Object, Permissions, Stream,
};

use super::*;

const MIB: u64 = 1024 * 1024;

/// A PDF of these objects, with a plain cross-reference table. Object 1 is the catalog.
fn file(objects: &[(u32, Vec<u8>)]) -> Vec<u8> {
    let mut out = b"%PDF-1.7\n".to_vec();
    let mut offsets = Vec::new();
    for (id, body) in objects {
        offsets.push((*id, out.len()));
        out.extend_from_slice(format!("{id} 0 obj\n").as_bytes());
        out.extend_from_slice(body);
        out.extend_from_slice(b"\nendobj\n");
    }
    let start = out.len();
    out.extend_from_slice(b"xref\n0 1\n0000000000 65535 f \n");
    for (id, offset) in offsets {
        out.extend_from_slice(format!("{id} 1\n{offset:010} 00000 n \n").as_bytes());
    }
    let size = objects.iter().map(|(id, _)| id + 1).max().unwrap();
    out.extend_from_slice(
        format!("trailer\n<</Size {size}/Root 1 0 R>>\nstartxref\n{start}\n%%EOF\n").as_bytes(),
    );
    out
}

fn stream(entries: &str, content: &[u8]) -> Vec<u8> {
    let mut out = format!("<<{entries}/Length {}>>stream\n", content.len()).into_bytes();
    out.extend_from_slice(content);
    out.extend_from_slice(b"\nendstream");
    out
}

/// The content, deflated up to `layers` times, as long as it gets smaller.
fn deflated(entries: &str, content: &[u8], layers: usize) -> Vec<u8> {
    let mut content = content.to_vec();
    let mut filters = String::new();
    for _ in 0..layers {
        let mut layer = Stream::new(lopdf::Dictionary::new(), content);
        layer.compress().unwrap();
        content = layer.content;
        if layer.dict.has(b"Filter") {
            filters.push_str("/FlateDecode ");
        }
    }
    stream(&format!("{entries}/Filter[{filters}]"), &content)
}

/// The page of [`page`], in a file whose tables are cross-reference streams: one of
/// `entries` entries, then `saves` of one, each followed by the next.
fn saved(entries: usize, saves: usize) -> Vec<u8> {
    let mut out = page(FONT, stream("", TEXT), &[]);
    let offset = |line: String| {
        let line = format!("\n{line}");
        1 + out
            .windows(line.len())
            .position(|w| w == line.as_bytes())
            .unwrap()
    };
    let table = offset("xref\n".into());
    let offsets: Vec<usize> = (1..6).map(|id| offset(format!("{id} 0 obj"))).collect();
    out.truncate(table);
    let entry = |at: usize| [&[1][..], &(at as u32).to_be_bytes(), &[0, 0]].concat();
    let mut previous = String::new();
    for save in 0..=saves {
        let at = out.len();
        let (index, rows) = if save == 0 {
            let mut rows = [0; 7].to_vec();
            rows.extend(offsets.iter().flat_map(|at| entry(*at)));
            rows.resize(entries * 7, 0);
            (format!("0 {entries}"), rows)
        } else {
            // Another copy of the page.
            ("3 1".to_string(), entry(offsets[2]))
        };
        let dict = format!(
            "/Type/XRef/Size {}/Root 1 0 R/W[1 4 2]/Index[{index}]{previous}",
            entries + saves + 1
        );
        out.extend(format!("{} 0 obj\n", entries + save).as_bytes());
        let table = match save {
            0 => deflated(&dict, &rows, 1),
            _ => stream(&dict, &rows),
        };
        out.extend(table);
        out.extend(b"\nendobj\n");
        previous = format!("/Prev {at}");
        out.extend(format!("startxref\n{at}\n%%EOF\n").as_bytes());
    }
    out
}

#[test]
fn a_large_table_saved_many_times_is_read() {
    // 700 KB of table, then tables of 7 bytes that are not even compressed.
    let mut pdf = saved(100_000, 60);
    assert_eq!(text(&pdf, limits(64)).unwrap(), "Hello");
    // The loader can find plain objects without the table, but not compressed ones.
    assert!(load::prepare(&mut pdf).unwrap() >= 700_000);
}

#[test]
fn tables_past_the_limits_are_refused_by_name() {
    let message = refused(&saved(1_300_000, 0), limits(64));
    assert!(message.contains("cross-reference tables"), "{message}");
}

#[test]
fn tables_that_cannot_be_measured_share_the_limit() {
    let table = |dict: &str| {
        let mut out = b"%PDF-1.7\n".to_vec();
        for id in 0..64 {
            let deflate = dict.contains("DEFLATED");
            let dict = dict.replace("DEFLATED", "/Filter/FlateDecode");
            let mut content = Stream::new(lopdf::Dictionary::new(), vec![0; 7000]);
            if deflate {
                content.compress().unwrap();
            }
            out.extend(format!("{id} 0 obj\n").as_bytes());
            out.extend(stream(&dict, &content.content));
            out.extend(b"\nendobj\n");
        }
        load::prepare(&mut out).unwrap()
    };
    let whole = 8 * MIB as usize;
    let share = 32 * MIB as usize / 64;
    assert_eq!(table("/W[1 4 2]DEFLATED"), whole);
    assert_eq!(table("/W[1 4 2]"), whole);
    // What the loader reads could differ from what was measured.
    for dict in [
        "/W[1 4 2]/Filter[/FlateDecode/FlateDecode]",
        "/Filter[/FlateDecode/FlateDecode]/X(\n1 0 obj<<)/W[1 4 2]DEFLATED",
        "/Filter[/FlateDecode/FlateDecode]%1 0 obj<<\n/W[1 4 2]DEFLATED",
        "/W[1 4 2]/X(>>stream\n)DEFLATED",
        "/W[1 4 2]/#46ilter/FlateDecode",
    ] {
        assert_eq!(table(dict), share, "{dict}");
    }
}

/// One page (object 3) with the resources and content stream given, a Helvetica font as
/// object 5, and more objects.
fn page(resources: &str, content: Vec<u8>, more: &[(u32, Vec<u8>)]) -> Vec<u8> {
    let page = format!(
        "<</Type/Page/Parent 2 0 R/MediaBox[0 0 595 842]/Contents 4 0 R/Resources<<{resources}>>>>"
    );
    let mut objects = vec![
        (1, b"<</Type/Catalog/Pages 2 0 R>>".to_vec()),
        (2, b"<</Type/Pages/Kids[3 0 R]/Count 1>>".to_vec()),
        (3, page.into_bytes()),
        (4, content),
        (
            5,
            b"<</Type/Font/Subtype/Type1/BaseFont/Helvetica>>".to_vec(),
        ),
    ];
    objects.extend_from_slice(more);
    file(&objects)
}

const FONT: &str = "/Font<</F1 5 0 R>>";
const TEXT: &[u8] = b"BT /F1 12 Tf 72 700 Td (Hello) Tj ET";

fn limits(mib: u64) -> DecodeLimits {
    DecodeLimits {
        max_decoded_bytes: mib * MIB,
        ..DecodeLimits::default()
    }
}

fn text(pdf: &[u8], limits: DecodeLimits) -> Result<String, PluginError> {
    let cfg = Config {
        per_page: false,
        max_pages: None,
    };
    let budget = DecodeBudget::new(limits, NAME);
    extract_text(&ActivityContext::noop(), pdf.to_vec(), &cfg, limits, budget)
        .map(|(texts, ..)| texts.concat().trim().to_owned())
}

/// The message of the refusal.
fn refused(pdf: &[u8], limits: DecodeLimits) -> String {
    match text(pdf, limits) {
        Err(PluginError::InvalidInput(message)) => message,
        other => panic!("expected InvalidInput, got {other:?}"),
    }
}

fn form(resources: &str, content: &[u8]) -> Vec<u8> {
    stream(
        &format!("/Type/XObject/Subtype/Form/BBox[0 0 9 9]{resources}"),
        content,
    )
}

#[test]
fn text_of_the_page_and_of_its_forms_is_read() {
    let resources = format!("{FONT}/XObject<</X 6 0 R/I 7 0 R>>");
    let content = [TEXT, b" /I Do /X Do /X Do"].concat();
    let pdf = page(
        &resources,
        stream("", &content),
        &[
            // Without resources of its own, a form uses those of the page.
            (6, form("", b"BT /F1 12 Tf 72 650 Td (form) Tj ET")),
            (7, stream("/Subtype/Image/Width 1/Height 1", b"q q q (")),
        ],
    );
    assert_eq!(
        text(&pdf, limits(8))
            .unwrap()
            .split_whitespace()
            .collect::<Vec<_>>(),
        ["Hello", "formform"]
    );
}

#[test]
fn a_form_that_draws_itself_is_refused() {
    let itself = page(
        "/XObject<</X 6 0 R>>",
        stream("", b"/X Do"),
        &[(6, form("/Resources<</XObject<</X 6 0 R>>>>", b"/X Do"))],
    );
    assert!(refused(&itself, limits(8)).contains("draws itself"));

    // The second form only finds the first through the resources it inherits.
    let inherited = page(
        "/XObject<</A 6 0 R/B 7 0 R>>",
        stream("", b"/A Do"),
        &[(6, form("", b"/B Do")), (7, form("", b"/A Do"))],
    );
    assert!(refused(&inherited, limits(8)).contains("draws itself"));
}

/// Forms that each draw the next one `times` times.
fn chain(length: u32, times: usize) -> Vec<u8> {
    let forms: Vec<_> = (0..length)
        .map(|i| {
            let next = 7 + i;
            if i + 1 == length {
                (6 + i, form("", TEXT))
            } else {
                let resources = format!("/Resources<</XObject<</X {next} 0 R>>{FONT}>>");
                (6 + i, form(&resources, "/X Do ".repeat(times).as_bytes()))
            }
        })
        .collect();
    page("/XObject<</X 6 0 R>>", stream("", b"/X Do"), &forms)
}

#[test]
fn forms_nest_to_the_cap_within_the_stack_and_no_deeper() {
    // An optimised build gets half of what a blocking thread has.
    let stack = if cfg!(debug_assertions) { 2 * MIB } else { MIB };
    let cap = 24;
    std::thread::Builder::new()
        .stack_size(stack as usize)
        .spawn(move || {
            assert_eq!(text(&chain(cap, 1), limits(8)).unwrap(), "Hello");
            assert!(refused(&chain(cap + 1, 1), limits(8)).contains("levels deep"));
            assert!(refused(&chain(20_000, 1), limits(64)).contains("levels deep"));
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn forms_that_multiply_are_refused() {
    // 2^20 copies of the text.
    let message = refused(&chain(21, 2), limits(64));
    assert!(message.contains("PARSER_MAX_DECODED_MB"), "{message}");
}

/// The memory of a page is compared with what a step may hold, 2.5 times the decoded size.
#[test]
fn a_dense_page_may_take_the_memory_of_a_step() {
    let mut symbols = TEXT.to_vec();
    for i in 0..15_000 {
        symbols.extend(format!("q 1 0 0 1 {i} 7 cm 0 0 m 3 3 l S Q\n").bytes());
    }
    let mut labels = b"BT /F1 8 Tf (Hello) Tj ET\n".to_vec();
    for i in 0..8_000 {
        labels.extend(format!("BT /F1 8 Tf {i} 7 Td (L{i}) Tj ET\n").bytes());
    }
    for content in [symbols, labels] {
        let pdf = page(FONT, deflated("", &content, 1), &[]);
        assert!(text(&pdf, limits(32)).unwrap().contains("Hello"));
        // Refused only where that memory is not there.
        refused(&pdf, limits(8));
    }
    // So is the memory of one large object.
    let array = [b"[", &b"1 ".repeat(400_000)[..], b"]"].concat();
    let pdf = page(FONT, stream("", TEXT), &[(6, array)]);
    assert_eq!(text(&pdf, limits(32)).unwrap(), "Hello");
    refused(&pdf, limits(8));
}

#[test]
fn an_operator_bomb_is_refused_before_it_is_decoded() {
    let bomb = b"q\n".repeat(100_000);
    for layers in [1, 2] {
        let pdf = page(FONT, deflated("", &bomb, layers), &[]);
        assert!(pdf.len() < 4096, "{} bytes", pdf.len());
        let message = refused(&pdf, limits(16));
        assert!(message.contains("PARSER_MAX_DECODED_MB"), "{message}");
    }
    // In a form, and in the array of one operator.
    let pdf = page(
        "/XObject<</X 6 0 R>>",
        stream("", b"/X Do"),
        &[(6, deflated("", &bomb, 1))],
    );
    refused(&pdf, limits(16));
    let array = [b"BT /F1 12 Tf [", &b"1 ".repeat(200_000)[..], b"] TJ ET"].concat();
    refused(&page(FONT, deflated("", &array, 1), &[]), limits(8));
    // Each small array has room for four items, even an empty one.
    for array in [&b"[()] TJ "[..], b"[] TJ "] {
        let arrays = [b"BT /F1 12 Tf ", &array.repeat(20_000)[..], b"ET"].concat();
        refused(&page(FONT, deflated("", &arrays, 1), &[]), limits(8));
    }
    // Balanced and painted content costs little.
    let ordinary = [
        &b"q 1 0 0 1 0 0 cm 0 0 m 9 9 l S Q\n".repeat(10_000)[..],
        TEXT,
    ]
    .concat();
    let pdf = page(FONT, deflated("", &ordinary, 1), &[]);
    assert_eq!(text(&pdf, limits(64)).unwrap(), "Hello");
}

#[test]
fn a_stream_that_inflates_past_the_limit_is_refused() {
    let blank = vec![b' '; 9 * MIB as usize];
    for layers in [1, 2] {
        let pdf = page(FONT, deflated("", &blank, layers), &[]);
        let message = refused(&pdf, limits(4));
        assert!(message.contains("inflates past"), "{message}");
    }
}

/// `document` with its objects in object streams, and its cross-references in a stream.
fn modern(document: &mut PdfDocument) -> Vec<u8> {
    let mut out = Vec::new();
    document.save_modern(&mut out).unwrap();
    out
}

fn ordinary() -> PdfDocument {
    PdfDocument::load_mem(&page(FONT, stream("", TEXT), &[])).unwrap()
}

#[test]
fn object_streams_and_encryption_are_read() {
    let mut document = ordinary();
    let pdf = modern(&mut document);
    assert!(pdf.windows(6).any(|w| w == b"ObjStm"));
    assert_eq!(text(&pdf, limits(8)).unwrap(), "Hello");

    let id = Object::string_literal("0123456789abcdef");
    for modern_file in [false, true] {
        for user_password in ["", "secret"] {
            let mut document = ordinary();
            document.trailer.set("ID", vec![id.clone(), id.clone()]);
            let state = EncryptionState::try_from(EncryptionVersion::V2 {
                document: &document,
                owner_password: "owner",
                user_password,
                key_length: 128,
                permissions: Permissions::all(),
            })
            .unwrap();
            document.encrypt(&state).unwrap();
            let pdf = if modern_file {
                modern(&mut document)
            } else {
                let mut out = Vec::new();
                document.save_to(&mut out).unwrap();
                out
            };
            let read = text(&pdf, limits(8));
            if user_password.is_empty() {
                assert_eq!(read.unwrap(), "Hello");
            } else {
                assert!(
                    matches!(read, Err(PluginError::NonRetryable(_))),
                    "{read:?}"
                );
            }
        }
    }
}

#[test]
fn an_object_stream_bomb_is_refused() {
    let mut document = ordinary();
    // 200 bytes of object stream per 100 000 integers, 10 MiB once parsed.
    document.add_object(vec![Object::Integer(1); 200_000]);
    let pdf = modern(&mut document);
    assert!(pdf.len() < 16 * 1024, "{} bytes", pdf.len());
    let message = refused(&pdf, limits(8));
    assert!(message.contains("PARSER_MAX_DECODED_MB"), "{message}");
}

#[test]
fn a_plain_object_bomb_is_refused_before_it_is_parsed() {
    let array = [b"[", &b"1 ".repeat(200_000)[..], b"]"].concat();
    // Alone, and with a string that looks like the end of an object.
    for body in [
        array.clone(),
        [b"[(\nendobj\n8 0 obj)", &array[..], b"]"].concat(),
    ] {
        let pdf = page(FONT, stream("", TEXT), &[(6, body)]);
        let message = refused(&pdf, limits(8));
        assert!(message.contains("PARSER_MAX_DECODED_MB"), "{message}");
    }
    // As much in many objects is fine: the ones without text are let go.
    let annotations: Vec<_> = (6..2006)
        .map(|id| {
            let body = [b"<</Type/Annot/A[", &b"1 ".repeat(100)[..], b"]>>"].concat();
            (id, body)
        })
        .collect();
    let pdf = page(FONT, stream("", TEXT), &annotations);
    assert_eq!(text(&pdf, limits(8)).unwrap(), "Hello");
}

#[test]
fn many_references_to_one_object_are_counted() {
    let mut pdf = page(FONT, stream("", TEXT), &[(6, b"[".to_vec())]);
    let at = pdf.len();
    pdf.extend_from_slice(&[b"7 0 obj\n[", &b"1 ".repeat(1000)[..], b"]\nendobj\n"].concat());
    let start = pdf.len();
    pdf.extend_from_slice(b"xref\n10 2000\n");
    for _ in 0..2000 {
        pdf.extend_from_slice(format!("{at:010} 00000 n \n").as_bytes());
    }
    let first = pdf.windows(5).position(|w| w == b"\nxref").unwrap() + 1;
    pdf.extend_from_slice(
        format!("trailer\n<</Size 2010/Root 1 0 R/Prev {first}>>\nstartxref\n{start}\n%%EOF\n")
            .as_bytes(),
    );
    let message = refused(&pdf, limits(8));
    assert!(message.contains("PARSER_MAX_DECODED_MB"), "{message}");
}

#[test]
fn the_cross_reference_table_is_counted() {
    let mut pdf = page(FONT, stream("", TEXT), &[]);
    let first = pdf.windows(5).position(|w| w == b"\nxref").unwrap() + 1;
    let start = pdf.len();
    pdf.extend_from_slice(b"xref\n10 200000\n");
    pdf.extend_from_slice(&b"0000000009 00000 f \n".repeat(200_000));
    pdf.extend_from_slice(
        format!("trailer\n<</Size 200010/Root 1 0 R/Prev {first}>>\nstartxref\n{start}\n%%EOF\n")
            .as_bytes(),
    );
    let message = refused(&pdf, limits(8));
    assert!(message.contains("PARSER_MAX_DECODED_MB"), "{message}");
    assert_eq!(text(&pdf, limits(16)).unwrap(), "Hello");
}

/// A length kept in an object stream makes the loader expand that stream by itself.
#[test]
fn an_indirect_length_does_not_expand_object_streams_unbounded() {
    let mut document = ordinary();
    let length = document.add_object(Object::Integer(TEXT.len() as i64));
    let Some(Object::Stream(content)) = document.objects.get_mut(&(4, 0)) else {
        panic!("content stream");
    };
    content.dict.set("Length", length);
    let small = modern(&mut document);
    assert_eq!(text(&small, limits(8)).unwrap(), "Hello");
    document.add_object(vec![Object::Integer(1); 200_000]);
    refused(&modern(&mut document), limits(8));
}

#[test]
fn escaped_structural_names_are_refused() {
    let pdf = page(FONT, stream("/F#69rst 1", TEXT), &[]);
    let read = text(&pdf, limits(8));
    assert!(
        matches!(read, Err(PluginError::NonRetryable(_))),
        "{read:?}"
    );
    // The names are only disguised for the loader.
    let content = b"BT /F1 12 Tf 72 700 Td (Last/First /Encrypt) Tj ET";
    let pdf = page(FONT, stream("", content), &[]);
    assert_eq!(text(&pdf, limits(8)).unwrap(), "Last/First /Encrypt");
}

#[test]
fn a_page_tree_that_loops_ends() {
    let pdf = file(&[
        (1, b"<</Type/Catalog/Pages 2 0 R>>".to_vec()),
        (
            2,
            b"<</Type/Pages/Kids[3 0 R]/Count 1/Parent 2 0 R>>".to_vec(),
        ),
        (3, b"<</Type/Page/Parent 2 0 R/Contents 4 0 R>>".to_vec()),
        (4, stream("", TEXT)),
    ]);
    let read = text(&pdf, limits(8));
    assert!(
        matches!(&read, Err(PluginError::NonRetryable(m)) if m.contains("MediaBox")),
        "{read:?}"
    );
}

/// A page showing code 1 in a composite font with this `ToUnicode`.
fn mapped(cmap: &[u8]) -> Vec<u8> {
    let font = "<</Type/Font/Subtype/Type0/BaseFont/A/Encoding/Identity-H/ToUnicode 7 0 R\
                /DescendantFonts[<</Subtype/CIDFontType2/BaseFont/A/FontDescriptor<<>>/W[1[500]]>>]>>";
    page(
        "/Font<</F1 6 0 R>>",
        stream("", b"BT /F1 12 Tf 72 700 Td <0001> Tj ET"),
        &[(6, font.into()), (7, deflated("", cmap, 1))],
    )
}

#[test]
fn character_maps_are_bounded() {
    let ordinary = b"/CIDInit /ProcSet findresource begin 12 dict begin begincmap % x\n\
        1 begincodespacerange <0000> <ffff> endcodespacerange\n\
        1 beginbfrange <0001> <0003> <0041> endbfrange endcmap";
    let pdf = mapped(ordinary);
    assert_eq!(text(&pdf, limits(8)).unwrap(), "A");
    assert_eq!(
        text(&pdf, limits(8)).unwrap(),
        pdf_extract::extract_text_from_mem(&pdf).unwrap().trim()
    );
    let array = b"1 beginbfrange <0001> <0002> [<00660069> <0042>] endbfrange";
    assert_eq!(text(&mapped(array), limits(8)).unwrap(), "fi");

    let huge = b"1 beginbfrange <0000> <ffffffff> <0000> endbfrange";
    assert!(refused(&mapped(huge), limits(8)).contains("range of 4294967296"));
    let large = b"1 beginbfrange <0000> <ffff> <0000> endbfrange";
    refused(&mapped(large), limits(8));

    // The parser of `pdf-extract` recurses here.
    let deep = [&b"[".repeat(500_000)[..], b" ", ordinary].concat();
    assert_eq!(text(&mapped(&deep), limits(8)).unwrap(), "A");
}

#[test]
fn text_repeated_past_the_limit_is_refused() {
    let long = "0041".repeat(20_000);
    let cmap = format!("1 beginbfchar <0001> <{long}> endbfchar");
    let mut pdf = mapped(cmap.as_bytes());
    assert_eq!(text(&pdf, limits(8)).unwrap().len(), 20_000);
    pdf = PdfDocument::load_mem(&pdf)
        .map(|mut document| {
            let shown = [
                b"BT /F1 12 Tf 72 700 Td <",
                &b"0001".repeat(1000)[..],
                b"> Tj ET",
            ]
            .concat();
            document
                .objects
                .insert((4, 0), Object::Stream(Stream::new(dictionary! {}, shown)));
            modern(&mut document)
        })
        .unwrap();
    let message = refused(&pdf, limits(8));
    assert!(message.contains("PARSER_MAX_DECODED_MB"), "{message}");
}

#[test]
fn pages_count_as_rows() {
    let kids = "3 0 R ".repeat(20);
    let pdf = file(&[
        (1, b"<</Type/Catalog/Pages 2 0 R>>".to_vec()),
        (
            2,
            format!("<</Type/Pages/MediaBox[0 0 9 9]/Kids[{kids}]/Count 20>>").into_bytes(),
        ),
        (3, b"<</Type/Page/Parent 2 0 R>>".to_vec()),
        (4, b"[1 2 3]".to_vec()),
    ]);
    // The iterator visits at most one page per object.
    assert_eq!(text(&pdf, limits(8)).unwrap(), "");
    let few = DecodeLimits {
        max_rows: 2,
        ..limits(8)
    };
    assert!(refused(&pdf, few).contains("PARSER_MAX_ROWS"));
}

#[test]
fn type1_encodings_are_read_from_the_font_program() {
    let program =
        b"%!PS-AdobeFont-1.0: A\n/Encoding 256 array\n0 1 255 {1 index exch /.notdef put} for\n\
        dup 1 /H put\ndup 2 /i put\nreadonly def\ncurrentfile eexec \xff\xfe((((";
    let font = "<</Type/Font/Subtype/Type1/BaseFont/A/FirstChar 1/LastChar 2/Widths[500 500]\
                /FontDescriptor<</FontFile 7 0 R>>>>";
    let pdf = page(
        "/Font<</F1 6 0 R>>",
        stream("", b"BT /F1 12 Tf 72 700 Td (\\001\\002) Tj ET"),
        &[(6, font.into()), (7, stream("", program))],
    );
    assert_eq!(text(&pdf, limits(8)).unwrap(), "Hi");
}

/// The decryption writes the length of what it decrypts, zero for a stream not read yet.
#[test]
fn an_indirect_length_in_an_object_stream_survives_decryption() {
    use lopdf::encryption::crypt_filters::{Aes128CryptFilter, CryptFilter};
    let id = Object::string_literal("0123456789abcdef");
    let aes: std::sync::Arc<dyn CryptFilter> = std::sync::Arc::new(Aes128CryptFilter);
    let permissions = Permissions::all();
    let (owner_password, user_password) = ("owner", "");
    for cipher in ["RC4 40", "RC4 128", "AES 128"] {
        // AES adds an initialisation vector and pads.
        let length = match cipher {
            "AES 128" => 16 + (TEXT.len() / 16 + 1) * 16,
            _ => TEXT.len(),
        };
        let mut document = ordinary();
        // Not named an object stream yet: the writer would leave it out.
        let entries = dictionary! { "Type" => "ObjLater", "N" => 1, "First" => 4 };
        let members = format!("6 0 {length}").into_bytes();
        document
            .objects
            .insert((7, 0), Object::Stream(Stream::new(entries, members)));
        document.max_id = 7;
        document.trailer.set("ID", vec![id.clone(), id.clone()]);
        let version = match cipher {
            "RC4 40" => EncryptionVersion::V1 {
                document: &document,
                owner_password,
                user_password,
                permissions,
            },
            "RC4 128" => EncryptionVersion::V2 {
                document: &document,
                owner_password,
                user_password,
                key_length: 128,
                permissions,
            },
            _ => EncryptionVersion::V4 {
                document: &document,
                encrypt_metadata: true,
                crypt_filters: [(b"StdCF".to_vec(), aes.clone())].into(),
                stream_filter: b"StdCF".to_vec(),
                string_filter: b"StdCF".to_vec(),
                owner_password,
                user_password,
                permissions,
            },
        };
        let state = EncryptionState::try_from(version).unwrap();
        document.encrypt(&state).unwrap();
        let Some(Object::Stream(content)) = document.objects.get_mut(&(4, 0)) else {
            panic!("content stream");
        };
        assert_eq!(content.content.len(), length);
        content.dict.set("Length", Object::Reference((6, 0)));
        let mut pdf = Vec::new();
        document.save_to(&mut pdf).unwrap();
        let at = pdf.windows(8).position(|w| w == b"ObjLater").unwrap();
        pdf[at..at + 8].copy_from_slice(b"ObjStm  ");
        assert_eq!(text(&pdf, limits(8)).unwrap(), "Hello", "{cipher}");
    }
}

/// Generators write one width per glyph past the 256 codes a simple font has.
#[test]
fn widths_past_the_codes_of_a_simple_font_are_not_counted() {
    let font = |first: i32, count: i32| {
        format!(
            "<</Type/Font/Subtype/TrueType/BaseFont/A/FirstChar {first}/LastChar {}/Widths[{}]>>",
            first + count - 1,
            "500 ".repeat(count as usize)
        )
    };
    let read = |font: String| {
        let content = stream("", b"BT /F1 12 Tf 72 700 Td (A B) Tj ET");
        let pdf = page("/Font<</F1 6 0 R>>", content, &[(6, font.into_bytes())]);
        assert_eq!(
            text(&pdf, limits(8)).unwrap(),
            pdf_extract::extract_text_from_mem(&pdf).unwrap().trim()
        );
    };
    for (first, count) in [(0, 20_000), (32, 95), (-3, 300), (300, 5), (0, 256)] {
        read(font(first, count));
    }
}

/// Maps draw one symbol thousands of times. Each drawing is freed before the next.
#[test]
fn a_form_drawn_many_times_is_read() {
    let symbol = b"q 1 0 0 1 2 3 cm Q\n".repeat(100);
    let content = [&b"/X Do ".repeat(1000)[..], TEXT].concat();
    let pdf = page(
        &format!("{FONT}/XObject<</X 6 0 R>>"),
        stream("", &content),
        &[(6, form("", &symbol))],
    );
    assert_eq!(text(&pdf, limits(32)).unwrap(), "Hello");
}

#[test]
fn many_fonts_with_whole_character_maps_are_read() {
    let mut fonts = String::new();
    let mut shown = String::from("BT 72 700 Td ");
    let map = b"1 beginbfrange <0000> <0fff> <0000> endbfrange";
    let mut objects = vec![(6, stream("", map))];
    for i in 0..20 {
        fonts.push_str(&format!("/T{i} {} 0 R", 7 + i));
        shown.push_str(&format!("/T{i} 12 Tf <0041> Tj "));
        let font = "<</Type/Font/Subtype/Type0/BaseFont/A/Encoding/Identity-H/ToUnicode 6 0 R\
                    /DescendantFonts[<</Subtype/CIDFontType2/BaseFont/A/FontDescriptor<<>>>>]>>";
        objects.push((7 + i, font.into()));
    }
    shown.push_str("ET");
    let pdf = page(
        &format!("/Font<<{fonts}>>"),
        stream("", shown.as_bytes()),
        &objects,
    );
    // 80,000 mappings.
    assert_eq!(text(&pdf, limits(20)).unwrap(), "A".repeat(20));
}

/// An attached PDF that is not compressed holds object headers.
#[test]
fn an_attached_pdf_does_not_make_the_rest_of_the_file_one_object() {
    let attached = page(FONT, stream("", TEXT), &[]);
    // Reads as 200,000 objects.
    let picture = b"1 ".repeat(200_000);
    let pdf = page(
        FONT,
        stream("", TEXT),
        &[
            (6, stream("/Type/EmbeddedFile", &attached)),
            (7, stream("/Subtype/Image/Width 1/Height 1", &picture)),
            (8, b"(As in 5 0 obj)".to_vec()),
        ],
    );
    assert_eq!(text(&pdf, limits(8)).unwrap(), "Hello");
}

#[test]
fn objects_hidden_in_streams_strings_and_comments_are_measured() {
    let array = [b"8 0 obj[", &b"1 ".repeat(200_000)[..], b"]"].concat();
    let split = [b"8 0%\nobj[", &b"1 ".repeat(200_000)[..], b"]"].concat();
    let trailer = [b"xref\n0 0\ntrailer<</A", &array[7..], b">>"].concat();
    for hidden in [&array, &split, &trailer] {
        for body in [
            stream("/Type/EmbeddedFile", hidden),
            [b"(", &hidden[..], b")"].concat(),
            [b"%", &hidden[..], b"\n1"].concat(),
            // Closed far into the objects that follow.
            [b"((", &hidden[..], b")"].concat(),
        ] {
            let pdf = page(FONT, stream("", TEXT), &[(6, body)]);
            let message = refused(&pdf, limits(8));
            assert!(message.contains("PARSER_MAX_DECODED_MB"), "{message}");
        }
    }
}

/// Each of these once read the rest of the file again.
#[test]
fn malformed_structure_is_measured_in_linear_time() {
    let started = std::time::Instant::now();
    let endless = page(
        FONT,
        stream("", TEXT),
        &[(6, b"<<>>stream ".repeat(100_000))],
    );
    let _ = text(&endless, limits(64));
    let strings = page(FONT, stream("", TEXT), &[(6, b"1 0 obj((".repeat(200_000))]);
    let read = text(&strings, limits(64));
    assert!(
        matches!(read, Err(PluginError::NonRetryable(_))),
        "{read:?}"
    );
    // 100,000 objects that all are the last one of their stream.
    let header: String = (0..100_000).map(|i| format!("{} 0 ", 1000 + i)).collect();
    let entries = format!("/Type/ObjStm/N 100000/First {}", header.len());
    let same = page(
        FONT,
        stream("", TEXT),
        &[(6, stream(&entries, format!("{header}0 ").as_bytes()))],
    );
    assert_eq!(text(&same, limits(64)).unwrap(), "Hello");
    assert!(started.elapsed().as_secs() < 20, "{:?}", started.elapsed());
}

/// `/First` and `/Encrypt` are disguised for the loader, but may name anything.
#[test]
fn resources_may_have_the_names_of_structural_keys() {
    for name in ["First", "Encrypt"] {
        let content = format!("BT /{name} 12 Tf 72 700 Td (Hello) Tj ET /{name} Do");
        let pdf = page(
            &format!("/Font<</{name} 5 0 R>>/XObject<</{name} 6 0 R>>"),
            stream("", content.as_bytes()),
            &[(
                6,
                form("", format!("BT /{name} 9 Tf (form) Tj ET").as_bytes()),
            )],
        );
        let read = text(&pdf, limits(8)).unwrap();
        assert!(read.contains("Hello") && read.contains("form"), "{read}");
    }
}

/// Takes characters, and cancels the step at the first one.
struct Cancelling {
    cancelled: std::sync::Arc<std::sync::atomic::AtomicBool>,
    characters: usize,
}

impl pdf_extract::OutputDev for Cancelling {
    fn begin_page(
        &mut self,
        _: u32,
        _: &pdf_extract::MediaBox,
        _: Option<(f64, f64, f64, f64)>,
    ) -> Result<(), pdf_extract::OutputError> {
        Ok(())
    }
    fn end_page(&mut self) -> Result<(), pdf_extract::OutputError> {
        Ok(())
    }
    fn output_character(
        &mut self,
        _: &pdf_extract::Transform,
        _: f64,
        _: f64,
        _: f64,
        _: &str,
    ) -> Result<(), pdf_extract::OutputError> {
        self.characters += 1;
        self.cancelled
            .store(true, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }
    fn begin_word(&mut self) -> Result<(), pdf_extract::OutputError> {
        Ok(())
    }
    fn end_word(&mut self) -> Result<(), pdf_extract::OutputError> {
        Ok(())
    }
    fn end_line(&mut self) -> Result<(), pdf_extract::OutputError> {
        Ok(())
    }
}

#[test]
fn a_cancelled_step_stops_inside_a_page() {
    let mut output = Cancelling {
        cancelled: std::sync::Arc::default(),
        characters: 0,
    };
    let (heartbeats, _receiver) = tokio::sync::mpsc::unbounded_channel();
    let ctx = ActivityContext::new(
        ActivityContext::noop().job_id(),
        "test",
        1,
        heartbeats,
        output.cancelled.clone(),
    );
    let document = ordinary();
    let budget = RefCell::new(DecodeBudget::new(limits(8), NAME));
    // While it is rendered, then while it is copied.
    for characters in [1, 1] {
        let builder = PageBuilder::new(&document, &budget, limits(8), &ctx);
        let rendered = page::render(builder, (3, 0), 1, &mut output);
        assert!(
            matches!(rendered, Err(PluginError::Cancelled)),
            "{rendered:?}"
        );
        assert_eq!(output.characters, characters);
    }
}
