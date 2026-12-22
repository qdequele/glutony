//! Rebuild the fonts of a page with only what `pdf-extract` reads of them, bounded.
//!
//! Its parsers for CMaps and Type 1 programs recurse on nested brackets, and one CMap
//! range (`<0000> <ffffffff> <0000>`) makes four billion entries. The mappings are read
//! here instead and written back in a plain form, once they are counted.

use lopdf::{Dictionary, Object};
use meili_ingest_plugin_sdk::PluginError;
use pdf_extract as out;

use crate::lex::{Lexer, Token, unescape_name, unhex};
use crate::page::PageBuilder;

/// Memory one mapped character takes until the page is rendered: its line in the copy, and
/// an entry with its own text in a hash map that doubles as it grows.
const MAPPING_BYTES: u64 = 192;

/// Memory one mapped character takes while its font is parsed: the tokens it is parsed
/// into, and an entry in a second hash map.
const MAPPING_PARSING_BYTES: u64 = 320;

/// Memory one character width takes: an array item, then an entry of a hash map.
const WIDTH_BYTES: u64 = 2 * size_of::<out::Object>() as u64 + 64;

/// Highest character code a range may reach past its start. Codes have 1 or 2 bytes in
/// nearly every font, and Unicode ends at 0x10ffff.
const MAX_RANGE: u32 = 0x11_0000;

/// The entries of `font` that decide which text its characters stand for.
pub(crate) fn rebuild(
    page: &mut PageBuilder<'_>,
    font: &Dictionary,
) -> Result<out::Dictionary, PluginError> {
    let mut rebuilt = out::Dictionary::new();
    for key in ["Subtype", "BaseFont"] {
        copy_name(page, font, key, &mut rebuilt)?;
    }
    copy_number(page, font, "MissingWidth", &mut rebuilt);
    simple_widths(page, font, &mut rebuilt)?;
    let subtype = page.name(font, "Subtype").unwrap_or_default();
    if let Some(Object::Stream(stream)) = page.get(font, "ToUnicode") {
        let (cmap, _held) = page.inflate(stream)?;
        let cmap = unicode_map(page, &cmap)?;
        rebuilt.set("ToUnicode", plain_stream(cmap));
    }
    match page.get(font, "Encoding") {
        Some(Object::Name(name)) => {
            page.charge(name.len() as u64)?;
            rebuilt.set("Encoding", out::Object::Name(name.clone()));
        }
        Some(Object::Dictionary(encoding)) => {
            let encoding = simple_encoding(page, encoding)?;
            rebuilt.set("Encoding", encoding);
        }
        Some(Object::Stream(stream)) => {
            let (cmap, _held) = page.inflate(stream)?;
            let cmap = byte_mapping(page, &cmap)?;
            rebuilt.set("Encoding", plain_stream(cmap));
        }
        _ => {}
    }
    if let Some(Object::Dictionary(descriptor)) = page.get(font, "FontDescriptor") {
        let mut kept = out::Dictionary::new();
        if subtype == b"Type1"
            && let Some(Object::Stream(program)) = page.get(descriptor, "FontFile")
        {
            let (program, _held) = page.inflate(program)?;
            let encoding = type1_encoding(page, &program)?;
            kept.set("FontFile", plain_stream(encoding));
        }
        if let Some(Object::Stream(program)) = page.get(descriptor, "FontFile3")
            && page.name(&program.dict, "Subtype").as_deref() == Some(b"Type1C")
        {
            let (program, _held) = page.inflate(program)?;
            page.charge(2 * program.len() as u64)?;
            let mut program = out::Stream::new(out::Dictionary::new(), program);
            program
                .dict
                .set("Subtype", out::Object::Name(b"Type1C".to_vec()));
            kept.set("FontFile3", out::Object::Stream(program));
        }
        rebuilt.set("FontDescriptor", kept);
    }
    if let Some(Object::Array(descendants)) = page.get(font, "DescendantFonts")
        && let Some(Object::Dictionary(descendant)) =
            descendants.first().and_then(|first| page.resolve(first))
    {
        let mut kept = out::Dictionary::new();
        copy_number(page, descendant, "DW", &mut kept);
        if page.get(descendant, "FontDescriptor").is_some() {
            kept.set("FontDescriptor", out::Dictionary::new());
        }
        if let Some(Object::Array(widths)) = page.get(descendant, "W") {
            let mut runs = Vec::new();
            for item in widths {
                page.charge(WIDTH_BYTES)?;
                match page.resolve(item) {
                    Some(Object::Array(run)) => runs.push(numbers(page, run)?),
                    Some(item) => runs.extend(number(item)),
                    None => {}
                }
            }
            kept.set("W", runs);
        }
        rebuilt.set("DescendantFonts", vec![out::Object::Dictionary(kept)]);
    }
    Ok(rebuilt)
}

fn plain_stream(content: Vec<u8>) -> out::Object {
    out::Object::Stream(out::Stream::new(out::Dictionary::new(), content))
}

fn number(object: &Object) -> Option<out::Object> {
    match object {
        Object::Integer(value) => Some(out::Object::Integer(*value)),
        Object::Real(value) => Some(out::Object::Real(*value)),
        _ => None,
    }
}

fn numbers(page: &mut PageBuilder<'_>, items: &[Object]) -> Result<out::Object, PluginError> {
    page.charge(items.len() as u64 * WIDTH_BYTES)?;
    let numbers = items
        .iter()
        // A width that is not a number keeps its place: the ones after it count from it.
        .map(|item| {
            page.resolve(item)
                .and_then(number)
                .unwrap_or(out::Object::Integer(0))
        })
        .collect();
    Ok(out::Object::Array(numbers))
}

/// Copy the widths of the codes a simple font has, 0 to 255. Generators may write one for
/// every glyph of the font.
fn simple_widths(
    page: &mut PageBuilder<'_>,
    font: &Dictionary,
    to: &mut out::Dictionary,
) -> Result<(), PluginError> {
    copy_number(page, font, "FirstChar", to);
    copy_number(page, font, "LastChar", to);
    let Some(Object::Array(widths)) = page.get(font, "Widths") else {
        return Ok(());
    };
    let mut kept = &widths[..];
    if let (Ok(out::Object::Integer(first)), Ok(out::Object::Integer(last))) =
        (to.get(b"FirstChar"), to.get(b"LastChar"))
    {
        let len = widths.len() as i64;
        let start = first.saturating_neg().clamp(0, len);
        let end = 256i64.saturating_sub(*first).clamp(start, len);
        kept = &widths[start as usize..end as usize];
        // The renderer checks that the bounds fit the number of widths: they still do, or
        // still do not.
        let (first, last) = (first.saturating_add(start), last.saturating_sub(len - end));
        to.set("FirstChar", out::Object::Integer(first));
        to.set("LastChar", out::Object::Integer(last));
    }
    to.set("Widths", numbers(page, kept)?);
    Ok(())
}

/// Count characters mapped to `text` bytes each.
fn charge_mappings(page: &mut PageBuilder<'_>, count: u64, text: usize) -> Result<(), PluginError> {
    page.charge_parsing(count * MAPPING_PARSING_BYTES)?;
    page.charge(count * (MAPPING_BYTES + 8 * text as u64))
}

fn copy_name(
    page: &mut PageBuilder<'_>,
    from: &Dictionary,
    key: &str,
    to: &mut out::Dictionary,
) -> Result<(), PluginError> {
    if let Some(name) = page.name(from, key) {
        page.charge(name.len() as u64)?;
        to.set(key, out::Object::Name(name));
    }
    Ok(())
}

fn copy_number(page: &PageBuilder<'_>, from: &Dictionary, key: &str, to: &mut out::Dictionary) {
    if let Some(value) = page.get(from, key).and_then(number) {
        to.set(key, value);
    }
}

fn simple_encoding(
    page: &mut PageBuilder<'_>,
    encoding: &Dictionary,
) -> Result<out::Dictionary, PluginError> {
    let mut rebuilt = out::Dictionary::new();
    copy_name(page, encoding, "BaseEncoding", &mut rebuilt)?;
    if let Some(Object::Array(differences)) = page.get(encoding, "Differences") {
        let mut kept = Vec::new();
        for item in differences {
            page.charge(2 * size_of::<out::Object>() as u64)?;
            match page.resolve(item) {
                Some(Object::Name(name)) => {
                    page.charge(name.len() as u64)?;
                    kept.push(out::Object::Name(name.clone()));
                }
                Some(item) => kept.extend(number(item)),
                None => {}
            }
        }
        rebuilt.set("Differences", kept);
    }
    Ok(rebuilt)
}

/// The bytes of a string token, which CMaps write in either form.
fn string(token: Option<Token<'_>>) -> Option<Vec<u8>> {
    match token? {
        Token::Hex(raw) => Some(unhex(raw)),
        // Only codes are written this way, without escapes worth reading.
        Token::Literal(raw) => Some(raw[1..raw.len() - 1].to_vec()),
        _ => None,
    }
}

/// A character code. The parser reads them into 32 bits.
fn code(bytes: &[u8]) -> Option<u32> {
    (1..=4).contains(&bytes.len()).then(|| {
        bytes
            .iter()
            .fold(0, |code, byte| (code << 8) | u32::from(*byte))
    })
}

fn push_hex(out: &mut Vec<u8>, bytes: &[u8]) {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    out.push(b'<');
    for byte in bytes {
        out.push(DIGITS[usize::from(byte >> 4)]);
        out.push(DIGITS[usize::from(byte & 15)]);
    }
    out.push(b'>');
}

/// Text the parser accepts for one character: UTF-16 without lone surrogates (which it
/// skips when they stand alone).
fn is_utf16(text: &[u8]) -> bool {
    let units = text
        .as_chunks()
        .0
        .iter()
        .map(|unit| u16::from_be_bytes(*unit));
    text.len() == 2
        || (text.len().is_multiple_of(2) && char::decode_utf16(units).all(|c| c.is_ok()))
}

fn push_char(out: &mut Vec<u8>, code: u32, text: &[u8]) {
    out.extend_from_slice(b"1 beginbfchar ");
    push_hex(out, &code.to_be_bytes());
    push_hex(out, text);
    out.extend_from_slice(b" endbfchar\n");
}

/// Rewrite a `ToUnicode` CMap.
fn unicode_map(page: &mut PageBuilder<'_>, cmap: &[u8]) -> Result<Vec<u8>, PluginError> {
    // The parser refuses an empty CMap.
    let mut out = b"true\n".to_vec();
    let mut lexer = Lexer::new(cmap);
    while let Some(token) = lexer.next() {
        match token {
            Token::Word(b"beginbfchar") => {
                while let Some(from) = string(lexer.next()) {
                    let Some(text) = string(lexer.next()) else {
                        break;
                    };
                    let (Some(from), true) = (code(&from), is_utf16(&text)) else {
                        continue;
                    };
                    charge_mappings(page, 1, text.len())?;
                    push_char(&mut out, from, &text);
                }
            }
            Token::Word(b"beginbfrange") => {
                while let Some(low) = string(lexer.next()) {
                    let Some(high) = string(lexer.next()) else {
                        break;
                    };
                    let bounds = code(&low)
                        .zip(code(&high))
                        .filter(|(low, high)| low <= high);
                    let target = lexer.next();
                    if target == Some(Token::ArrayOpen) {
                        let mut at = bounds.map(|(low, _)| low);
                        while let Some(text) = string(lexer.next()) {
                            let Some((from, (_, high))) = at.zip(bounds) else {
                                continue;
                            };
                            at = from.checked_add(1).filter(|next| *next <= high);
                            if is_utf16(&text) {
                                charge_mappings(page, 1, text.len())?;
                                push_char(&mut out, from, &text);
                            }
                        }
                        continue;
                    }
                    let Some(text) = string(target) else {
                        break;
                    };
                    let Some((low, high)) = bounds else {
                        continue;
                    };
                    let count = u64::from(high - low) + 1;
                    if high - low > MAX_RANGE {
                        return Err(PluginError::InvalidInput(format!(
                            "{}: a font of the PDF maps a range of {count} characters, more \
                             than Unicode has; nothing was indexed. Save the PDF again with \
                             another program",
                            crate::NAME
                        )));
                    }
                    match text.len() {
                        2 | 4 => {
                            charge_mappings(page, count, 0)?;
                            out.extend_from_slice(b"1 beginbfrange ");
                            push_hex(&mut out, &low.to_be_bytes());
                            push_hex(&mut out, &high.to_be_bytes());
                            push_hex(&mut out, &text);
                            out.extend_from_slice(b" endbfrange\n");
                        }
                        // The parser only takes one or two UTF-16 units here. A range of
                        // one character with more is a ligature.
                        _ if count == 1 && is_utf16(&text) => {
                            charge_mappings(page, 1, text.len())?;
                            push_char(&mut out, low, &text);
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    Ok(out)
}

/// Rewrite the CMap that splits the strings of a composite font into character codes.
fn byte_mapping(page: &mut PageBuilder<'_>, cmap: &[u8]) -> Result<Vec<u8>, PluginError> {
    let mut out = b"true\n".to_vec();
    let mut lexer = Lexer::new(cmap);
    while let Some(token) = lexer.next() {
        let (is_cid, begin, end): (_, &[u8], &[u8]) = match token {
            Token::Word(name @ b"begincodespacerange") => (false, name, b"endcodespacerange"),
            Token::Word(name @ b"begincidrange") => (true, name, b"endcidrange"),
            _ => continue,
        };
        while let Some(low) = string(lexer.next()) {
            let Some(high) = string(lexer.next()) else {
                break;
            };
            let cid = if is_cid {
                let Some(Token::Number(cid)) = lexer.next() else {
                    break;
                };
                cid
            } else {
                b""
            };
            if low.len() != high.len() || code(&low).is_none() {
                continue;
            }
            charge_mappings(page, 1, 0)?;
            // One per block: the parser loses its place in a longer block of CID ranges.
            out.extend_from_slice(b"1 ");
            out.extend_from_slice(begin);
            out.push(b' ');
            push_hex(&mut out, &low);
            push_hex(&mut out, &high);
            out.push(b' ');
            out.extend_from_slice(cid);
            out.push(b' ');
            out.extend_from_slice(end);
            out.push(b'\n');
        }
    }
    Ok(out)
}

/// The built-in encoding of a Type 1 program, from the clear text it starts with.
fn type1_encoding(page: &mut PageBuilder<'_>, program: &[u8]) -> Result<Vec<u8>, PluginError> {
    let mut out = b"true\n".to_vec();
    let mut lexer = Lexer::new(program);
    // `/Encoding 256 array`, as opposed to `/Encoding StandardEncoding def`.
    let found = loop {
        match lexer.next() {
            None | Some(Token::Word(b"eexec")) => break false,
            Some(Token::Name(b"Encoding")) => {
                let mut ahead = lexer.clone();
                if matches!(ahead.next(), Some(Token::Number(_)))
                    && ahead.next() == Some(Token::Word(b"array"))
                {
                    lexer = ahead;
                    break true;
                }
            }
            Some(_) => {}
        }
    };
    if !found {
        return Ok(out);
    }
    out.extend_from_slice(b"/Encoding 256 array\n");
    // `dup 65 /A put`, until `def`.
    let (mut before, mut last) = (None, None);
    for token in lexer {
        match (before, last, token) {
            (_, _, Token::Word(b"def" | b"eexec")) => break,
            (Some(Token::Number(code)), Some(Token::Name(name)), Token::Word(b"put")) => {
                let code = std::str::from_utf8(code)
                    .ok()
                    .and_then(|c| c.parse::<u8>().ok());
                let name = unescape_name(name);
                if let Some(code) = code
                    && !name.is_empty()
                    && name
                        .iter()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_'))
                {
                    charge_mappings(page, 1, name.len())?;
                    out.extend_from_slice(format!("dup {code} /").as_bytes());
                    out.extend_from_slice(&name);
                    out.extend_from_slice(b" put\n");
                }
            }
            _ => {}
        }
        before = last;
        last = Some(token);
    }
    out.extend_from_slice(b"readonly def\n");
    Ok(out)
}
