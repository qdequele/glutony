//! What a zipped Excel workbook costs `calamine` before it reads a cell.
//!
//! Two parts are small in the file and unbounded once open: the style of every cell
//! format holds its own copy of the font name and the number format (`.xlsx`), and
//! defined names are written out as text, where one can repeat others at length or nest
//! until the stack overflows (`.xlsb`).

use std::io::{BufReader, Cursor, Read, Write};

use meili_ingest_plugin_sdk::{DecodeBudget, PluginError};
use quick_xml::Reader;
use quick_xml::events::Event;
use zip::ZipArchive;
use zip::write::SimpleFileOptions;

use crate::unreadable;

/// A zip entry name as calamine looks it up: any case, either separator.
fn normalized(name: &[u8]) -> String {
    String::from_utf8_lossy(name)
        .replace('\\', "/")
        .to_ascii_lowercase()
}

/// Fail if the cell formats of the workbook in `data` do not fit `budget`. Excel allows
/// 65,490 of them, with font names of 31 characters and number formats of 255: a few
/// tens of MB.
pub(crate) fn check_styles(data: &[u8], budget: &DecodeBudget) -> Result<(), PluginError> {
    let Ok(mut zip) = ZipArchive::new(Cursor::new(data)) else {
        return Ok(());
    };
    for index in 0..zip.len() {
        let Ok(entry) = zip.by_index(index) else {
            continue;
        };
        if !normalized(entry.name_raw()).ends_with("styles.xml") {
            continue;
        }
        let mut reader = Reader::from_reader(BufReader::new(entry));
        reader.config_mut().check_end_names = false;
        let (mut formats, mut font, mut number_format) = (0u64, 0u64, 0u64);
        let mut buf = Vec::new();
        // calamine stops at the same malformed event.
        while let Ok(event) = reader.read_event_into(&mut buf) {
            match event {
                Event::Start(e) | Event::Empty(e) => match e.local_name().as_ref() {
                    "xf" => formats += 1,
                    "name" => font = font.max(e.len() as u64),
                    "numFmt" => number_format = number_format.max(e.len() as u64),
                    _ => (),
                },
                Event::Eof => break,
                _ => (),
            }
            buf.clear();
        }
        let style = size_of::<calamine::Style>() as u64 + font + number_format;
        budget.check_bytes(formats.saturating_mul(style))?;
    }
    Ok(())
}

/// The part of an `.xlsb` that lists its sheets and its defined names.
const XLSB_WORKBOOK: &str = "xl/workbook.bin";
const BRT_NAME: u16 = 0x0027;
const BRT_EXTERN_SHEET: u16 = 0x016A;

/// The `.xlsb` workbook in `data` without its defined names, which only formulas use
/// (a cell holds its last computed value). `None` when there is nothing to take out.
pub(crate) fn without_names(data: &[u8]) -> Result<Option<Vec<u8>>, PluginError> {
    let Ok(mut zip) = ZipArchive::new(Cursor::new(data)) else {
        return Ok(None);
    };
    let mut changed = Vec::new();
    for index in 0..zip.len() {
        let Ok(mut entry) = zip.by_index(index) else {
            continue;
        };
        if normalized(entry.name_raw()) != XLSB_WORKBOOK {
            continue;
        }
        let name = entry.name().map_err(unreadable)?.into_owned();
        let mut part = Vec::new();
        entry.read_to_end(&mut part).map_err(unreadable)?;
        let kept = without_name_records(&part);
        if kept.len() != part.len() {
            changed.push((index, name, kept));
        }
    }
    if changed.is_empty() {
        return Ok(None);
    }
    let mut out = zip::ZipWriter::new(Cursor::new(Vec::with_capacity(data.len())));
    for index in 0..zip.len() {
        if let Some((_, name, part)) = changed.iter().find(|(i, _, _)| *i == index) {
            out.start_file(name.as_str(), SimpleFileOptions::default())
                .map_err(unreadable)?;
            out.write_all(part).map_err(unreadable)?;
        } else {
            out.raw_copy_file(zip.by_index_raw(index).map_err(unreadable)?)
                .map_err(unreadable)?;
        }
    }
    Ok(Some(out.finish().map_err(unreadable)?.into_inner()))
}

fn without_name_records(part: &[u8]) -> Vec<u8> {
    let mut kept = Vec::with_capacity(part.len());
    let mut rest = part;
    while let Some((typ, len)) = record(rest) {
        let (head, tail) = rest.split_at(len);
        if typ != BRT_NAME && typ != BRT_EXTERN_SHEET {
            kept.extend_from_slice(head);
        }
        rest = tail;
    }
    // A truncated last record is left for calamine to report.
    kept.extend_from_slice(rest);
    kept
}

/// Type and whole length of the record at the start of `data`: a type of one or two
/// bytes, a length of one to four, then the body.
fn record(data: &[u8]) -> Option<(u16, usize)> {
    let mut at = 0;
    let mut byte = || {
        let b = data.get(at).copied();
        at += 1;
        b
    };
    let b = byte()?;
    let mut typ = u16::from(b & 0x7F);
    if b & 0x80 != 0 {
        typ += u16::from(byte()? & 0x7F) << 7;
    }
    let mut len = 0;
    for i in 0..4 {
        let b = byte()?;
        len += usize::from(b & 0x7F) << (7 * i);
        if b & 0x80 == 0 {
            break;
        }
    }
    let end = at + len;
    (end <= data.len()).then_some((typ, end))
}
