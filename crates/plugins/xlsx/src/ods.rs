//! A sparse reader for `.ods` workbooks.
//!
//! `calamine` expands `number-columns-repeated` and `number-rows-repeated` into a
//! dense grid while it opens the file, so a one-KB workbook asks for up to 100
//! million cells per sheet before any limit can apply. This reader keeps the cells
//! that hold a value and charges each repetition to the [`DecodeBudget`] before it
//! copies it. It reads the same elements and attributes as calamine and gives the
//! same values, so a workbook yields the same cells as before.

use std::io::{BufRead, BufReader, Cursor, Read};

use calamine::Data;
use meili_ingest_plugin_sdk::{ActivityContext, DecodeBudget, PluginError};
use quick_xml::Reader;
use quick_xml::escape::{resolve_xml_entity, unescape};
use quick_xml::events::{BytesRef, BytesStart, Event};
use quick_xml::name::QName;
use zip::ZipArchive;

use crate::cells::{MAX_COLS, MAX_ROWS, SheetCells};
use crate::unreadable;

const MIMETYPE: &[u8] = b"application/vnd.oasis.opendocument.spreadsheet";

/// Read every sheet of the workbook in `data`, in document order: its name and its
/// cells. `new_sheet` gives the empty [`SheetCells`] a sheet is read into.
pub(crate) fn read(
    ctx: &ActivityContext,
    data: &[u8],
    budget: &mut DecodeBudget,
    new_sheet: impl Fn(&str) -> SheetCells,
) -> Result<Vec<(String, SheetCells)>, PluginError> {
    let mut zip = ZipArchive::new(Cursor::new(data)).map_err(unreadable)?;
    let mut mimetype = [0u8; MIMETYPE.len()];
    let is_ods = zip
        .by_name("mimetype")
        .is_ok_and(|mut entry| entry.read_exact(&mut mimetype).is_ok() && mimetype == MIMETYPE);
    if !is_ods {
        return Err(unreadable("Cannot detect file format"));
    }
    check_not_encrypted(&mut zip)?;

    let mut reader = xml(zip.by_name("content.xml").map_err(unreadable)?);
    let mut buf = Vec::with_capacity(1024);
    let mut sheets = Vec::new();
    let mut to_build = 0;
    loop {
        buf.clear();
        match reader.read_event_into(&mut buf).map_err(unreadable)? {
            Event::Start(e) if e.name() == QName("table:table") => {
                if let Some(name) = attribute(&e, "table:name")? {
                    let mut cells = new_sheet(&name);
                    // Every sheet is read before the documents of the first are built.
                    cells.to_build = to_build;
                    read_table(ctx, &mut reader, budget, &mut cells)?;
                    to_build = cells.to_build;
                    sheets.push((name, cells));
                }
            }
            Event::Eof => return Ok(sheets),
            _ => (),
        }
    }
}

fn xml<R: Read>(part: R) -> Reader<BufReader<R>> {
    let mut reader = Reader::from_reader(BufReader::new(part));
    let config = reader.config_mut();
    config.check_end_names = false;
    config.trim_text(false);
    config.check_comments = false;
    config.expand_empty_elements = true;
    reader
}

fn check_not_encrypted(zip: &mut ZipArchive<Cursor<&[u8]>>) -> Result<(), PluginError> {
    let mut reader = xml(zip.by_name("META-INF/manifest.xml").map_err(unreadable)?);
    let mut buf = Vec::new();
    loop {
        buf.clear();
        match reader.read_event_into(&mut buf).map_err(unreadable)? {
            Event::Start(e) if e.name() == QName("manifest:encryption-data") => {
                return Err(unreadable("the workbook is password protected"));
            }
            Event::Eof => return Ok(()),
            _ => (),
        }
    }
}

/// The unescaped value of the attribute named `key`.
fn attribute(e: &BytesStart<'_>, key: &str) -> Result<Option<String>, PluginError> {
    match e.try_get_attribute(key).map_err(unreadable)? {
        Some(a) => Ok(Some(unescape(&a.value).map_err(unreadable)?.into_owned())),
        None => Ok(None),
    }
}

/// A repeat count, 1 when the attribute is absent.
fn count(e: &BytesStart<'_>, key: &str) -> Result<u64, PluginError> {
    attribute(e, key)?.map_or(Ok(1), |v| v.parse().map_err(unreadable))
}

/// Read the rows up to the end of the current `table:table`.
fn read_table<R: BufRead>(
    ctx: &ActivityContext,
    reader: &mut Reader<R>,
    budget: &mut DecodeBudget,
    cells: &mut SheetCells,
) -> Result<(), PluginError> {
    let mut buf = Vec::with_capacity(1024);
    let mut row: u32 = 0;
    loop {
        buf.clear();
        match reader.read_event_into(&mut buf).map_err(unreadable)? {
            Event::Start(e) if e.name() == QName("table:table-row") => {
                ctx.check_cancelled()?;
                let repeats = count(&e, "table:number-rows-repeated")?;
                // Rows past the last one the format allows are dropped, as calamine does.
                let end = u64::from(row).saturating_add(repeats).min(MAX_ROWS.into()) as u32;
                let runs = read_row(reader, budget)?;
                cells.insert_rows(budget, row..end, &runs)?;
                row = end;
            }
            Event::End(e) if e.name() == QName("table:table") => return Ok(()),
            Event::Eof => return Err(unreadable("content.xml ends inside a table")),
            _ => (),
        }
    }
}

/// One cell value and the columns it fills.
type Run = (std::ops::Range<u32>, Data);

/// The cells holding a value in the current `table:table-row`.
fn read_row<R: BufRead>(
    reader: &mut Reader<R>,
    budget: &mut DecodeBudget,
) -> Result<Vec<Run>, PluginError> {
    let mut buf = Vec::with_capacity(1024);
    let mut skipped = Vec::new();
    let mut runs = Vec::new();
    let mut col: u32 = 0;
    loop {
        buf.clear();
        match reader.read_event_into(&mut buf).map_err(unreadable)? {
            Event::Start(e) if is_cell(e.name()) => {
                let repeats = count(&e, "table:number-columns-repeated")?;
                let end = u64::from(col).saturating_add(repeats).min(MAX_COLS.into()) as u32;
                let (value, closed) = read_cell(reader, budget, &e)?;
                if !matches!(value, Data::Empty) && col < end {
                    runs.push((col..end, value));
                }
                col = end;
                if !closed {
                    skipped.clear();
                    reader
                        .read_to_end_into(e.name(), &mut skipped)
                        .map_err(unreadable)?;
                }
            }
            Event::Text(t) if t.bytes().all(|b| matches!(b, b' ' | b'\t' | b'\r' | b'\n')) => {}
            Event::End(e) if e.name() == QName("table:table-row") => return Ok(runs),
            _ => return Err(unreadable("a table row holds something else than cells")),
        }
    }
}

fn is_cell(name: QName<'_>) -> bool {
    name == QName("table:table-cell") || name == QName("table:covered-table-cell")
}

/// The value of the cell opened by `e`, and whether its end tag was read.
fn read_cell<R: BufRead>(
    reader: &mut Reader<R>,
    budget: &mut DecodeBudget,
    e: &BytesStart<'_>,
) -> Result<(Data, bool), PluginError> {
    let mut value = None;
    let (mut is_string, mut is_error) = (false, false);
    for a in e.attributes().with_checks(false) {
        let a = a.map_err(unreadable)?;
        let text = || {
            unescape(&a.value)
                .map(|v| v.into_owned())
                .map_err(unreadable)
        };
        match a.key.as_ref() {
            "calcext:value-type" => is_error = a.value == "error",
            // The first value attribute wins.
            _ if value.is_some() => (),
            "office:value" => value = Some(Data::Float(a.value.parse().map_err(unreadable)?)),
            "office:string-value" => value = Some(Data::String(text()?)),
            "office:date-value" => value = Some(Data::DateTimeIso(text()?)),
            "office:time-value" => value = Some(Data::DurationIso(text()?)),
            "office:boolean-value" => {
                value = Some(Data::Bool(a.value == "TRUE" || a.value == "true"));
            }
            "office:value-type" => is_string = a.value == "string",
            _ => (),
        }
    }
    // Without a value attribute, the text of a string cell is its content. LibreOffice
    // also stores the text of an error there, next to an empty string value.
    let in_content = match &value {
        None => is_string,
        Some(Data::String(s)) => is_error && s.is_empty(),
        Some(_) => false,
    };
    if in_content {
        return Ok((Data::String(read_text(reader, budget)?), true));
    }
    Ok((value.unwrap_or(Data::Empty), false))
}

/// The text content of the current cell, up to its end tag.
fn read_text<R: BufRead>(
    reader: &mut Reader<R>,
    budget: &mut DecodeBudget,
) -> Result<String, PluginError> {
    let mut buf = Vec::new();
    let mut s = String::new();
    let mut first_paragraph = true;
    let mut in_annotation = false;
    loop {
        buf.clear();
        match reader.read_event_into(&mut buf).map_err(unreadable)? {
            Event::Eof => return Err(unreadable("content.xml ends inside a cell")),
            Event::End(e) if e.name() == QName("office:annotation") => in_annotation = false,
            _ if in_annotation => (),
            Event::Text(t) => s.push_str(&t.xml10_content()),
            Event::GeneralRef(e) => push_reference(&e, &mut s)?,
            Event::End(e) if is_cell(e.name()) => return Ok(s),
            Event::Start(e) => match e.name().as_ref() {
                "office:annotation" => in_annotation = true,
                "text:p" if first_paragraph => first_paragraph = false,
                "text:p" | "text:line-break" => s.push('\n'),
                "text:tab" => s.push('\t'),
                "text:s" => {
                    // A few bytes ask for any number of spaces.
                    let spaces = count(&e, "text:c")?;
                    budget.hold(spaces)?;
                    s.extend(std::iter::repeat_n(' ', spaces as usize));
                }
                _ => (),
            },
            _ => (),
        }
    }
}

fn push_reference(entity: &BytesRef<'_>, s: &mut String) -> Result<(), PluginError> {
    if let Some(text) = resolve_xml_entity(entity.as_ref()) {
        s.push_str(text);
    } else if let Some(c) = entity.resolve_char_ref().map_err(unreadable)? {
        s.push(c);
    } else {
        return Err(unreadable(format!("unknown entity &{};", entity.as_ref())));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use calamine::{Ods, Reader as _};
    use meili_ingest_plugin_sdk::DecodeLimits;
    use std::io::Write;

    fn ods(body: &str) -> Vec<u8> {
        let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
        let content = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><office:document-content>\
             <office:body><office:spreadsheet>{body}</office:spreadsheet></office:body>\
             </office:document-content>"
        );
        for (name, data) in [
            ("mimetype", MIMETYPE),
            ("META-INF/manifest.xml", b"<manifest:manifest/>".as_slice()),
            ("content.xml", content.as_bytes()),
        ] {
            zip.start_file(name, zip::write::SimpleFileOptions::default())
                .unwrap();
            zip.write_all(data).unwrap();
        }
        zip.finish().unwrap().into_inner()
    }

    fn read_all(data: &[u8]) -> Vec<(String, SheetCells)> {
        let mut budget = DecodeBudget::new(DecodeLimits::default(), "x");
        read(&ActivityContext::noop(), data, &mut budget, |_| {
            SheetCells::keeping(None, true)
        })
        .unwrap()
    }

    #[test]
    fn reads_the_same_cells_as_calamine() {
        let data = ods(r#"
          <table:table table:name="A &amp; B">
            <table:table-column table:number-columns-repeated="16384"/>
            <table:table-header-rows>
            <table:table-row table:number-rows-repeated="3"><table:table-cell/></table:table-row>
            <table:table-row>
              <table:table-cell table:number-columns-repeated="2"/>
              <table:table-cell office:value-type="string"><text:p>a &lt;b&gt; &#xe9;<text:s text:c="3"/>c</text:p><text:p>second<text:tab/>x<text:line-break/>y</text:p></table:table-cell>
              <table:table-cell office:value-type="string"><office:annotation><text:p>note</text:p></office:annotation><text:p>kept</text:p></table:table-cell>
              <table:table-cell table:number-columns-repeated="3" office:value-type="float" office:value="4.5"><text:p>4,5</text:p></table:table-cell>
            </table:table-row>
            </table:table-header-rows>
            <table:table-row table:number-rows-repeated="2">
              <table:table-cell office:value-type="date" office:date-value="2024-01-02"><text:p>x</text:p></table:table-cell>
              <table:covered-table-cell/>
              <table:table-cell office:value-type="time" office:time-value="PT1H"/>
              <table:table-cell office:value-type="boolean" office:boolean-value="true"/>
              <table:table-cell office:value-type="string" office:string-value="from &quot;attr&quot;"><text:p>shown</text:p></table:table-cell>
              <table:table-cell office:value-type="string" office:string-value="" calcext:value-type="error"><text:p>#N/A</text:p></table:table-cell>
              <table:table-cell table:formula="of:=1+1"/>
              <table:table-cell office:value-type="string"/>
            </table:table-row>
            <table:table-row table:number-rows-repeated="1048000"><table:table-cell table:number-columns-repeated="16384"/></table:table-row>
          </table:table>
          <table:table table:name="Empty"><table:table-row><table:table-cell/></table:table-row></table:table>"#);
        let ours = read_all(&data);
        let mut calamine = Ods::new(Cursor::new(&data[..])).unwrap();
        let names: Vec<_> = ours.iter().map(|(name, _)| name.clone()).collect();
        assert_eq!(names, calamine.sheet_names());
        for (name, cells) in ours {
            let range = calamine.worksheet_range(&name).unwrap();
            let (row0, col0) = range.start().unwrap_or_default();
            let expected: Vec<_> = range
                .used_cells()
                .map(|(r, c, v)| (row0 + r as u32, col0 + c as u32, v.clone()))
                .collect();
            let got: Vec<_> = cells
                .rows
                .into_iter()
                .flat_map(|(r, row)| row.into_iter().map(move |(c, v)| (r, c, v)))
                .collect();
            assert_eq!(got, expected, "{name}");
        }
    }

    #[test]
    fn rows_and_columns_stop_at_the_last_one_of_the_format() {
        let data = ods(r#"<table:table table:name="S">
            <table:table-row table:number-rows-repeated="1048575"><table:table-cell table:number-columns-repeated="16383"/></table:table-row>
            <table:table-row table:number-rows-repeated="9"><table:table-cell table:number-columns-repeated="16383"/>
              <table:table-cell table:number-columns-repeated="99999999999" office:value-type="float" office:value="1"/></table:table-row>
          </table:table>"#);
        let (_, cells) = read_all(&data).remove(0);
        assert_eq!(cells.rows.len(), 1);
        assert_eq!(cells.rows[&(MAX_ROWS - 1)].len(), 1);
        assert_eq!((cells.first_col(), cells.width()), (MAX_COLS - 1, 1));
    }

    #[test]
    fn repeated_spaces_are_charged_before_they_are_written() {
        let data = ods(r#"<table:table table:name="S"><table:table-row>
            <table:table-cell office:value-type="string"><text:p><text:s text:c="9999999999999"/></text:p></table:table-cell>
            </table:table-row></table:table>"#);
        let mut budget = DecodeBudget::new(DecodeLimits::default(), "x");
        let err = read(&ActivityContext::noop(), &data, &mut budget, |_| {
            SheetCells::keeping(None, true)
        })
        .unwrap_err();
        assert!(
            matches!(&err, PluginError::InvalidInput(m) if m.contains("PARSER_MAX_DECODED_MB")),
            "{err}"
        );
    }
}
