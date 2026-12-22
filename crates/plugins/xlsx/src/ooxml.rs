//! What a zipped Excel workbook costs `calamine` before it reads a cell.
//!
//! calamine keeps an object for every shared string, font, fill, border, number format,
//! cell format, defined name, relationship and sheet of the workbook: an element of six
//! bytes, which deflate makes a thousand times smaller still, can take over a hundred.
//! Every cell format also holds its own copy of a font name and a number format, and
//! every sheet a copy of the path of its part. [`hold_xlsx`] and [`hold_xlsb`] count all
//! of it, and take it from the step's memory, before the workbook is opened.
//!
//! In an `.xlsb`, defined names are also written out as text, where one can repeat
//! others at length or nest until the stack overflows: [`without_names`] takes them out.

use std::collections::HashMap;
use std::io::{self, BufRead, BufReader, Cursor, Read, Write};

use calamine::{Borders, Fill, Font, Sheet, Style};
use meili_ingest_plugin_sdk::{DecodeBudget, PluginError};
use quick_xml::Reader;
use quick_xml::escape::unescape;
use quick_xml::events::{BytesStart, Event};
use zip::ZipArchive;
use zip::write::SimpleFileOptions;

use crate::held::Held;
use crate::{MAX_TOTAL_BYTES, shared_records, unreadable};

const STRING: u64 = size_of::<String>() as u64;
/// Smallest block of memory the allocator hands out, for a text of any length.
const BLOCK: u64 = 32;
/// A list or a map that grew by doubling has room for twice what it holds.
const ROOM: u64 = 2;

/// The parts of a zipped workbook, found by the names calamine finds them by: in any
/// case, with either separator, and the last one of a name.
pub(crate) struct Parts<'a> {
    data: &'a [u8],
    zip: ZipArchive<Cursor<&'a [u8]>>,
    /// Index and inflated size of each part.
    index: HashMap<Vec<u8>, (usize, u64)>,
}

fn normalized(name: &[u8]) -> Vec<u8> {
    name.iter()
        .map(|b| match b {
            b'\\' => b'/',
            _ => b.to_ascii_lowercase(),
        })
        .collect()
}

impl<'a> Parts<'a> {
    /// `None` when `data` is no zip archive.
    pub fn new(data: &'a [u8]) -> Option<Self> {
        let mut zip = ZipArchive::new(Cursor::new(data)).ok()?;
        let mut index = HashMap::with_capacity(zip.len());
        for i in 0..zip.len() {
            if let Ok(entry) = zip.by_index_raw(i) {
                index.insert(normalized(entry.name_raw()), (i, entry.size()));
            }
        }
        Some(Self { data, zip, index })
    }

    fn find(&self, path: &str) -> Option<(usize, u64)> {
        self.index.get(&normalized(path.as_bytes())).copied()
    }

    fn size(&self, path: &str) -> u64 {
        self.find(path).map_or(0, |(_, size)| size)
    }

    fn open<'p>(&'p mut self, path: &str) -> Option<impl BufRead + use<'p, 'a>> {
        let (index, _) = self.find(path)?;
        self.zip.by_index(index).ok().map(BufReader::new)
    }

    /// The parts that relationships, given as ids and paths, lead to.
    fn targets(&self, links: Vec<(String, String)>) -> HashMap<String, Target> {
        let target = |path: String| Target {
            path: path.len() as u64,
            size: self.size(&path),
        };
        links
            .into_iter()
            .map(|(id, path)| (id, target(path)))
            .collect()
    }
}

/// Call `each` with every element that opens and every text in the XML `part`, up to the
/// malformed event calamine stops at too.
fn read_xml(
    part: Option<impl BufRead>,
    mut each: impl FnMut(Item<'_>) -> Result<(), PluginError>,
) -> Result<(), PluginError> {
    let Some(part) = part else { return Ok(()) };
    let mut reader = Reader::from_reader(part);
    reader.config_mut().check_end_names = false;
    let mut buf = Vec::new();
    while let Ok(event) = reader.read_event_into(&mut buf) {
        match event {
            Event::Start(e) | Event::Empty(e) => each(Item::Element(&e))?,
            Event::Text(t) => each(Item::Text(t.len() as u64))?,
            Event::CData(t) => each(Item::Text(t.len() as u64))?,
            Event::GeneralRef(t) => each(Item::Text(t.len() as u64))?,
            Event::Eof => break,
            _ => (),
        }
        buf.clear();
    }
    Ok(())
}

enum Item<'a> {
    Element(&'a BytesStart<'a>),
    /// Length of a text.
    Text(u64),
}

/// The raw values of the attributes named `keys`. As calamine does, the last one of a
/// name wins, and the rest is not read once as many as `keys` were found.
fn attributes<const N: usize>(
    e: &BytesStart<'_>,
    keys: [&str; N],
) -> Result<[Option<String>; N], PluginError> {
    let mut values = [const { None }; N];
    let mut found = 0;
    for a in e.attributes().with_checks(false) {
        let a = a.map_err(unreadable)?;
        if let Some(i) = keys.iter().position(|key| *key == a.key.as_ref()) {
            values[i] = Some(a.value.into_owned());
            found += 1;
            if found == N {
                break;
            }
        }
    }
    Ok(values)
}

fn unescaped(value: Option<String>) -> Result<String, PluginError> {
    let value = value.unwrap_or_default();
    Ok(unescape(&value).map_err(unreadable)?.into_owned())
}

/// The part a relationship leads to.
struct Target {
    /// Length of its path.
    path: u64,
    /// Inflated size of the part.
    size: u64,
}

/// The sheets of a workbook, as they are listed.
#[derive(Default)]
struct SheetList {
    /// Size of the part of the first sheet of each name: the one calamine reads for all.
    parts: HashMap<String, u64>,
    /// Bytes read to go through every sheet asked for.
    read: u64,
}

impl SheetList {
    /// Count one more sheet. Each has its own part in a real workbook, so all of them
    /// together are no larger than the workbook.
    fn add(
        &mut self,
        budget: &DecodeBudget,
        held: &mut Held,
        name: String,
        target: Option<&Target>,
        wants: &impl Fn(&str) -> bool,
    ) -> Result<(), PluginError> {
        // calamine fails on a sheet whose relationship is missing.
        let Some(target) = target else { return Ok(()) };
        let texts = 2 * name.len() as u64 + target.path + 3 * BLOCK;
        held.add(
            budget,
            ROOM * (size_of::<Sheet>() as u64 + 2 * STRING) + texts,
        )?;
        let wanted = wants(&name);
        let size = *self.parts.entry(name).or_insert(target.size);
        if wanted {
            self.read = self.read.saturating_add(size);
        }
        if self.read > MAX_TOTAL_BYTES {
            return Err(shared_records());
        }
        Ok(())
    }
}

/// Take from `held` what calamine takes to open the `.xlsx` in `parts`, and fail if the
/// sheets that `wants` names read the same parts too many times over.
///
/// Excel allows 65,490 cell formats, with font names of 31 characters and number formats
/// of 255: a few tens of MB. A million shared strings take about a hundred.
pub(crate) fn hold_xlsx(
    parts: &mut Parts<'_>,
    budget: &DecodeBudget,
    held: &mut Held,
    wants: impl Fn(&str) -> bool,
) -> Result<(), PluginError> {
    let mut workbook = None;
    read_xml(parts.open("_rels/.rels"), |item| {
        if let Item::Element(e) = item
            && e.local_name().as_ref() == "Relationship"
        {
            let [typ, target] = attributes(e, ["Type", "Target"])?;
            if typ.is_some_and(|t| t.ends_with("/relationships/officeDocument")) && target.is_some()
            {
                workbook = Some(unescaped(target)?);
            }
        }
        Ok(())
    })?;
    // Not an `.xlsx`: calamine stops here too.
    let Some(workbook) = workbook else {
        return Ok(());
    };
    let (folder, workbook) = workbook.split_at(workbook.rfind('/').map_or(0, |i| i + 1));
    let folder = folder.strip_prefix('/').unwrap_or(folder);
    let workbook = match workbook {
        "" => "workbook.xml",
        name => name,
    };

    read_xml(
        parts.open(&format!("{folder}sharedStrings.xml")),
        |item| match item {
            Item::Element(e) if e.local_name().as_ref() == "si" => {
                held.add(budget, ROOM * STRING + BLOCK)
            }
            Item::Element(_) => Ok(()),
            Item::Text(len) => held.add(budget, len),
        },
    )?;

    // A theme only lists colours, which take about as much as the elements they are in.
    held.add(
        budget,
        ROOM * parts.size(&format!("{folder}theme/theme1.xml")),
    )?;
    let (mut formats, mut font, mut number_format) = (0u64, 0u64, 0u64);
    read_xml(parts.open(&format!("{folder}styles.xml")), |item| {
        let Item::Element(e) = item else {
            return Ok(());
        };
        let len = e.len() as u64;
        let bytes = match e.local_name().as_ref() {
            "font" => ROOM * size_of::<Font>() as u64 + BLOCK,
            "name" => {
                font = font.max(len);
                len
            }
            "fill" => ROOM * size_of::<Fill>() as u64,
            "border" => ROOM * size_of::<Borders>() as u64,
            "numFmt" => {
                number_format = number_format.max(len);
                ROOM * 2 * STRING + 2 * BLOCK + len
            }
            // Its style, and one byte in the list of formats.
            "xf" => {
                formats += 1;
                ROOM * (size_of::<Style>() as u64 + 1) + 2 * BLOCK
            }
            _ => 0,
        };
        held.add(budget, bytes)
    })?;
    held.add(budget, formats.saturating_mul(font + number_format))?;

    let rels = parts.open(&format!("{folder}_rels/{workbook}.rels"));
    let links = relationships(rels, budget, held, |e| {
        let [id, _, target] = attributes(e, ["Id", "Type", "Target"])?;
        let target = target.unwrap_or_default();
        let path = match target.strip_prefix('/') {
            Some(path) => path.to_owned(),
            None => format!("{folder}{target}"),
        };
        Ok((id, path))
    })?;
    let targets = parts.targets(links);
    let mut sheets = SheetList::default();
    read_xml(
        parts.open(&format!("{folder}{workbook}")),
        |item| match item {
            Item::Element(e) => match e.local_name().as_ref() {
                "sheet" => {
                    let (mut name, mut id) = (None, None);
                    for a in e.attributes().with_checks(false) {
                        let a = a.map_err(unreadable)?;
                        match a.key.as_ref() {
                            "name" => name = Some(a.value.into_owned()),
                            key if key == "id" || key.ends_with(":id") => {
                                id = Some(a.value.into_owned());
                            }
                            _ => (),
                        }
                    }
                    let target = targets.get(&id.unwrap_or_default());
                    sheets.add(budget, held, unescaped(name)?, target, &wants)
                }
                "definedName" => held.add(budget, ROOM * 2 * STRING + 2 * BLOCK + e.len() as u64),
                _ => Ok(()),
            },
            Item::Text(len) => held.add(budget, len),
        },
    )
}

/// The relationships in `part`: their ids, and the paths `link` reads from each.
fn relationships(
    part: Option<impl BufRead>,
    budget: &DecodeBudget,
    held: &mut Held,
    link: impl Fn(&BytesStart<'_>) -> Result<(Option<String>, String), PluginError>,
) -> Result<Vec<(String, String)>, PluginError> {
    let mut found = Vec::new();
    read_xml(part, |item| {
        if let Item::Element(e) = item
            && e.local_name().as_ref() == "Relationship"
        {
            held.add(budget, ROOM * 3 * STRING + 3 * BLOCK + e.len() as u64)?;
            if let (Some(id), path) = link(e)? {
                found.push((id, path));
            }
        }
        Ok(())
    })?;
    Ok(found)
}

/// The part of an `.xlsb` that lists its sheets and its defined names.
const XLSB_WORKBOOK: &str = "xl/workbook.bin";
const BRT_SST_ITEM: u16 = 0x0013;
const BRT_NAME: u16 = 0x0027;
const BRT_BUNDLE_SHEET: u16 = 0x009C;
const BRT_EXTERN_SHEET: u16 = 0x016A;

/// [`hold_xlsx`] for an `.xlsb`.
pub(crate) fn hold_xlsb(
    parts: &mut Parts<'_>,
    budget: &DecodeBudget,
    held: &mut Held,
    wants: impl Fn(&str) -> bool,
) -> Result<(), PluginError> {
    let mut buf = Vec::new();
    read_records(
        parts.open("xl/sharedStrings.bin"),
        &mut buf,
        |typ, _, buf| {
            if typ != BRT_SST_ITEM {
                return Ok(());
            }
            // calamine reads every record into the same buffer and a string from all of
            // it, so an item too short to hold one copies the string before it again.
            let text = buf.get(1..).map_or(0, |b| wide_len(b).1) as u64;
            // UTF-8 takes at most 3 bytes for 2 of UTF-16.
            held.add(budget, ROOM * STRING + BLOCK + 3 * text)
        },
    )?;
    // One byte for each cell format, of 2 bytes and more.
    held.add(budget, ROOM * parts.size("xl/styles.bin"))?;

    // The one part calamine finds by its exact name.
    let rels = parts.zip.by_name("xl/_rels/workbook.bin.rels");
    let links = relationships(rels.ok().map(BufReader::new), budget, held, |e| {
        let [id, target] = attributes(e, ["Id", "Target"])?;
        Ok((id, format!("xl/{}", unescaped(target)?)))
    })?;
    let targets = parts.targets(links);
    let mut sheets = SheetList::default();
    read_records(parts.open(XLSB_WORKBOOK), &mut buf, |typ, len, buf| {
        let Some(texts) = buf[..len].get(8..).filter(|_| typ == BRT_BUNDLE_SHEET) else {
            return Ok(());
        };
        let (id, name) = wide(texts);
        let (name, _) = wide(name);
        sheets.add(budget, held, name, targets.get(&id), &wants)
    })
}

/// Bytes before the text at the start of `data`, and its length in 2-byte units.
fn wide_len(data: &[u8]) -> (usize, usize) {
    match data.first_chunk() {
        // As calamine, nothing is read past the end.
        Some(len) => (
            4,
            (u32::from_le_bytes(*len) as usize).min((data.len() - 4) / 2),
        ),
        None => (data.len(), 0),
    }
}

/// The text at the start of `data`, and what follows it.
fn wide(data: &[u8]) -> (String, &[u8]) {
    let (start, units) = wide_len(data);
    let (text, rest) = data[start..].split_at(2 * units);
    let units = text
        .as_chunks::<2>()
        .0
        .iter()
        .map(|c| u16::from_le_bytes(*c));
    (
        char::decode_utf16(units)
            .map(|c| c.unwrap_or(char::REPLACEMENT_CHARACTER))
            .collect(),
        rest,
    )
}

/// Call `each` with the type and the length of every record of `part`, up to a truncated
/// one. The body is at the start of `buf`, before what longer records left there.
fn read_records(
    part: Option<impl BufRead>,
    buf: &mut Vec<u8>,
    mut each: impl FnMut(u16, usize, &[u8]) -> Result<(), PluginError>,
) -> Result<(), PluginError> {
    let Some(mut part) = part else { return Ok(()) };
    buf.clear();
    while let Ok((typ, len)) = record_header(&mut part) {
        if buf.len() < len {
            buf.resize(len, 0);
        }
        if part.read_exact(&mut buf[..len]).is_err() {
            break;
        }
        each(typ, len, buf)?;
    }
    Ok(())
}

/// Type and body length of the record at the start of `data`: a type of one or two
/// bytes, then a length of one to four.
fn record_header(data: &mut impl Read) -> io::Result<(u16, usize)> {
    let mut byte = || {
        let mut b = [0];
        data.read_exact(&mut b).map(|()| b[0])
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
    Ok((typ, len))
}

/// The `.xlsb` workbook in `parts` without its defined names, which only formulas use
/// (a cell holds its last computed value). `None` when there is nothing to take out.
pub(crate) fn without_names(
    parts: &mut Parts<'_>,
    budget: &DecodeBudget,
    held: &mut Held,
) -> Result<Option<Vec<u8>>, PluginError> {
    let Some((changed, size)) = parts.find(XLSB_WORKBOOK) else {
        return Ok(None);
    };
    // The part, then its copy.
    held.add(budget, 2 * size)?;
    let mut part = Vec::new();
    let mut entry = parts.zip.by_index(changed).map_err(unreadable)?;
    let name = entry.name().map_err(unreadable)?.into_owned();
    entry.read_to_end(&mut part).map_err(unreadable)?;
    drop(entry);
    let kept = without_name_records(&part);
    if kept.len() == part.len() {
        return Ok(None);
    }
    held.add(budget, parts.data.len() as u64)?;
    let mut out = zip::ZipWriter::new(Cursor::new(Vec::with_capacity(parts.data.len())));
    for index in 0..parts.zip.len() {
        if index == changed {
            out.start_file(name.as_str(), SimpleFileOptions::default())
                .map_err(unreadable)?;
            out.write_all(&kept).map_err(unreadable)?;
        } else {
            out.raw_copy_file(parts.zip.by_index_raw(index).map_err(unreadable)?)
                .map_err(unreadable)?;
        }
    }
    Ok(Some(out.finish().map_err(unreadable)?.into_inner()))
}

fn without_name_records(part: &[u8]) -> Vec<u8> {
    let mut kept = Vec::with_capacity(part.len());
    let mut rest = part;
    let mut body = part;
    while let Ok((typ, len)) = record_header(&mut body) {
        let Some(next) = body.get(len..) else { break };
        if typ != BRT_NAME && typ != BRT_EXTERN_SHEET {
            kept.extend_from_slice(&rest[..rest.len() - next.len()]);
        }
        (rest, body) = (next, next);
    }
    // A truncated last record is left for calamine to report.
    kept.extend_from_slice(rest);
    kept
}
