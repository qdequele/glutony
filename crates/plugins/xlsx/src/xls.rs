//! Bound what an `.xls` workbook takes before `calamine` opens it.
//!
//! calamine builds a dense grid of every sheet while it opens the file, over the
//! outermost cells: two cells in opposite corners take 16.7 million of them, for each
//! sheet, and any number of sheets may point at the same records. It also copies a
//! shared string for each cell that refers to it, and writes out the text of every
//! formula, which can name others at length or nest without end.
//!
//! [`prepare`] takes the workbook stream out of the file, turns its formulas (never
//! read here: a cell holds its last computed value) into empty ones, and measures what
//! calamine will allocate for the exact bytes it is then given.

use std::collections::{HashSet, VecDeque};
use std::io::{Cursor, Read, Write};
use std::ops::Range;

use calamine::{Cell, Data};
use meili_ingest_plugin_sdk::{DecodeBudget, PluginError};

use crate::{shared_records, unreadable};

/// The first bytes of a compound file, which every `.xls` is.
pub(crate) const MAGIC: &[u8] = &[0xD0, 0xCF, 0x11, 0xE0, 0xA1, 0xB1, 0x1A, 0xE1];

/// How many times over the workbook stream may be read. Each sheet has its own part
/// of it, so a real workbook is read once; sheets that point at the same records are
/// only read again and again.
const MAX_PASSES: usize = 16;

/// Most pieces the shared string table may be cut into. Excel cuts it every 8 KB, so
/// this is 512 MB of strings; calamine's time is quadratic in their number.
const MAX_SST_PIECES: usize = 65_536;

/// A record type calamine does not know, and skips.
const IGNORED: [u8; 2] = [0xFF, 0xFF];

const CONTINUE: u16 = 0x003C;
const BOF: u16 = 0x0809;
const EOF: u16 = 0x000A;
const FORMULA: u16 = 0x0006;

/// The workbook ready for calamine.
pub(crate) struct Prepared {
    /// A compound file holding the workbook stream alone.
    pub file: Vec<u8>,
    /// Bytes calamine takes, at most, to hold it.
    pub grid_bytes: u64,
}

/// Read, neutralise and measure the workbook in `data`. Fails past `budget`, which is
/// only consulted: the grids are freed once the cells are read from them.
pub(crate) fn prepare(data: &[u8], budget: &DecodeBudget) -> Result<Prepared, PluginError> {
    let mut stream = Vec::new();
    {
        let mut file = cfb::CompoundFile::open(Cursor::new(data)).map_err(unreadable)?;
        // The same streams as calamine, in the same order.
        file.open_stream("Workbook")
            .or_else(|_| file.open_stream("Book"))
            .map_err(unreadable)?
            .read_to_end(&mut stream)
            .map_err(unreadable)?;
    }
    empty_formulas(&mut stream)?;
    let grid_bytes = measure(&stream, budget)?;

    let mut file = cfb::CompoundFile::create(Cursor::new(Vec::new())).map_err(unreadable)?;
    {
        let mut workbook = file.create_stream("Workbook").map_err(unreadable)?;
        workbook.write_all(&stream).map_err(unreadable)?;
        workbook.flush().map_err(unreadable)?;
    }
    Ok(Prepared {
        file: file.into_inner().into_inner(),
        grid_bytes,
    })
}

/// One record of the stream, with the `Continue` records that follow it.
struct Record {
    typ: u16,
    /// Where the record starts: its type, its length, then its data.
    at: usize,
    data: Range<usize>,
    pieces: Vec<Range<usize>>,
    next: usize,
}

fn u16_at(stream: &[u8], at: usize) -> Option<u16> {
    let b = stream.get(at..at.checked_add(2)?)?;
    Some(u16::from_le_bytes([b[0], b[1]]))
}

fn u32_at(stream: &[u8], at: usize) -> Option<u32> {
    let b = stream.get(at..at.checked_add(4)?)?;
    Some(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
}

fn truncated() -> PluginError {
    unreadable("a workbook record is truncated")
}

impl Record {
    /// The record at `at`, `None` at the end of the stream.
    fn read(stream: &[u8], at: usize) -> Result<Option<Self>, PluginError> {
        if at >= stream.len() {
            return Ok(None);
        }
        let body = |at: usize| -> Option<(u16, Range<usize>)> {
            let start = at + 4;
            let end = start + usize::from(u16_at(stream, at + 2)?);
            (end <= stream.len()).then_some((u16_at(stream, at)?, start..end))
        };
        let (typ, data) = body(at).ok_or_else(truncated)?;
        let mut next = data.end;
        let mut pieces = Vec::new();
        while stream.len() - next > 4 && u16_at(stream, next) == Some(CONTINUE) {
            let (_, piece) = body(next).ok_or_else(truncated)?;
            next = piece.end;
            pieces.push(piece);
        }
        Ok(Some(Self {
            typ,
            at,
            data,
            pieces,
            next,
        }))
    }

    fn u16(&self, stream: &[u8], offset: usize) -> Result<u16, PluginError> {
        u16_at(&stream[self.data.clone()], offset).ok_or_else(truncated)
    }

    fn u32(&self, stream: &[u8], offset: usize) -> Result<u32, PluginError> {
        u32_at(&stream[self.data.clone()], offset).ok_or_else(truncated)
    }

    /// Row and column, the first fields of every cell record.
    fn position(&self, stream: &[u8]) -> Result<(u32, u32), PluginError> {
        Ok((self.u16(stream, 0)?.into(), self.u16(stream, 2)?.into()))
    }
}

/// The records of one sheet, without those of the charts embedded in it.
struct SheetRecords {
    at: usize,
    seen_bof: bool,
    depth: usize,
}

impl SheetRecords {
    fn new(at: usize) -> Self {
        Self {
            at,
            seen_bof: false,
            depth: 0,
        }
    }

    /// The next record. `read` counts the bytes read of the stream, over all sheets.
    fn next(&mut self, stream: &[u8], read: &mut usize) -> Result<Option<Record>, PluginError> {
        while let Some(record) = Record::read(stream, self.at)? {
            *read = read.saturating_add(record.next - record.at);
            if *read / MAX_PASSES > stream.len() {
                return Err(shared_records());
            }
            self.at = record.next;
            match record.typ {
                BOF if self.depth > 0 || self.seen_bof => self.depth += 1,
                BOF => self.seen_bof = true,
                EOF if self.depth > 0 => self.depth -= 1,
                EOF => return Ok(None),
                _ if self.depth > 0 => (),
                _ => return Ok(Some(record)),
            }
        }
        Ok(None)
    }
}

/// Turn every formula into one calamine reads as empty: names, shared and array
/// formulas become records it skips, and a cell's own formula points at one of those.
fn empty_formulas(stream: &mut [u8]) -> Result<(), PluginError> {
    let mut sheets = Vec::new();
    let mut at = 0;
    while let Some(record) = Record::read(stream, at)? {
        match record.typ {
            0x0085 => sheets.push(record.u32(stream, 0)? as usize),
            0x0018 => stream[record.at..record.at + 2].copy_from_slice(&IGNORED),
            EOF => break,
            _ => (),
        }
        at = record.next;
    }
    let mut done = HashSet::new();
    let mut read = 0;
    for start in sheets {
        if !done.insert(start) {
            continue;
        }
        let mut records = SheetRecords::new(start);
        while let Some(record) = records.next(stream, &mut read)? {
            match record.typ {
                0x04BC | 0x0221 => stream[record.at..record.at + 2].copy_from_slice(&IGNORED),
                FORMULA => {
                    // One byte of tokens: a reference to a shared formula.
                    if let Some(tokens) = stream[record.data].get_mut(20..23) {
                        tokens.copy_from_slice(&[1, 0, 1]);
                    }
                }
                _ => (),
            }
        }
    }
    Ok(())
}

/// The rows and columns a dense grid spans.
#[derive(Default)]
struct Area(Option<(u32, u32, u32, u32)>);

impl Area {
    fn add(&mut self, (row, col): (u32, u32)) {
        let (r0, r1, c0, c1) = self.0.unwrap_or((row, row, col, col));
        self.0 = Some((r0.min(row), r1.max(row), c0.min(col), c1.max(col)));
    }

    fn cells(&self) -> u64 {
        self.0.map_or(0, |(r0, r1, c0, c1)| {
            u64::from(r1 - r0 + 1) * u64::from(c1 - c0 + 1)
        })
    }

    /// The name of the last cell, as a spreadsheet shows it (`IV65536`).
    fn last_cell(&self) -> String {
        let (_, row, _, col) = self.0.unwrap_or_default();
        let mut letters = Vec::new();
        let mut col = col + 1;
        while col > 0 {
            letters.push(char::from(b'A' + ((col - 1) % 26) as u8));
            col = (col - 1) / 26;
        }
        format!("{}{}", letters.iter().rev().collect::<String>(), row + 1)
    }
}

/// What calamine allocates, at most, to open the workbook and hand out its largest
/// sheet. Fails as soon as it is past `budget`.
fn measure(stream: &[u8], budget: &DecodeBudget) -> Result<u64, PluginError> {
    let mut sheets = Vec::new();
    let mut strings = Vec::new();
    let mut codepage = 1200;
    let mut version = 0;
    let mut at = 0;
    while let Some(record) = Record::read(stream, at)? {
        match record.typ {
            0x002F if record.u16(stream, 0)? != 0 => {
                return Err(unreadable("the workbook is password protected"));
            }
            0x0042 => codepage = record.u16(stream, 0)?,
            BOF => version = record.u16(stream, 0)?,
            0x0085 => {
                let name = sheet_name(&stream[record.data.clone()], version);
                sheets.push((record.u32(stream, 0)? as usize, name));
            }
            0x00FC => strings = shared_string_sizes(stream, &record, codepage)?,
            // One sheet's records overlap others, and were changed with them.
            0x0018 => return Err(overlap()),
            EOF => break,
            _ => (),
        }
        at = record.next;
    }

    let node = size_of::<Data>() as u64;
    let formula = size_of::<String>() as u64;
    let mut held: u64 = 0;
    let mut largest: u64 = 0;
    let mut read = 0;
    for (start, name) in sheets {
        let mut records = SheetRecords::new(start);
        let (mut values, mut formulas) = (Area::default(), Area::default());
        let (mut listed, mut text) = (0u64, 0u64);
        let mut last_formula = (0, 0);
        while let Some(record) = records.next(stream, &mut read)? {
            let len = record.data.len() as u64;
            // Text is copied from the record, in UTF-8: at most 3 bytes for each of its
            // own. calamine first reserves the length the record declares.
            let string = |offset| -> Result<u64, PluginError> {
                Ok((3 * len).max(record.u16(stream, offset)?.into()))
            };
            match record.typ {
                // Number, BoolErr, RK
                0x0203 | 0x0205 | 0x027E => {
                    values.add(record.position(stream)?);
                    listed += 1;
                }
                // Label, RString
                0x0204 | 0x00D6 => {
                    values.add(record.position(stream)?);
                    listed += 1;
                    text += string(6)?;
                }
                // LabelSst
                0x00FD => {
                    values.add(record.position(stream)?);
                    listed += 1;
                    let index = record.u32(stream, 6)? as usize;
                    text += strings.get(index).copied().unwrap_or(0);
                }
                // MulRk: row, first column, 6 bytes a cell, last column
                0x00BD => {
                    let (row, col) = record.position(stream)?;
                    let cells = len.saturating_sub(6) / 6;
                    if cells > 0 {
                        values.add((row, col));
                        values.add((row, col + cells as u32 - 1));
                        listed += cells;
                    }
                }
                FORMULA => {
                    last_formula = record.position(stream)?;
                    values.add(last_formula);
                    formulas.add(last_formula);
                    listed += 1;
                    let tokens = stream[record.data.clone()].get(20..23);
                    if tokens.is_some_and(|t| t != [1, 0, 1]) {
                        return Err(overlap());
                    }
                }
                // The text of the last formula
                0x0207 => {
                    values.add(last_formula);
                    listed += 1;
                    text += string(0)?;
                }
                0x04BC | 0x0221 => return Err(overlap()),
                _ => (),
            }
            budget.check_memory(held.saturating_add(text))?;
        }
        let list = listed * size_of::<Cell<Data>>() as u64;
        let grid = values.cells() * node + text;
        let without_gaps = held.saturating_add(largest.max(list));
        held = held
            .saturating_add(grid)
            .saturating_add(formulas.cells() * formula);
        // The list the grid is filled from, or the copy the cells are read from.
        largest = largest.max(grid.max(list));
        if let Err(e) = budget.check_memory(held.saturating_add(largest)) {
            // Its cells fit, and the room calamine gives to the empty ones does not.
            budget.check_memory(without_gaps)?;
            if values.cells() / 2 < listed {
                return Err(e);
            }
            return Err(PluginError::InvalidInput(format!(
                "{}: sheet {name:?} holds {listed} cells but its last used cell is {}, and an \
                 .xls sheet is read with every empty cell before it: more than this worker \
                 decodes in one step (PARSER_MAX_DECODED_MB); nothing was indexed. Delete the \
                 stray cell, or save the file as .xlsx",
                crate::NAME,
                values.last_cell(),
            )));
        }
    }
    Ok(held.saturating_add(largest))
}

/// The name in a `BoundSheet` record, for a message: its length, then (from BIFF8 on) a
/// flag telling characters of two bytes, then its text.
fn sheet_name(record: &[u8], version: u16) -> String {
    let text = |at| record.get(at..).unwrap_or_default();
    let len = record.get(6).copied().unwrap_or(0).into();
    if version < 0x0600 {
        return text(7).iter().take(len).copied().map(char::from).collect();
    }
    if text(7).first().is_none_or(|flags| flags & 1 == 0) {
        return text(8).iter().take(len).copied().map(char::from).collect();
    }
    let units = text(8).as_chunks::<2>().0.iter().take(len);
    char::decode_utf16(units.map(|c| u16::from_le_bytes(*c)))
        .map(|c| c.unwrap_or(char::REPLACEMENT_CHARACTER))
        .collect()
}

fn overlap() -> PluginError {
    unreadable("the sheets of the workbook overlap")
}

/// Bytes each string of the shared string table takes in UTF-8, at most.
fn shared_string_sizes(
    stream: &[u8],
    record: &Record,
    codepage: u16,
) -> Result<Vec<u64>, PluginError> {
    if record.pieces.len() > MAX_SST_PIECES {
        return Err(PluginError::InvalidInput(format!(
            "{}: the shared strings of this workbook are cut into more than {MAX_SST_PIECES} \
             pieces; save the file again from a spreadsheet application",
            crate::NAME
        )));
    }
    let mut table = Pieces {
        data: stream[record.data.clone()].get(8..).ok_or_else(truncated)?,
        rest: record.pieces.iter().map(|p| &stream[p.clone()]).collect(),
    };
    let mut sizes = Vec::new();
    while !table.data.is_empty() || table.next_piece() {
        sizes.push(table.string(codepage)?);
    }
    Ok(sizes)
}

/// The shared string table: the rest of the current piece, and the pieces after it.
struct Pieces<'a> {
    data: &'a [u8],
    rest: VecDeque<&'a [u8]>,
}

impl<'a> Pieces<'a> {
    fn next_piece(&mut self) -> bool {
        match self.rest.pop_front() {
            Some(piece) => {
                self.data = piece;
                true
            }
            None => false,
        }
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], PluginError> {
        let (head, rest) = self.data.split_at_checked(n).ok_or_else(truncated)?;
        self.data = rest;
        Ok(head)
    }

    /// Skip `n` bytes, across pieces.
    fn skip(&mut self, mut n: usize) -> Result<(), PluginError> {
        while n > 0 {
            if self.data.is_empty() && !self.next_piece() {
                return Err(truncated());
            }
            let here = n.min(self.data.len());
            self.data = &self.data[here..];
            n -= here;
        }
        Ok(())
    }

    /// Consume one `XLUnicodeRichExtendedString`, and return its size.
    fn string(&mut self, codepage: u16) -> Result<u64, PluginError> {
        if self.data.is_empty() {
            return Ok(0);
        }
        let head = self.take(3)?;
        let mut chars = usize::from(u16::from_le_bytes([head[0], head[1]]));
        let flags = head[2];
        let mut wide = flags & 0x1 != 0;
        let mut trailing = 0;
        if flags & 0x8 != 0 {
            let runs = self.take(2)?;
            trailing += 4 * usize::from(u16::from_le_bytes([runs[0], runs[1]]));
        }
        if flags & 0x4 != 0 {
            let ext = self.take(4)?;
            trailing += u32::from_le_bytes([ext[0], ext[1], ext[2], ext[3]]) as usize;
        }
        let mut size = 0;
        while chars > 0 {
            let width = if wide { 2 } else { 1 };
            let here = chars.min(self.data.len() / width);
            size += utf8_size(self.take(here * width)?, wide, codepage);
            chars -= here;
            if chars > 0 {
                // The string goes on in the next piece, which starts with its own flag.
                if !self.next_piece() {
                    return Err(truncated());
                }
                wide = self.take(1)?[0] & 0x1 != 0;
            }
        }
        self.skip(trailing)?;
        Ok(size)
    }
}

/// UTF-8 size of `text`, one byte a character or two when `wide`.
fn utf8_size(text: &[u8], wide: bool, codepage: u16) -> u64 {
    // A byte order mark, or a code page that is not UTF-16, makes calamine decode the
    // bytes in another encoding: at most 3 bytes for each.
    let bom = text.starts_with(&[0xEF, 0xBB, 0xBF]) || text.starts_with(&[0xFE, 0xFF]);
    match (wide, codepage == 1200) {
        (false, true) => text.iter().map(|b| 1 + u64::from(*b >= 0x80)).sum(),
        (true, true) if !bom => text
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| match u16::from_le_bytes(*c) {
                0..=0x7F => 1,
                0x80..=0x7FF => 2,
                _ => 3,
            })
            .sum(),
        // Each one-byte character gets a zero byte first.
        (false, false) => 4 * text.len() as u64,
        (true, _) => 3 * text.len() as u64,
    }
}
