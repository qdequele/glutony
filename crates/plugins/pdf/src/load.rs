//! Load a PDF without letting the loader decode anything unbounded.
//!
//! Cross-reference streams and object streams are compressed, and a PDF parser inflates
//! and parses all of them before it hands anything back. `lopdf` can bound each stream,
//! but not their sum, and not the objects parsed from them (`[1 1 1 1]` takes 50 times
//! its size). So the loader is only trusted with the objects written plainly in the file,
//! through a filter that counts them and holds object streams back; those are expanded
//! here, one object at a time, each counted before it is kept.

use std::cell::RefCell;
use std::io::Read;
use std::panic::{self, AssertUnwindSafe};

use flate2::read::ZlibDecoder;
use lopdf::xref::XrefEntry;
use lopdf::{
    DecompressError, Dictionary, Document, LoadOptions, Object, ObjectId, ObjectStream, Stream,
    dictionary,
};
use meili_ingest_plugin_sdk::PluginError;
use meili_ingest_plugin_sdk::limits::{DecodeBudget, DecodeLimits};
use meili_ingest_plugin_sdk::memory::MemoryLease;

use crate::NAME;
use crate::lex::{Lexer, Token, is_delimiter, is_space, unescape_name};

/// Largest inflated size of all cross-reference streams together; every save adds one.
/// Three bytes are the least an entry takes, and the table then holds about 40 for it. A
/// million objects, far past real files, take 5 to 8 MiB.
const MAX_XREF_BYTES: usize = 32 * 1024 * 1024;

/// Largest inflated size of one cross-reference stream.
const MAX_XREF_STREAM_BYTES: usize = 8 * 1024 * 1024;

/// Longest dictionary of a cross-reference stream that is measured. It lists the ranges of
/// objects a save changed.
const MAX_XREF_DICT: usize = 64 * 1024;

/// Once this many cross-reference streams could not be measured, the others are not
/// either: it bounds the time spent looking.
const MAX_UNMEASURED: usize = 1024;

/// How many times the decoded-size limit may be parsed and thrown away (annotations,
/// document structure) before the file is refused: it bounds time, not memory.
const MAX_DISCARDED: u64 = 8;

/// Two names are disguised in the file before loading, by same-length ones no PDF uses.
///
/// Without `/First` the loader cannot expand an object stream, which it otherwise does
/// outside the filter to look up an indirect `/Length`. With `/Encrypt` it takes another
/// path, which has no filter at all.
const DISGUISED: [(&[u8], &[u8]); 2] = [(b"/First", b"/F\x7frst"), (b"/Encrypt", b"/Encr\x7fpt")];

/// Type given to an object stream while the document loads.
const HELD_OBJECT_STREAM: &[u8] = b"HeldObjStm";

pub(crate) fn pdf_error(e: impl std::fmt::Display) -> PluginError {
    PluginError::NonRetryable(format!("failed to parse PDF: {e}"))
}

/// What is counted while loading.
struct Tally {
    budget: DecodeBudget,
    /// Size of every object parsed, kept or not.
    parsed: u64,
    max_parsed: u64,
}

impl Tally {
    /// Decide whether an object is needed to extract text, strip what is not, and count
    /// what stays.
    fn admit(&mut self, object: &mut Object) -> Result<bool, PluginError> {
        self.parsed = self.parsed.saturating_add(object_size(object));
        if self.parsed > self.max_parsed {
            return Err(PluginError::InvalidInput(format!(
                "{NAME}: the PDF describes far more objects than it has text for (over {} MiB \
                 once parsed, several times PARSER_MAX_DECODED_MB); nothing was indexed. Save \
                 it again without annotations and tags, or split it",
                self.max_parsed / (1024 * 1024)
            )));
        }
        if is_irrelevant(object) {
            return Ok(false);
        }
        if let Object::Stream(stream) = object {
            if is_picture(stream) {
                stream.content = Vec::new();
                stream.start_position = None;
            }
            if stream.dict.has_type(b"ObjStm") {
                stream
                    .dict
                    .set("Type", Object::Name(HELD_OBJECT_STREAM.to_vec()));
            }
            reveal(&mut stream.content);
        }
        reveal_names(object);
        self.budget.add_bytes(object_size(object))?;
        Ok(true)
    }
}

/// Objects that hold no page text, and are most of the objects of an annotated or tagged
/// file.
fn is_irrelevant(object: &Object) -> bool {
    let dict = match object {
        Object::Dictionary(dict) => dict,
        Object::Stream(stream) => &stream.dict,
        _ => return false,
    };
    match dict.get_type() {
        Ok(kind) => matches!(
            kind,
            b"StructElem"
                | b"StructTreeRoot"
                | b"Annot"
                | b"Outlines"
                | b"Metadata"
                | b"EmbeddedFile"
                | b"Filespec"
                | b"XRef"
        ),
        // `/Type` is optional in a structure element.
        Err(_) => dict.has(b"S") && dict.has(b"P") && dict.has(b"K"),
    }
}

pub(crate) fn is_picture(stream: &Stream) -> bool {
    matches!(stream.dict.get(b"Subtype"), Ok(Object::Name(name)) if name == b"Image")
}

/// Estimated memory of a parsed object.
fn object_size(object: &Object) -> u64 {
    /// Hash, index slot and allocation of one dictionary entry.
    const ENTRY: usize = 64;
    fn dict_size(dict: &Dictionary) -> u64 {
        dict.iter()
            .map(|(key, value)| (ENTRY + key.len()) as u64 + object_size(value))
            .sum()
    }
    let heap = match object {
        Object::Name(bytes) | Object::String(bytes, _) => bytes.len() as u64,
        Object::Array(items) => items.iter().map(object_size).sum(),
        Object::Dictionary(dict) => dict_size(dict),
        Object::Stream(stream) => dict_size(&stream.dict) + stream.content.len() as u64,
        _ => 0,
    };
    size_of::<Object>() as u64 + heap
}

/// Most memory parsing `data` can take: every token becomes an object at worst, in
/// vectors that double as they grow.
fn parse_cost(data: &[u8]) -> u64 {
    token_starts(data) * 2 * size_of::<Object>() as u64
}

/// Upper bound of the objects in `data`, whatever offset it is read from: strings are not
/// recognised, because the parser may start in the middle of what looks like one.
fn token_starts(data: &[u8]) -> u64 {
    let mut previous = b' ';
    let mut count = 0;
    for &b in data {
        let starts = matches!(b, b'(' | b'<' | b'[' | b'/' | b'+' | b'-' | b'.')
            || (!is_space(b) && !is_delimiter(b) && (is_space(previous) || is_delimiter(previous)))
            // `truefalsenull` is three objects.
            || (matches!(b, b't' | b'f' | b'n') && previous.is_ascii_alphabetic());
        count += u64::from(starts);
        previous = b;
    }
    count
}

fn find(data: &[u8], needle: &[u8]) -> Option<usize> {
    let first = *needle.first()?;
    let mut from = 0;
    while let Some(at) = data.get(from..)?.iter().position(|b| *b == first) {
        if data[from + at..].starts_with(needle) {
            return Some(from + at);
        }
        from += at + 1;
    }
    None
}

/// Whether what comes before an `obj` ends like the start of an object header (`5 0 `).
/// A comment may stand there too; its line is not read, so this can say yes too often.
fn is_object_header(before: &[u8]) -> bool {
    let end = before
        .iter()
        .rposition(|b| !is_space(*b))
        .map_or(0, |last| last + 1);
    let (text, spaces) = before.split_at(end);
    text.last().is_some_and(u8::is_ascii_digit)
        || spaces.iter().any(|b| matches!(b, b'\r' | b'\n'))
            && text
                .rsplit(|b| matches!(b, b'\r' | b'\n'))
                .next()
                .is_some_and(|line| line.contains(&b'%'))
}

/// The most memory parsing the object `data` starts with can take, and how far that reads.
/// Like the parser, it gives up at a word no object starts with.
fn object_cost(data: &[u8]) -> (u64, usize) {
    const TOKEN: u64 = 2 * size_of::<Object>() as u64;
    let mut lexer = Lexer::new(data);
    let mut nesting = 0usize;
    let mut cost = 0u64;
    loop {
        let from = lexer.pos();
        let Some(token) = lexer.next() else {
            return (cost, data.len());
        };
        let read = &data[from..lexer.pos()];
        cost += match token {
            // With what the lexer stepped over, which the parser may understand.
            Token::Literal(string) | Token::Hex(string) => {
                parse_cost(&read[..read.len() - string.len()]) + TOKEN + 2 * string.len() as u64
            }
            _ => parse_cost(read),
        };
        match token {
            Token::ArrayOpen | Token::DictOpen => nesting += 1,
            Token::ArrayClose | Token::DictClose => nesting = nesting.saturating_sub(1),
            // `1 0 R`, and `truefalse` is two objects.
            Token::Word(word) if !matches!(word[0], b'R' | b't' | b'f' | b'n') => nesting = 0,
            _ => {}
        }
        if nesting == 0 {
            return (cost, lexer.pos());
        }
    }
}

/// Refuse a file one of whose plain objects would alone take more memory than a step may
/// use: the filter only sees an object once it is parsed.
///
/// The cross-reference table can send the parser anywhere, so every object header counts,
/// and every trailer, whether it stands in a string, a comment, the data of a stream (an
/// attached PDF that is not compressed has many) or between objects. The tables themselves
/// stay in memory, and are counted for good.
fn check_plain_objects(raw: &[u8], budget: &mut DecodeBudget) -> Result<(), PluginError> {
    /// Memory of a table by the byte it is written in: 60 for an entry of 20.
    const TABLE_FACTOR: u64 = 3;
    let mut from = 0;
    while let Some(at) = find(&raw[from..], b"xref") {
        from += at + 4;
        let len = raw[from..]
            .iter()
            .position(|b| !(b.is_ascii_digit() || is_space(*b) || matches!(b, b'n' | b'f')))
            .unwrap_or(raw.len() - from);
        budget.add_bytes(TABLE_FACTOR * len as u64)?;
        from += len;
    }

    /// How many times the file may be read over by objects that start inside others.
    const MAX_OVERLAP: usize = 8;
    let mut left = raw.len().saturating_mul(MAX_OVERLAP);
    for keyword in [&b"obj"[..], b"trailer"] {
        let mut from = 0;
        while let Some(at) = find(&raw[from..], keyword) {
            let start = from + at + keyword.len();
            let before = &raw[..from + at];
            from = start;
            if keyword == b"obj" && !is_object_header(before) {
                continue;
            }
            let (cost, len) = object_cost(&raw[start..]);
            budget.check_bytes(cost)?;
            left = left
                .checked_sub(len)
                .ok_or_else(|| pdf_error("its objects start inside each other"))?;
        }
    }
    Ok(())
}

/// Whether what follows a `/W` is the three field widths of a cross-reference stream, and
/// not the character widths of a font, which hold arrays.
fn is_field_widths(data: &[u8]) -> bool {
    let mut tokens = Lexer::new(&data[..data.len().min(256)]);
    tokens.next() == Some(Token::ArrayOpen)
        && tokens
            .take(8)
            .take_while(|token| *token != Token::ArrayClose)
            .all(|token| matches!(token, Token::Number(_)))
}

fn xref_too_large() -> PluginError {
    PluginError::InvalidInput(format!(
        "{NAME}: the cross-reference tables of the PDF, one per save, are too large (at most \
         {} MiB together and {} MiB each); nothing was indexed. Save the file as a new one \
         (\"Save as\"), which writes a single table",
        MAX_XREF_BYTES / (1024 * 1024),
        MAX_XREF_STREAM_BYTES / (1024 * 1024),
    ))
}

/// The content of a cross-reference stream.
enum XrefContent {
    /// Where it starts.
    Deflated(usize),
    /// How long it is.
    Stored(usize),
}

/// The content of the cross-reference stream whose dictionary has its field widths at
/// `raw[at..]`. `None` unless it is written the plain way, deflated once at most: the
/// loader must not be able to read anything else than what is measured here.
fn xref_content(raw: &[u8], at: usize) -> Option<XrefContent> {
    let floor = at.saturating_sub(MAX_XREF_DICT);
    let before = raw[floor..at].windows(3).rposition(|w| w == b"obj")?;
    let start = floor + before + b"obj".len();
    // `obj` follows two numbers alone on their line, so it is not part of something else.
    let line = raw[floor..start - 3]
        .iter()
        .rposition(|b| matches!(b, b'\r' | b'\n'))?;
    let mut numbers = Lexer::new(&raw[floor + line..start - 3]);
    let two = (numbers.next(), numbers.next(), numbers.next());
    if !matches!(two, (Some(Token::Number(_)), Some(Token::Number(_)), None)) {
        return None;
    }
    let mut tokens = Lexer::new(&raw[start..raw.len().min(at + MAX_XREF_DICT)]);
    let (mut depth, mut widths, mut filters, mut deflate) = (0usize, 0, 0, 0);
    let mut length = None;
    loop {
        match tokens.next()? {
            Token::DictOpen => depth += 1,
            Token::DictClose => depth = depth.checked_sub(1)?,
            Token::Name(b"W") => widths += 1,
            Token::Name(b"Filter") => filters += 1,
            Token::Name(b"FlateDecode") => deflate += 1,
            Token::Name(b"Length") => {
                let mut value = tokens.clone();
                length = match (value.next()?, value.next()?) {
                    // The length is in another object.
                    (_, Token::Number(_)) => None,
                    (Token::Number(n), _) => std::str::from_utf8(n).ok()?.parse::<usize>().ok(),
                    _ => None,
                }
            }
            Token::Name(name) if name.contains(&b'#') || name.ends_with(b"Decode") => return None,
            Token::Literal(_) => return None,
            _ => {}
        }
        if depth == 0 {
            break;
        }
    }
    let end = start + tokens.pos();
    if widths != 1
        || !matches!((filters, deflate), (0, 0) | (1, 1))
        || tokens.next() != Some(Token::Word(b"stream"))
        // A comment or half a string.
        || raw[start..end].iter().any(|b| matches!(b, b'%' | b'(' | b')'))
    {
        return None;
    }
    let content = start + tokens.pos();
    let line_end = [&b"\r\n"[..], b"\n", b"\r"]
        .into_iter()
        .find(|end| raw[content..].starts_with(end))?;
    let content = content + line_end.len();
    if filters == 1 {
        return Some(XrefContent::Deflated(content));
    }
    let length = length?;
    let after = raw.get(content.checked_add(length)?..)?;
    let after = &after[after.iter().take(2).take_while(|b| is_space(**b)).count()..];
    after
        .starts_with(b"endstream")
        .then_some(XrefContent::Stored(length))
}

/// How much `content` inflates to, up to `max`, and how much of it was read.
fn inflated_size(content: &[u8], max: usize) -> (usize, u64) {
    let mut decoder = ZlibDecoder::new(content);
    let mut buf = [0; 16 * 1024];
    let mut size = 0;
    while size < max {
        match decoder.read(&mut buf) {
            // The loader too keeps what comes before an error.
            Ok(0) | Err(_) => break,
            Ok(n) => size += n,
        }
    }
    (size, decoder.total_in())
}

/// The cross-reference streams of a file.
#[derive(Default)]
struct XrefStreams {
    /// How many were measured, their size once inflated, and what was read for it.
    measured: usize,
    bytes: usize,
    largest: usize,
    read: u64,
    unmeasured: usize,
}

impl XrefStreams {
    /// Count the one with its field widths at `raw[at..]`.
    fn add(&mut self, raw: &[u8], at: usize) -> Result<(), PluginError> {
        // Streams that overlap could otherwise be read many times.
        let look = self.unmeasured < MAX_UNMEASURED && self.read <= 2 * raw.len() as u64;
        let content = look.then(|| xref_content(raw, at)).flatten();
        let size = match content {
            Some(XrefContent::Deflated(start)) => {
                let (size, read) = inflated_size(&raw[start..], MAX_XREF_STREAM_BYTES + 1);
                self.read += read;
                size
            }
            Some(XrefContent::Stored(length)) => length,
            None => 0,
        };
        if size == 0 {
            self.unmeasured += 1;
            return Ok(());
        }
        self.measured += 1;
        self.bytes += size;
        self.largest = self.largest.max(size);
        if self.largest > MAX_XREF_STREAM_BYTES || self.bytes > MAX_XREF_BYTES {
            return Err(xref_too_large());
        }
        Ok(())
    }

    /// The most each may inflate to, so that all of them fit [`MAX_XREF_BYTES`].
    fn limit(&self) -> usize {
        let left = match self.unmeasured {
            0 => MAX_XREF_BYTES,
            n => (MAX_XREF_BYTES - self.bytes) / n,
        };
        let share = MAX_XREF_BYTES / (self.measured + self.unmeasured).max(1);
        left.max(share).min(MAX_XREF_STREAM_BYTES)
    }
}

/// Disguise [`DISGUISED`] names, refusing a file that spells them with escapes, and
/// return the most one cross-reference stream may inflate to.
pub(crate) fn prepare(raw: &mut [u8]) -> Result<usize, PluginError> {
    let ends = |raw: &[u8], at: usize| raw.get(at).is_none_or(|b| is_space(*b) || is_delimiter(*b));
    let mut xref = XrefStreams::default();
    let mut i = 0;
    while let Some(at) = raw[i..].iter().position(|b| *b == b'/') {
        let start = i + at;
        i = start + 1;
        for (name, disguise) in DISGUISED {
            if raw[start..].starts_with(name) && ends(raw, start + name.len()) {
                raw[start..start + name.len()].copy_from_slice(disguise);
            }
        }
        // The longest escaped spelling that matters is `/#45#6e#63#72#79#70#74`.
        let window = &raw[i..raw.len().min(i + 24)];
        let len = window
            .iter()
            .position(|b| is_space(*b) || is_delimiter(*b))
            .unwrap_or(window.len());
        let mut name = &window[..len];
        let unescaped;
        if name.contains(&b'#') {
            unescaped = unescape_name(name);
            name = &unescaped;
            if DISGUISED.iter().any(|(plain, _)| plain[1..] == *name) {
                return Err(pdf_error("a structural name is written with escapes"));
            }
        }
        if name == b"W" && is_field_widths(&raw[i + len..]) {
            xref.add(raw, start)?;
        }
    }
    Ok(xref.limit())
}

/// Undo [`prepare`] in the content of a stream.
fn reveal(content: &mut [u8]) {
    let mut from = 0;
    while let Some(at) = content[from..].iter().position(|b| *b == 0x7f) {
        let at = from + at;
        from = at + 1;
        for (name, disguise) in DISGUISED {
            let Some(offset) = disguise.iter().position(|b| *b == 0x7f) else {
                continue;
            };
            if at >= offset && content[at - offset..].starts_with(disguise) {
                content[at] = name[offset];
            }
        }
    }
}

/// Undo [`prepare`] in the names and the strings of an object: a font may be called `/First`.
fn reveal_names(object: &mut Object) {
    let dict = match object {
        Object::Name(name) => {
            for (plain, disguise) in DISGUISED {
                if *name == disguise[1..] {
                    *name = plain[1..].to_vec();
                }
            }
            return;
        }
        Object::String(string, _) => return reveal(string),
        Object::Array(items) => return items.iter_mut().for_each(reveal_names),
        Object::Dictionary(dict) => dict,
        Object::Stream(stream) => &mut stream.dict,
        _ => return,
    };
    for (plain, disguise) in DISGUISED {
        if let Some(value) = dict.remove(&disguise[1..]) {
            dict.set(&plain[1..], value);
        }
    }
    dict.iter_mut().for_each(|(_, value)| reveal_names(value));
}

thread_local! {
    /// The load in progress on this thread: the loader takes a plain function as filter.
    static LOAD: RefCell<Option<Tally>> = const { RefCell::new(None) };
}

/// Leaves the loader when a limit is passed.
struct Refused(PluginError);

fn filter(id: ObjectId, object: &mut Object) -> Option<(ObjectId, Object)> {
    let admitted = LOAD.with_borrow_mut(|load| match load {
        Some(tally) => tally.admit(object),
        None => Ok(false),
    });
    match admitted {
        Ok(true) => Some((id, Object::Null)),
        Ok(false) => None,
        // The filter cannot fail, and carrying on would parse the rest of a hostile file
        // only to drop it. This runs no panic hook.
        Err(e) => panic::resume_unwind(Box::new(Refused(e))),
    }
}

/// [`Document::load_mem_with_options`] with [`filter`] counting against `tally`.
fn load_plain(raw: &[u8], max_xref: usize, tally: Tally) -> Result<(Document, Tally), PluginError> {
    LOAD.set(Some(tally));
    let options = LoadOptions {
        filter: Some(filter),
        max_decompressed_size: Some(max_xref),
        ..LoadOptions::default()
    };
    let loaded = panic::catch_unwind(AssertUnwindSafe(|| {
        Document::load_mem_with_options(raw, options)
    }));
    let tally = LOAD.take();
    match (loaded, tally) {
        (Ok(Err(lopdf::Error::Decompress(DecompressError::MemoryLimitExceeded { .. }))), _) => {
            Err(xref_too_large())
        }
        (Ok(document), Some(tally)) => Ok((document.map_err(pdf_error)?, tally)),
        (Ok(_), None) => Err(pdf_error("the loader lost its limits")),
        (Err(panic), _) => match panic.downcast::<Refused>() {
            Ok(refused) => Err(refused.0),
            Err(panic) => panic::resume_unwind(panic),
        },
    }
}

/// Memory taken from the worker's pool until this is dropped.
pub(crate) struct Held {
    memory: MemoryLease,
    bytes: u64,
}

impl Held {
    pub(crate) fn new(memory: &MemoryLease) -> Self {
        Self {
            memory: memory.clone(),
            bytes: 0,
        }
    }

    /// Hold at least `bytes` in total.
    pub(crate) fn at_least(&mut self, bytes: u64) -> Result<(), PluginError> {
        /// So that a slow climb does not take the pool's lock every time.
        const STEP: u64 = 1024 * 1024;
        if bytes > self.bytes {
            let more = (bytes - self.bytes).max(STEP);
            self.memory.grow_blocking(more)?;
            self.bytes += more;
        }
        Ok(())
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.memory.shrink(self.bytes);
    }
}

/// Decode a stream through all its filters, or fail once any of them gives more than
/// `max` bytes. A stream that cannot be decoded comes back as it is written, as
/// `pdf-extract` reads it. The memory is held before it is used.
pub(crate) fn inflate(
    stream: &Stream,
    max: u64,
    memory: &MemoryLease,
) -> Result<(Vec<u8>, Held), PluginError> {
    const FIRST_TRY: usize = 256 * 1024;
    let max = usize::try_from(max).unwrap_or(usize::MAX);
    let mut held = Held::new(memory);
    let mut limit = FIRST_TRY
        .max(stream.content.len().saturating_mul(4))
        .min(max);
    loop {
        // The output, and the output of the filter before it.
        held.at_least(limit as u64 * 2)?;
        match stream.get_plain_content_with_limit(limit) {
            Ok(content) => return Ok((content, held)),
            Err(lopdf::Error::Decompress(DecompressError::MemoryLimitExceeded { .. })) => {
                if limit >= max {
                    return Err(PluginError::InvalidInput(format!(
                        "{NAME}: a stream of the PDF inflates past the {} MiB this worker \
                         decodes in one step (PARSER_MAX_DECODED_MB); nothing was indexed. \
                         Split the file, or ask the operator to raise the limit",
                        max.div_ceil(1024 * 1024)
                    )));
                }
                limit = limit.saturating_mul(4).min(max);
            }
            Err(_) => return Ok((stream.content.clone(), held)),
        }
    }
}

/// Parse the one object `text` starts with.
fn parse_object(text: &[u8]) -> Option<Object> {
    let header = b"0 0 ";
    let stream = Stream::new(
        dictionary! { "Type" => "ObjStm", "N" => 1, "First" => header.len() as i64 },
        [header, text].concat(),
    );
    ObjectStream::new(&stream)
        .ok()?
        .objects
        .pop_first()
        .map(|(_, object)| object)
}

/// Add the objects of the object streams the filter held back. An object the file also
/// writes plainly keeps that version, and one the cross-reference table places in another
/// stream is stale.
fn expand_object_streams(
    document: &mut Document,
    tally: &mut Tally,
    limits: DecodeLimits,
    memory: &MemoryLease,
) -> Result<(), PluginError> {
    let held: Vec<ObjectId> = document
        .objects
        .iter()
        .filter(|(_, object)| {
            matches!(object, Object::Stream(stream) if stream.dict.has_type(HELD_OBJECT_STREAM))
        })
        .map(|(id, _)| *id)
        .collect();
    for id in held {
        let Some(Object::Stream(mut stream)) = document.objects.remove(&id) else {
            continue;
        };
        let Some(first) = stream
            .dict
            .get(b"First")
            .ok()
            .and_then(|first| document.dereference(first).ok())
            .and_then(|(_, first)| first.as_i64().ok())
            .and_then(|first| usize::try_from(first).ok())
        else {
            continue;
        };
        stream.dict.remove(b"Type");
        let max = limits
            .max_decoded_bytes
            .saturating_sub(tally.budget.bytes());
        let (content, _held) = inflate(&stream, max, memory)?;
        drop(stream);
        let Some((header, body)) = content.split_at_checked(first) else {
            continue;
        };
        let mut numbers = Lexer::new(header).filter_map(|token| match token {
            Token::Number(digits) => std::str::from_utf8(digits).ok()?.parse::<u32>().ok(),
            _ => None,
        });
        let mut members = Vec::new();
        let mut members_held = Held::new(memory);
        while let (Some(number), Some(offset)) = (numbers.next(), numbers.next()) {
            if members.len() == members.capacity() {
                members_held.at_least(members.len() as u64 * 32)?;
            }
            members.push((offset as usize, number));
        }
        members.sort_unstable();
        let mut next = 0;
        for &(offset, number) in &members {
            let member = (number, 0);
            let stale = match document.reference_table.entries.get(&number) {
                Some(XrefEntry::Compressed { container, .. }) => *container != id.0,
                Some(XrefEntry::Free | XrefEntry::UnusableFree) => true,
                Some(XrefEntry::Normal { .. }) | None => false,
            };
            if stale || document.objects.contains_key(&member) {
                continue;
            }
            while members.get(next).is_some_and(|(start, _)| *start <= offset) {
                next += 1;
            }
            let end = members.get(next).map_or(body.len(), |(start, _)| *start);
            let Some(text) = body.get(offset..end.min(body.len())) else {
                continue;
            };
            let cost = parse_cost(text) + text.len() as u64;
            tally.budget.check_bytes(cost)?;
            // Members may share their text, which is read again for each.
            tally.parsed = tally.parsed.saturating_add(text.len() as u64);
            let mut parsing = Held::new(memory);
            if cost > 64 * 1024 {
                parsing.at_least(cost)?;
            }
            if let Some(mut object) = parse_object(text)
                && tally.admit(&mut object)?
            {
                document.objects.insert(member, object);
            }
        }
    }
    Ok(())
}

/// Read the streams whose length was in an object stream, and so unknown to the loader.
fn read_late_streams(
    raw: &[u8],
    document: &mut Document,
    budget: &mut DecodeBudget,
) -> Result<(), PluginError> {
    let late: Vec<(ObjectId, usize, usize)> = document
        .objects
        .iter()
        .filter_map(|(id, object)| {
            let stream = object.as_stream().ok()?;
            if !stream.content.is_empty() || is_picture(stream) {
                return None;
            }
            let (_, length) = document
                .dereference(stream.dict.get(b"Length").ok()?)
                .ok()?;
            let length = usize::try_from(length.as_i64().ok()?).ok()?;
            Some((*id, stream.start_position?, length))
        })
        .collect();
    for (id, start, length) in late {
        let Some(bytes) = start
            .checked_add(length)
            .and_then(|end| raw.get(start..end))
        else {
            continue;
        };
        budget.add_bytes(length as u64)?;
        let mut content = bytes.to_vec();
        reveal(&mut content);
        // Only the filters matter to the decryption, and the strings of the dictionary
        // are already decrypted.
        let mut encrypted = Dictionary::new();
        let Some(Object::Stream(stream)) = document.objects.get(&id) else {
            continue;
        };
        for key in [&b"Type"[..], b"Filter", b"DecodeParms"] {
            if let Ok(value) = stream.dict.get(key) {
                encrypted.set(key, value.clone());
            }
        }
        let mut read = Object::Stream(Stream::new(encrypted, content));
        if let Some(state) = &document.encryption_state {
            // What cannot be decrypted is left as it is, like every other object.
            let _ = lopdf::encryption::decrypt_object(state, id, &mut read);
        }
        if let (Object::Stream(read), Some(Object::Stream(stream))) =
            (read, document.objects.get_mut(&id))
        {
            stream.content = read.content;
        }
    }
    Ok(())
}

/// Load `raw`, decrypted with the empty password when it is encrypted. The objects kept
/// are counted on `budget`, which is given back for the pages.
pub(crate) fn load(
    mut raw: Vec<u8>,
    limits: DecodeLimits,
    mut budget: DecodeBudget,
    memory: &MemoryLease,
) -> Result<(Document, DecodeBudget), PluginError> {
    // The loader does the same, and stream positions count from there.
    if let Some(start) = find(&raw, b"%PDF-") {
        raw.drain(..start);
    }
    let max_xref = prepare(&mut raw)?;
    check_plain_objects(&raw, &mut budget)?;
    let tally = Tally {
        budget,
        parsed: 0,
        max_parsed: limits.max_decoded_bytes.saturating_mul(MAX_DISCARDED),
    };
    let (mut document, mut tally) = load_plain(&raw, max_xref, tally)?;
    if let Some(encryption) = document.trailer.remove(&DISGUISED[1].1[1..]) {
        document.trailer.set("Encrypt", encryption);
        // Decrypting a stream writes its length, and these are not read yet.
        let unread: Vec<(ObjectId, Object)> = document
            .objects
            .iter()
            .filter_map(|(id, object)| {
                let stream = object.as_stream().ok()?;
                let length = stream.dict.get(b"Length").ok()?;
                stream.content.is_empty().then(|| (*id, length.clone()))
            })
            .collect();
        let decrypted = document.decrypt("");
        // Once the password is accepted, an object that cannot be decrypted is only
        // unreadable itself.
        if let (Err(e), None) = (decrypted, &document.encryption_state) {
            return Err(pdf_error(e));
        }
        for (id, length) in unread {
            if let Some(Object::Stream(stream)) = document.objects.get_mut(&id) {
                stream.dict.set("Length", length);
            }
        }
    }
    expand_object_streams(&mut document, &mut tally, limits, memory)?;
    read_late_streams(&raw, &mut document, &mut tally.budget)?;
    Ok((document, tally.budget))
}
