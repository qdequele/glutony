//! Load a PDF without letting the loader decode anything unbounded.
//!
//! Cross-reference streams and object streams are compressed, and a PDF parser inflates
//! and parses all of them before it hands anything back. `lopdf` can bound each stream,
//! but not their sum, and not the objects parsed from them (`[1 1 1 1]` takes 50 times
//! its size). So the loader is only trusted with the objects written plainly in the file,
//! through a filter that counts them and holds object streams back; those are expanded
//! here, one object at a time, each counted before it is kept.

use std::cell::RefCell;
use std::panic::{self, AssertUnwindSafe};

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

/// Largest inflated size of all cross-reference streams together. Three bytes are the
/// least an entry takes, and the table then holds about 40 for it. A million objects, far
/// past real files, take 5 to 8 MiB.
const MAX_XREF_BYTES: usize = 32 * 1024 * 1024;

/// Largest inflated size of one cross-reference stream.
const MAX_XREF_STREAM_BYTES: usize = 8 * 1024 * 1024;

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

/// Whether `data` holds the header of an object (`5 0 obj`).
fn has_object_header(data: &[u8]) -> bool {
    let mut from = 0;
    while let Some(at) = find(&data[from..], b"obj") {
        let before = &data[..from + at];
        let trimmed = before.iter().rposition(|b| !is_space(*b));
        if trimmed.is_some_and(|last| before[last].is_ascii_digit()) {
            return true;
        }
        from += at + 3;
    }
    false
}

/// Refuse a file one of whose plain objects would alone take more memory than a step may
/// use: the filter only sees an object once it is parsed.
///
/// Objects are measured between their `endobj`s, stream bodies left out. The parser may
/// start anywhere, though, so once an object header shows up inside a string, a comment
/// or a stream, the boundaries mean nothing and the rest of the file counts as one object.
fn check_plain_objects(raw: &[u8], budget: &DecodeBudget) -> Result<(), PluginError> {
    let mut lexer = Lexer::new(raw);
    let mut start = 0;
    let mut cost = 0u64;
    let mut trusted = true;
    let mut after_dict = false;
    loop {
        let from = lexer.pos();
        let token = lexer.next();
        let to = lexer.pos();
        if trusted {
            let hidden = match token {
                Some(Token::Literal(string)) => has_object_header(string),
                _ => {
                    // Comments and what the lexer stepped over.
                    let skipped = &raw[from..to];
                    skipped.contains(&b'%') && has_object_header(skipped)
                        || token.is_none() && has_object_header(skipped)
                }
            };
            trusted = !hidden;
        }
        match token {
            None => {
                let cost = cost.saturating_add(parse_cost(&raw[start..]));
                return budget.check_bytes(cost);
            }
            Some(Token::Word(b"endobj")) if trusted => {
                budget.check_bytes(cost.saturating_add(parse_cost(&raw[start..to])))?;
                start = to;
                cost = 0;
            }
            Some(Token::Word(b"stream")) if after_dict && trusted => {
                let Some(len) = find(&raw[to..], b"endstream") else {
                    continue;
                };
                if has_object_header(&raw[to..to + len]) {
                    trusted = false;
                    continue;
                }
                cost = cost.saturating_add(parse_cost(&raw[start..to]));
                start = to + len;
                lexer.seek(start);
            }
            _ => {}
        }
        after_dict = token == Some(Token::DictClose);
    }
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

/// Disguise [`DISGUISED`] names, refusing a file that spells them with escapes, and
/// return the most one cross-reference stream may inflate to.
fn prepare(raw: &mut [u8]) -> Result<usize, PluginError> {
    let ends = |raw: &[u8], at: usize| raw.get(at).is_none_or(|b| is_space(*b) || is_delimiter(*b));
    let mut xref_streams = 0usize;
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
            xref_streams += 1;
        }
    }
    Ok(MAX_XREF_STREAM_BYTES.min(MAX_XREF_BYTES / xref_streams.max(1)))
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
        // The filter saw the disguised key.
        let first = stream
            .dict
            .get(&DISGUISED[0].1[1..])
            .or_else(|_| stream.dict.get(b"First"));
        let Some(first) = first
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
        for (index, &(offset, number)) in members.iter().enumerate() {
            let member = (number, 0);
            let stale = match document.reference_table.entries.get(&number) {
                Some(XrefEntry::Compressed { container, .. }) => *container != id.0,
                Some(XrefEntry::Free | XrefEntry::UnusableFree) => true,
                Some(XrefEntry::Normal { .. }) | None => false,
            };
            if stale || document.objects.contains_key(&member) {
                continue;
            }
            let end = members[index + 1..]
                .iter()
                .map(|(next, _)| *next)
                .find(|next| *next > offset)
                .unwrap_or(body.len());
            let Some(text) = body.get(offset..end.min(body.len())) else {
                continue;
            };
            let cost = parse_cost(text) + text.len() as u64;
            tally.budget.check_bytes(cost)?;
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
    budget: DecodeBudget,
    memory: &MemoryLease,
) -> Result<(Document, DecodeBudget), PluginError> {
    // The loader does the same, and stream positions count from there.
    if let Some(start) = find(&raw, b"%PDF-") {
        raw.drain(..start);
    }
    let max_xref = prepare(&mut raw)?;
    check_plain_objects(&raw, &budget)?;
    let tally = Tally {
        budget,
        parsed: 0,
        max_parsed: limits.max_decoded_bytes.saturating_mul(MAX_DISCARDED),
    };
    let (mut document, mut tally) = load_plain(&raw, max_xref, tally)?;
    if let Some(encryption) = document.trailer.remove(&DISGUISED[1].1[1..]) {
        document.trailer.set("Encrypt", encryption);
        let decrypted = document.decrypt("");
        // Once the password is accepted, an object that cannot be decrypted is only
        // unreadable itself.
        if let (Err(e), None) = (decrypted, &document.encryption_state) {
            return Err(pdf_error(e));
        }
    }
    expand_object_streams(&mut document, &mut tally, limits, memory)?;
    read_late_streams(&raw, &mut document, &mut tally.budget)?;
    Ok((document, tally.budget))
}
