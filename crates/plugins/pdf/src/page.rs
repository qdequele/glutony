//! Render one page through `pdf-extract`, which only ever sees a copy of the page with
//! what decides its text.
//!
//! `pdf-extract` decodes a whole content stream into operations (`q\n`, 2 bytes, becomes
//! an operation and a copy of the graphics state: 500 times its size, before counting
//! that `q\n` a million times deflates to 2 KB), and calls itself for every form a
//! content stream draws, without noticing a form that draws itself. The copy is made of
//! plain streams, with the painting left out, and its cost is counted as it is written.

use std::cell::RefCell;
use std::collections::HashMap;

use lopdf::{Dictionary, Document, Object, ObjectId, Stream};
use meili_ingest_plugin_sdk::PluginError;
use meili_ingest_plugin_sdk::limits::{DecodeBudget, DecodeLimits};
use meili_ingest_plugin_sdk::memory::MemoryLease;
use pdf_extract as out;

use crate::lex::{Lexer, Token, unescape_name};
use crate::load::{Held, inflate, is_picture, pdf_error};
use crate::{NAME, font};

/// How deep forms may nest: `pdf-extract` recurses once per level. Artwork placed in
/// artwork reaches 5 or 6 levels.
const MAX_FORM_NESTING: usize = 24;

/// Levels of the page tree searched for an inherited attribute.
const MAX_PAGE_TREE_DEPTH: usize = 256;

/// Memory of one decoded operation, in a vector that doubles as it grows, with its name.
const OPERATION_BYTES: u64 = 2 * size_of::<out::content::Operation>() as u64 + 16;

const OPERAND_BYTES: u64 = size_of::<out::Object>() as u64;

/// Memory of one saved graphics state, in a vector that doubles as it grows.
const STATE_BYTES: u64 = 2 * 512;

/// A form copied for this page.
struct Form {
    name: String,
    /// What drawing it once costs.
    cost: u64,
}

/// The copy of one page, and what rendering it will cost.
pub(crate) struct PageBuilder<'a> {
    document: &'a Document,
    budget: &'a RefCell<DecodeBudget>,
    limits: DecodeLimits,
    memory: MemoryLease,
    held: Held,
    cost: u64,
    /// Names given to the fonts, by the address of their dictionary: one form can call
    /// `F1` a font that is not the `F1` of the page.
    fonts: HashMap<usize, String>,
    /// By the address of their stream and of the resources they inherit.
    forms: HashMap<(usize, usize), Form>,
    /// Forms being copied, outermost first.
    drawing: Vec<usize>,
    font_dict: out::Dictionary,
    form_dict: out::Dictionary,
}

fn address<T>(value: &T) -> usize {
    std::ptr::from_ref(value) as usize
}

impl<'a> PageBuilder<'a> {
    pub(crate) fn new(
        document: &'a Document,
        budget: &'a RefCell<DecodeBudget>,
        limits: DecodeLimits,
        memory: &MemoryLease,
    ) -> Self {
        Self {
            document,
            budget,
            limits,
            memory: memory.clone(),
            held: Held::new(memory),
            cost: 0,
            fonts: HashMap::new(),
            forms: HashMap::new(),
            drawing: Vec::new(),
            font_dict: out::Dictionary::new(),
            form_dict: out::Dictionary::new(),
        }
    }

    /// Count `bytes` more for this page, and hold them until it is rendered.
    pub(crate) fn charge(&mut self, bytes: u64) -> Result<(), PluginError> {
        self.cost = self.cost.saturating_add(bytes);
        self.budget.borrow().check_bytes(self.cost)?;
        self.held.at_least(self.cost)
    }

    pub(crate) fn inflate(&mut self, stream: &Stream) -> Result<(Vec<u8>, Held), PluginError> {
        let used = self.budget.borrow().bytes().saturating_add(self.cost);
        let left = self.limits.max_decoded_bytes.saturating_sub(used).max(1);
        let (content, held) = inflate(stream, left, &self.memory)?;
        // It is freed once copied, but counting it bounds the work of a page too.
        self.charge(content.len() as u64)?;
        Ok((content, held))
    }

    pub(crate) fn resolve<'o>(&self, object: &'o Object) -> Option<&'o Object>
    where
        'a: 'o,
    {
        match self.document.dereference(object).ok()?.1 {
            Object::Null => None,
            object => Some(object),
        }
    }

    pub(crate) fn get<'o>(&self, dict: &'o Dictionary, key: &str) -> Option<&'o Object>
    where
        'a: 'o,
    {
        self.resolve(dict.get(key.as_bytes()).ok()?)
    }

    pub(crate) fn name(&self, dict: &Dictionary, key: &str) -> Option<Vec<u8>> {
        Some(self.get(dict, key)?.as_name().ok()?.to_vec())
    }

    /// The object `resources` calls `name` in its `kind` dictionary.
    fn resource(
        &self,
        resources: Option<&'a Dictionary>,
        kind: &str,
        name: &[u8],
    ) -> Option<&'a Object> {
        let dict = self.get(resources?, kind)?.as_dict().ok()?;
        self.resolve(dict.get(name).ok()?)
    }

    /// The name of a copy of the font.
    fn font(&mut self, font: &'a Dictionary) -> Result<String, PluginError> {
        if let Some(name) = self.fonts.get(&address(font)) {
            return Ok(name.clone());
        }
        let name = format!("F{}", self.fonts.len());
        let rebuilt = font::rebuild(self, font)?;
        self.charge(1024)?;
        self.font_dict.set(name.as_str(), rebuilt);
        self.fonts.insert(address(font), name.clone());
        Ok(name)
    }

    /// The name of a copy of the form, whose cost is counted for one more use.
    fn form(
        &mut self,
        form: &'a Stream,
        resources: Option<&'a Dictionary>,
    ) -> Result<String, PluginError> {
        let own = self
            .get(&form.dict, "Resources")
            .and_then(|own| own.as_dict().ok());
        let resources = own.or(resources);
        let key = (address(form), resources.map_or(0, address));
        if self.drawing.contains(&key.0) {
            return Err(PluginError::InvalidInput(format!(
                "{NAME}: a form of the PDF draws itself; nothing was indexed. Save the PDF \
                 again with another program"
            )));
        }
        if self.drawing.len() >= MAX_FORM_NESTING {
            return Err(PluginError::InvalidInput(format!(
                "{NAME}: the PDF nests forms more than {MAX_FORM_NESTING} levels deep, the \
                 most this extractor reads; nothing was indexed. Flatten the PDF and send it \
                 again"
            )));
        }
        if let Some(known) = self.forms.get(&key) {
            let (name, cost) = (known.name.clone(), known.cost);
            self.charge(cost)?;
            return Ok(name);
        }
        let before = self.cost;
        self.drawing.push(key.0);
        let content = {
            let (content, _held) = self.inflate(form)?;
            self.content(&content, resources)?
        };
        self.drawing.pop();
        let name = format!("X{}", self.forms.len());
        self.charge(256)?;
        self.form_dict.set(
            name.as_str(),
            out::Object::Stream(out::Stream::new(out::Dictionary::new(), content)),
        );
        let cost = self.cost - before;
        self.forms.insert(
            key,
            Form {
                name: name.clone(),
                cost,
            },
        );
        Ok(name)
    }

    /// Copy the operators of a content stream that decide its text.
    fn content(
        &mut self,
        content: &[u8],
        resources: Option<&'a Dictionary>,
    ) -> Result<Vec<u8>, PluginError> {
        /// The most operands any kept operator takes.
        const MAX_OPERANDS: usize = 6;
        #[derive(Clone, Copy)]
        enum Operand<'c> {
            Number(&'c [u8]),
            String(&'c [u8]),
            Name(&'c [u8]),
            /// In `array`.
            Array,
            Other,
        }
        let mut copy = Vec::new();
        let mut operands: Vec<Operand> = Vec::with_capacity(2 * MAX_OPERANDS);
        // The strings and numbers of the last array.
        let mut array: Vec<u8> = Vec::new();
        let mut array_items = 0u64;
        // Brackets of any kind; only the items of an outermost array are kept.
        let mut nesting = 0usize;
        let mut in_array = false;
        let (mut saved, mut most_saved) = (0u64, 0u64);
        let mut lexer = Lexer::new(content);
        while let Some(token) = lexer.next() {
            if operands.len() == 2 * MAX_OPERANDS {
                operands.drain(..MAX_OPERANDS);
            }
            match token {
                Token::ArrayOpen | Token::DictOpen => {
                    if nesting == 0 {
                        in_array = token == Token::ArrayOpen;
                        array.clear();
                        array_items = 0;
                    }
                    nesting += 1;
                }
                Token::ArrayClose | Token::DictClose => {
                    if nesting == 1 {
                        operands.push(if in_array {
                            Operand::Array
                        } else {
                            Operand::Other
                        });
                    }
                    nesting = nesting.saturating_sub(1);
                }
                Token::Number(raw) | Token::Literal(raw) | Token::Hex(raw) if nesting > 0 => {
                    if nesting == 1 && in_array {
                        array.push(b' ');
                        array.extend_from_slice(raw);
                        array_items += 1;
                    }
                }
                Token::Number(raw) => operands.push(Operand::Number(raw)),
                Token::Literal(raw) | Token::Hex(raw) => operands.push(Operand::String(raw)),
                Token::Name(raw) if nesting == 0 => operands.push(Operand::Name(raw)),
                Token::Word(b"true" | b"false" | b"null") if nesting == 0 => {
                    operands.push(Operand::Other);
                }
                Token::Word(b"BI") if nesting == 0 => {
                    skip_inline_image(&mut lexer, content);
                    operands.clear();
                }
                Token::Word(operator) if nesting == 0 => {
                    let start = copy.len();
                    let arity = match operator {
                        b"BT" | b"ET" | b"T*" | b"q" | b"Q" => 0,
                        b"Tc" | b"Tw" | b"Tz" | b"TL" | b"Ts" | b"Tj" | b"TJ" | b"Do" => 1,
                        b"Td" | b"TD" | b"Tf" => 2,
                        b"cm" | b"Tm" => 6,
                        // Painting.
                        _ => {
                            operands.clear();
                            continue;
                        }
                    };
                    let Some(used) = operands.len().checked_sub(arity) else {
                        operands.clear();
                        continue;
                    };
                    let mut cost = OPERATION_BYTES + OPERAND_BYTES * 2 * arity.max(2) as u64;
                    match (operator, &operands[used..]) {
                        (b"Tj", [Operand::String(raw)]) => copy.extend_from_slice(raw),
                        (b"TJ", [Operand::Array]) => {
                            copy.push(b'[');
                            copy.extend_from_slice(&array);
                            copy.push(b']');
                            cost += array_items * 2 * OPERAND_BYTES;
                        }
                        (b"Tf", [Operand::Name(raw), Operand::Number(size)]) => {
                            let font = self
                                .resource(resources, "Font", &unescape_name(raw))
                                .and_then(|font| font.as_dict().ok());
                            // An unknown font fails in the renderer, like before.
                            let name = match font {
                                Some(font) => self.font(font)?,
                                None => "Unknown".to_owned(),
                            };
                            copy.push(b'/');
                            copy.extend_from_slice(name.as_bytes());
                            copy.push(b' ');
                            copy.extend_from_slice(size);
                        }
                        (b"Do", [Operand::Name(raw)]) => {
                            let form = self
                                .resource(resources, "XObject", &unescape_name(raw))
                                .and_then(|form| form.as_stream().ok())
                                .filter(|form| !is_picture(form));
                            if let Some(form) = form {
                                let name = self.form(form, resources)?;
                                copy.push(b'/');
                                copy.extend_from_slice(name.as_bytes());
                            }
                        }
                        (_, numbers) => {
                            for number in numbers {
                                if let Operand::Number(raw) = number {
                                    copy.extend_from_slice(raw);
                                    copy.push(b' ');
                                } else {
                                    copy.truncate(start);
                                    break;
                                }
                            }
                        }
                    }
                    operands.clear();
                    if copy.len() == start && arity > 0 {
                        continue;
                    }
                    match operator {
                        b"q" => {
                            saved += 1;
                            if saved > most_saved {
                                most_saved = saved;
                                cost += STATE_BYTES;
                            }
                        }
                        b"Q" => saved = saved.saturating_sub(1),
                        _ => {}
                    }
                    copy.push(b' ');
                    copy.extend_from_slice(operator);
                    copy.push(b'\n');
                    // The renderer copies the stream before it decodes it.
                    self.charge(cost + 2 * (copy.len() - start) as u64)?;
                }
                Token::Name(_) | Token::Word(_) => {}
            }
        }
        Ok(copy)
    }

    /// Copy page `id` as the only page of a document `pdf-extract` can render.
    fn page(mut self, id: ObjectId, number: usize) -> Result<(out::Document, Held), PluginError> {
        let page = self.document.get_dictionary(id).map_err(pdf_error)?;
        let resources = self
            .inherited(page, "Resources")
            .and_then(|resources| resources.as_dict().ok());
        let media_box = self
            .inherited(page, "MediaBox")
            .and_then(|media_box| media_box.as_array().ok())
            .map(|corners| {
                corners
                    .iter()
                    .filter_map(|corner| match self.resolve(corner)? {
                        Object::Integer(value) => Some(out::Object::Integer(*value)),
                        Object::Real(value) => Some(out::Object::Real(*value)),
                        _ => None,
                    })
                    .take(4)
                    .collect::<Vec<_>>()
            })
            .filter(|corners| corners.len() == 4)
            .ok_or_else(|| pdf_error(format!("page {number} has no usable MediaBox")))?;

        let mut content = Vec::new();
        let mut content_held = Held::new(&self.memory);
        for part in self.document.get_page_contents(id) {
            let Ok(part) = self.document.get_object(part).and_then(Object::as_stream) else {
                continue;
            };
            let (part, _held) = self.inflate(part)?;
            content_held.at_least(2 * (content.len() + part.len()) as u64)?;
            content.extend_from_slice(&part);
            content.push(b'\n');
        }
        let copy = self.content(&content, resources)?;
        drop((content, content_held));

        let mut document = out::Document::with_version("1.7");
        let reference = |number| out::Object::Reference((number, 0));
        let dict = |entries: Vec<(&str, out::Object)>| {
            let mut dict = out::Dictionary::new();
            for (key, value) in entries {
                dict.set(key, value);
            }
            out::Object::Dictionary(dict)
        };
        let name = |name: &str| out::Object::Name(name.as_bytes().to_vec());
        let objects = [
            dict(vec![("Type", name("Catalog")), ("Pages", reference(2))]),
            dict(vec![
                ("Type", name("Pages")),
                ("Count", out::Object::Integer(1)),
                ("Kids", out::Object::Array(vec![reference(3)])),
            ]),
            dict(vec![
                ("Type", name("Page")),
                ("Parent", reference(2)),
                ("MediaBox", out::Object::Array(media_box)),
                ("Contents", reference(4)),
                (
                    "Resources",
                    dict(vec![
                        ("Font", out::Object::Dictionary(self.font_dict)),
                        ("XObject", out::Object::Dictionary(self.form_dict)),
                    ]),
                ),
            ]),
            out::Object::Stream(out::Stream::new(out::Dictionary::new(), copy)),
        ];
        for (number, object) in (1..).zip(objects) {
            document.objects.insert((number, 0), object);
        }
        document.trailer.set("Root", reference(1));
        Ok((document, self.held))
    }

    /// An attribute of a page, or of the closest node above it that has one.
    fn inherited(&self, page: &'a Dictionary, key: &str) -> Option<&'a Object> {
        let mut node = page;
        for _ in 0..MAX_PAGE_TREE_DEPTH {
            if let Some(found) = self.get(node, key) {
                return Some(found);
            }
            node = self.get(node, "Parent")?.as_dict().ok()?;
        }
        None
    }
}

/// Step over the data of an inline image, whose `BI` was just read.
fn skip_inline_image(lexer: &mut Lexer<'_>, content: &[u8]) {
    for token in lexer.by_ref() {
        match token {
            Token::Word(b"ID") => break,
            // Not an image after all.
            Token::Word(b"EI" | b"ET" | b"BT") => return,
            _ => {}
        }
    }
    let start = lexer.pos();
    let end = content[start..]
        .windows(4)
        .position(|w| crate::lex::is_space(w[0]) && w[1..3] == *b"EI" && crate::lex::is_space(w[3]))
        .map_or(content.len(), |at| start + at + 3);
    lexer.seek(end);
}

/// Where the text of the pages goes, counted as it comes.
pub(crate) struct Text<'a> {
    budget: &'a RefCell<DecodeBudget>,
    text: Vec<u8>,
    refused: Option<PluginError>,
}

impl<'a> Text<'a> {
    pub(crate) fn new(budget: &'a RefCell<DecodeBudget>) -> Self {
        Self {
            budget,
            text: Vec::new(),
            refused: None,
        }
    }

    /// What was written, or why it was cut short.
    pub(crate) fn finish(self) -> Result<String, PluginError> {
        match self.refused {
            Some(e) => Err(e),
            None => String::from_utf8(self.text).map_err(pdf_error),
        }
    }
}

impl std::io::Write for Text<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if let Err(e) = self.budget.borrow_mut().add_bytes(bytes.len() as u64) {
            self.refused = Some(e);
            return Err(std::io::Error::other("past the limit"));
        }
        self.text.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Render page `number` (`id` in `document`) into `output`.
pub(crate) fn render(
    builder: PageBuilder<'_>,
    id: ObjectId,
    number: usize,
    output: &mut dyn out::OutputDev,
) -> Result<(), PluginError> {
    let (copy, _held) = builder.page(id, number)?;
    out::output_doc_page(&copy, output, 1).map_err(pdf_error)
}
