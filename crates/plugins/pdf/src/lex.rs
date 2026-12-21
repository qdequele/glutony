//! A tokenizer for PDF syntax that never recurses and never allocates.
//!
//! It reads content streams, CMaps, the clear text of Type 1 fonts and, for size
//! estimates, whole files. What it cannot read it skips, one byte at a time.

/// How deep parentheses may nest inside a string. The PDF parsers refuse a string past
/// 100 levels; nothing real comes close.
const MAX_STRING_NESTING: usize = 50;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Token<'a> {
    /// A number, without repeated signs.
    Number(&'a [u8]),
    /// A literal string, parentheses included.
    Literal(&'a [u8]),
    /// A hexadecimal string, angle brackets included.
    Hex(&'a [u8]),
    /// A name, without its slash and still escaped.
    Name(&'a [u8]),
    /// An operator or keyword.
    Word(&'a [u8]),
    ArrayOpen,
    ArrayClose,
    DictOpen,
    DictClose,
}

#[derive(Debug, Clone)]
pub(crate) struct Lexer<'a> {
    data: &'a [u8],
    pos: usize,
}

pub(crate) fn is_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\r' | b'\n' | 0x0c | 0)
}

pub(crate) fn is_delimiter(b: u8) -> bool {
    matches!(
        b,
        b'(' | b')' | b'<' | b'>' | b'[' | b']' | b'{' | b'}' | b'/' | b'%'
    )
}

fn is_regular(b: u8) -> bool {
    !is_space(b) && !is_delimiter(b)
}

fn is_word(b: u8) -> bool {
    b.is_ascii_alphabetic() || matches!(b, b'*' | b'\'' | b'"')
}

impl<'a> Lexer<'a> {
    pub(crate) fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    pub(crate) fn pos(&self) -> usize {
        self.pos
    }

    pub(crate) fn seek(&mut self, pos: usize) {
        self.pos = pos;
    }

    fn peek(&self, ahead: usize) -> Option<u8> {
        self.data.get(self.pos + ahead).copied()
    }

    /// Take bytes while `keep` holds.
    fn take(&mut self, keep: impl Fn(u8) -> bool) -> &'a [u8] {
        let rest = &self.data[self.pos..];
        let len = rest.iter().position(|b| !keep(*b)).unwrap_or(rest.len());
        self.pos += len;
        &rest[..len]
    }

    /// Step over the string whose opening parenthesis is at the current position; `None`
    /// when it nests too deep or never ends.
    fn literal(&mut self) -> Option<Token<'a>> {
        let start = self.pos;
        let (mut depth, mut deepest) = (0usize, 0usize);
        while let Some(b) = self.peek(0) {
            self.pos += 1;
            match b {
                b'\\' => self.pos += 1,
                b'(' => {
                    depth += 1;
                    deepest = deepest.max(depth);
                }
                b')' => depth -= 1,
                _ => {}
            }
            if depth == 0 {
                return (deepest <= MAX_STRING_NESTING)
                    .then(|| Token::Literal(&self.data[start..self.pos]));
            }
        }
        self.pos = self.data.len();
        None
    }

    /// Step over the hexadecimal string at the current position, if it is one.
    fn hex(&mut self) -> Option<Token<'a>> {
        let start = self.pos;
        self.pos += 1;
        self.take(|b| b.is_ascii_hexdigit() || is_space(b));
        if self.peek(0) == Some(b'>') {
            self.pos += 1;
            return Some(Token::Hex(&self.data[start..self.pos]));
        }
        self.pos = start + 1;
        None
    }

    fn number(&mut self) -> Option<Token<'a>> {
        while matches!(
            (self.peek(0), self.peek(1)),
            (Some(b'+' | b'-'), Some(b'+' | b'-'))
        ) {
            self.pos += 1;
        }
        let start = self.pos;
        if matches!(self.peek(0), Some(b'+' | b'-')) {
            self.pos += 1;
        }
        let mut digits = self.take(|b| b.is_ascii_digit()).len();
        if self.peek(0) == Some(b'.') {
            self.pos += 1;
            digits += self.take(|b| b.is_ascii_digit()).len();
        }
        (digits > 0).then(|| Token::Number(&self.data[start..self.pos]))
    }
}

impl<'a> Iterator for Lexer<'a> {
    type Item = Token<'a>;

    fn next(&mut self) -> Option<Token<'a>> {
        loop {
            let token = match self.peek(0)? {
                b if is_space(b) => {
                    self.take(is_space);
                    None
                }
                b'%' => {
                    self.take(|b| b != b'\r' && b != b'\n');
                    None
                }
                b'(' => self.literal(),
                b'<' if self.peek(1) == Some(b'<') => {
                    self.pos += 2;
                    Some(Token::DictOpen)
                }
                b'<' => self.hex(),
                b'>' if self.peek(1) == Some(b'>') => {
                    self.pos += 2;
                    Some(Token::DictClose)
                }
                b'[' => {
                    self.pos += 1;
                    Some(Token::ArrayOpen)
                }
                b']' => {
                    self.pos += 1;
                    Some(Token::ArrayClose)
                }
                b'/' => {
                    self.pos += 1;
                    Some(Token::Name(self.take(is_regular)))
                }
                b if b.is_ascii_digit() || matches!(b, b'+' | b'-' | b'.') => self.number(),
                b if is_word(b) => Some(Token::Word(self.take(is_word))),
                _ => {
                    self.pos += 1;
                    None
                }
            };
            if token.is_some() {
                return token;
            }
        }
    }
}

/// A name with its `#xx` escapes resolved.
pub(crate) fn unescape_name(raw: &[u8]) -> Vec<u8> {
    let digit = |b: Option<&u8>| b.and_then(|b| char::from(*b).to_digit(16));
    let mut out = Vec::with_capacity(raw.len());
    let mut i = 0;
    while i < raw.len() {
        match (raw[i], digit(raw.get(i + 1)), digit(raw.get(i + 2))) {
            (b'#', Some(high), Some(low)) => {
                out.push((high * 16 + low) as u8);
                i += 3;
            }
            (b, ..) => {
                out.push(b);
                i += 1;
            }
        }
    }
    out
}

/// The bytes of a [`Token::Hex`].
pub(crate) fn unhex(raw: &[u8]) -> Vec<u8> {
    let digits: Vec<u8> = raw
        .iter()
        .filter_map(|b| char::from(*b).to_digit(16))
        .map(|d| d as u8)
        .collect();
    digits
        .chunks(2)
        .map(|pair| pair[0] * 16 + pair.get(1).copied().unwrap_or(0))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_content_stream_syntax() {
        let tokens: Vec<_> =
            Lexer::new(b"q 1 0 -.5 --2 cm/F#31 12.Tf[(a\\)(b))<4 1>-3]TJ<</A 1>>% x (\nT*")
                .collect();
        use Token::*;
        assert_eq!(
            tokens,
            [
                Word(b"q"),
                Number(b"1"),
                Number(b"0"),
                Number(b"-.5"),
                Number(b"-2"),
                Word(b"cm"),
                Name(b"F#31"),
                Number(b"12."),
                Word(b"Tf"),
                ArrayOpen,
                Literal(b"(a\\)(b))"),
                Hex(b"<4 1>"),
                Number(b"-3"),
                ArrayClose,
                Word(b"TJ"),
                DictOpen,
                Name(b"A"),
                Number(b"1"),
                DictClose,
                Word(b"T*"),
            ]
        );
        assert_eq!(unescape_name(b"F#31#4"), b"F1#4");
        assert_eq!(unhex(b"<4 1 5>"), b"AP");
    }

    #[test]
    fn hostile_input_ends() {
        for data in [
            &b"((((((("[..],
            b"<41",
            b"\\",
            b"(\\",
            b"/",
            b"-",
            b"...",
            b"}{)>",
            b"\xff\xfe",
        ] {
            assert!(Lexer::new(data).count() <= 1, "{data:?}");
        }
        let deep = [vec![b'('; 200_000], vec![b')'; 200_000], b"q".to_vec()].concat();
        assert_eq!(Lexer::new(&deep).collect::<Vec<_>>(), [Token::Word(b"q")]);
    }
}
