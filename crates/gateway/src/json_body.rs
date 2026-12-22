//! Parsing a JSON ingest body without letting it take more memory than it is charged.
//!
//! A JSON body grows once parsed, by how much depends on its shape: about 5 times for
//! records of a few hundred bytes, over 100 times for millions of `{}`. So neither its
//! size nor a fixed multiple of it says what it takes. [`JsonBudget`] counts every value
//! before it is allocated, and the parse stops at the first one that does not fit:
//!
//! - past `MAX_JSON_DECODED_MB` for the values and documents of one body: 413;
//! - past what the in-flight upload budget has left, which other requests share: 503
//!   (or 413 when the body could not fit an idle gateway).
//!
//! The count follows what the allocator hands out (map nodes, vector capacity, a header
//! per allocation), not only the text. It blocks when the budget is contended, so parse
//! on the blocking pool.

use std::fmt;

use meili_ingest_plugin_sdk::Document;
use serde::de::{DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Number, Value};

use crate::error::GatewayError;
use crate::state::UploadReservation;

/// Header and rounding of one heap allocation.
const ALLOC_BYTES: u64 = 16;
/// One [`Value`], before its heap data.
const VALUE_BYTES: u64 = size_of::<Value>() as u64;
/// Entries a map node holds. `serde_json` keeps objects in a `BTreeMap`, which
/// allocates room for that many at the first one.
const NODE_ENTRIES: usize = 11;
/// One map node.
const NODE_BYTES: u64 =
    NODE_ENTRIES as u64 * (size_of::<String>() + size_of::<Value>()) as u64 + 2 * ALLOC_BYTES;
/// What an entry adds to a map past its first node: nodes are at least 5/11 full, and
/// one in six has a parent.
const ENTRY_BYTES: u64 = NODE_BYTES / 4;

/// The running tally of one JSON body.
#[derive(Debug)]
pub struct JsonBudget {
    max_decoded: u64,
    /// `None` only counts against `max_decoded`.
    room: Option<UploadReservation>,
    /// The text being parsed, and the parser's own buffer.
    text: u64,
    decoded: u64,
    /// Why the parse stopped: serde errors only carry text.
    refused: Option<GatewayError>,
}

impl JsonBudget {
    /// At most `max_decoded` bytes of parsed values, taken from `room`.
    pub fn new(max_decoded: u64, room: Option<UploadReservation>) -> Self {
        Self {
            max_decoded,
            room,
            text: 0,
            decoded: 0,
            refused: None,
        }
    }

    /// The reservation, to hold until the request is answered.
    pub fn into_room(self) -> Option<UploadReservation> {
        self.room
    }

    /// Wait for this body's turn to be parsed: one at a time grows past its text, so
    /// that several never each hold what the others need.
    pub(crate) async fn start(&self) -> Result<(), GatewayError> {
        match &self.room {
            Some(room) => room.start_parse().await,
            None => Ok(()),
        }
    }

    /// Say that nothing more will be charged.
    pub(crate) fn finish(&self) {
        if let Some(room) = &self.room {
            room.settle();
        }
    }

    /// Count `bytes` more, before they are allocated.
    pub(crate) fn charge(&mut self, bytes: u64) -> Result<(), GatewayError> {
        self.decoded = self.decoded.saturating_add(bytes);
        if self.decoded > self.max_decoded {
            return Err(GatewayError::TooLarge(format!(
                "the JSON body takes more than {} MiB once parsed (MAX_JSON_DECODED_MB); \
                 nothing was ingested. Send the documents in several requests, or upload \
                 them as a file (multipart `file` field)",
                self.max_decoded / (1024 * 1024)
            )));
        }
        self.cover(self.text.saturating_add(self.decoded))
    }

    /// [`JsonBudget::charge`] for one allocation of `len` bytes.
    pub(crate) fn charge_heap(&mut self, len: usize) -> Result<(), GatewayError> {
        self.charge(len as u64 + ALLOC_BYTES)
    }

    /// [`JsonBudget::charge`] for a vector of `capacity` elements of `T`.
    pub(crate) fn charge_vec<T>(&mut self, capacity: usize) -> Result<(), GatewayError> {
        self.charge((capacity as u64).saturating_mul(size_of::<T>() as u64) + ALLOC_BYTES)
    }

    fn release(&mut self, bytes: u64) {
        self.decoded = self.decoded.saturating_sub(bytes);
    }

    /// Count the copy the blob store makes of `documents` to stage them. Its buffer
    /// doubles as it is written, so while it moves the text is there twice.
    pub(crate) fn cover_staging(&mut self, documents: &[Document]) -> Result<(), GatewayError> {
        let staged = serialized_len(documents)?.saturating_mul(2);
        self.cover(self.decoded.saturating_add(staged))
    }

    fn cover(&mut self, bytes: u64) -> Result<(), GatewayError> {
        match &self.room {
            Some(room) => room.cover_blocking(bytes),
            None => Ok(()),
        }
    }

    /// Parse `text` into a [`Value`], as `serde_json::from_slice` would.
    pub fn parse(&mut self, text: &[u8]) -> Result<Value, GatewayError> {
        self.text = (text.len() as u64).saturating_add(unescape_buffer(text));
        self.cover(self.text)?;
        let mut de = serde_json::Deserializer::from_slice(text);
        let parsed = BoundedValue(self)
            .deserialize(&mut de)
            .and_then(|value| de.end().map(|()| value));
        self.text = 0;
        match self.refused.take() {
            Some(refused) => Err(refused),
            None => Ok(parsed?),
        }
    }

    /// `result` as a serde error, the original kept aside.
    fn or_refuse<E: serde::de::Error>(
        &mut self,
        result: Result<(), GatewayError>,
    ) -> Result<(), E> {
        result.map_err(|e| {
            let err = E::custom(&e);
            self.refused = Some(e);
            err
        })
    }
}

/// Bytes `value` takes as JSON text.
pub(crate) fn serialized_len(
    value: &(impl serde::Serialize + ?Sized),
) -> Result<u64, GatewayError> {
    struct Count(u64);
    impl std::io::Write for Count {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 += buf.len() as u64;
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    serde_json::to_writer(&mut count, value).map_err(GatewayError::internal)?;
    Ok(count.0)
}

/// Most the parser's own buffer grows to: it unescapes each string that has a `\` there
/// before handing it over, and the buffer doubles as it grows.
fn unescape_buffer(text: &[u8]) -> u64 {
    if !text.contains(&b'\\') {
        return 0;
    }
    let mut longest = 0;
    // Start of the current string, and whether it has an escape.
    let mut string: Option<(usize, bool)> = None;
    let mut i = 0;
    while i < text.len() {
        match (text[i], &mut string) {
            (b'"', None) => string = Some((i, false)),
            (b'"', Some((start, escaped))) => {
                if *escaped {
                    longest = longest.max(i - *start);
                }
                string = None;
            }
            (b'\\', Some((_, escaped))) => {
                *escaped = true;
                i += 1;
            }
            _ => {}
        }
        i += 1;
    }
    // A string the text never closes is unescaped all the same.
    if let Some((start, true)) = string {
        longest = longest.max(text.len() - start);
    }
    (longest as u64).saturating_mul(2)
}

/// Deserializes one [`Value`], charging each part before it is allocated.
struct BoundedValue<'a>(&'a mut JsonBudget);

impl<'de> DeserializeSeed<'de> for BoundedValue<'_> {
    type Value = Value;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for BoundedValue<'_> {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any valid JSON value")
    }

    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_bool<E>(self, v: bool) -> Result<Value, E> {
        Ok(Value::Bool(v))
    }

    fn visit_i64<E>(self, v: i64) -> Result<Value, E> {
        Ok(Value::Number(v.into()))
    }

    fn visit_u64<E>(self, v: u64) -> Result<Value, E> {
        Ok(Value::Number(v.into()))
    }

    fn visit_f64<E>(self, v: f64) -> Result<Value, E> {
        Ok(Number::from_f64(v).map_or(Value::Null, Value::Number))
    }

    fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Value, E> {
        BoundedString(self.0).visit_str(v).map(Value::String)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let budget = self.0;
        let mut items: Vec<Value> = Vec::new();
        while let Some(item) = seq.next_element_seed(BoundedValue(budget))? {
            if items.len() == items.capacity() {
                // Both buffers exist while the elements move to the new one.
                let old = items.capacity();
                let new = (old * 2).max(4);
                let charged = budget.charge_vec::<Value>(new);
                budget.or_refuse(charged)?;
                items.reserve_exact(new - old);
                if old > 0 {
                    budget.release(old as u64 * VALUE_BYTES + ALLOC_BYTES);
                }
            }
            items.push(item);
        }
        Ok(Value::Array(items))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Value, A::Error> {
        let budget = self.0;
        let mut map = Map::new();
        while let Some(key) = access.next_key_seed(BoundedString(budget))? {
            let charged = match map.len() {
                0 => budget.charge(NODE_BYTES),
                n if n >= NODE_ENTRIES => budget.charge(ENTRY_BYTES),
                _ => Ok(()),
            };
            budget.or_refuse(charged)?;
            let value = access.next_value_seed(BoundedValue(budget))?;
            map.insert(key, value);
        }
        Ok(Value::Object(map))
    }
}

/// Deserializes a string or an object key, charged before it is copied.
struct BoundedString<'a>(&'a mut JsonBudget);

impl<'de> DeserializeSeed<'de> for BoundedString<'_> {
    type Value = String;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<String, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl Visitor<'_> for BoundedString<'_> {
    type Value = String;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a string")
    }

    fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<String, E> {
        let charged = self.0.charge_heap(v.len());
        self.0.or_refuse(charged)?;
        Ok(v.to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> Result<Value, GatewayError> {
        JsonBudget::new(u64::MAX, None).parse(text.as_bytes())
    }

    #[test]
    fn values_and_errors_are_those_of_serde_json() {
        let deep = "[".repeat(200);
        for text in [
            r#"{"a":1,"b":-2,"c":1.5,"d":1e300,"e":18446744073709551615,"f":null,"g":true}"#,
            r#"{"a":1,"a":{"b":2},"":[[],{}]}"#,
            r#" [ "\u00e9\n\"", "\ud83d\ude00", "plain" ] "#,
            r#""only a string""#,
            r#"{"a":18446744073709551616}"#,
            "",
            "{",
            "[1,]",
            "[1] 2",
            r#"{"a" 1}"#,
            r#"{1:2}"#,
            r#"["\ud800"]"#,
            "[1e999]",
            &deep,
        ] {
            let expected: Result<Value, _> = serde_json::from_slice(text.as_bytes());
            match (parse(text), expected) {
                (Ok(got), Ok(expected)) => assert_eq!(got, expected, "{text}"),
                (Err(got), Err(expected)) => {
                    assert_eq!(got.to_string(), GatewayError::from(expected).to_string());
                }
                (got, expected) => panic!("{text}: {got:?}, serde_json: {expected:?}"),
            }
        }
    }

    #[test]
    fn the_buffer_strings_are_unescaped_in_is_counted() {
        assert_eq!(unescape_buffer(br#"["plain", "text"]"#), 0);
        let escaped = format!(r#"["a", "{}\n", "b"]"#, "x".repeat(1000));
        assert!(unescape_buffer(escaped.as_bytes()) >= 2000);
        // An escaped quote does not end the string, and one never closed still counts.
        let open = format!(r#"["\"{}"#, "x".repeat(1000));
        assert!(unescape_buffer(open.as_bytes()) >= 2000);
    }
}
