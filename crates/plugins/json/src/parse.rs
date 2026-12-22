//! JSON text to [`Value`], counted against a [`DecodeBudget`] while it is parsed.
//!
//! Two bytes of JSON (`1,`) become a 32-byte node and nine (`{"a":1},`) an object
//! holding a whole map node, so a payload within the upload limit can still take
//! many times the worker's memory. Every node is counted before it is built, which
//! stops such a payload early instead of after it has been allocated.

use std::fmt;

use meili_ingest_plugin_sdk::PluginError;
use serde::de::{DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value};

use crate::limits::{DecodeBudget, NODE_BYTES, grown_array_memory, map_growth, text_memory};

/// Why a text gave no value.
pub(crate) enum ParseError {
    /// It is not one JSON value.
    Syntax(serde_json::Error),
    /// The budget refused it: over a limit, cancelled, or no memory left.
    Refused(PluginError),
}

/// Parse `data` as exactly one JSON value, like [`serde_json::from_slice`]. The budget
/// then holds the heap memory of the value ([`value_memory`](crate::limits::value_memory)).
pub(crate) fn parse_value(data: &[u8], budget: &mut DecodeBudget) -> Result<Value, ParseError> {
    let mut refused = None;
    let mut de = serde_json::Deserializer::from_slice(data);
    let parsed = Counted {
        budget,
        refused: &mut refused,
    }
    .deserialize(&mut de)
    .and_then(|v| de.end().map(|()| v));
    match (refused, parsed) {
        (Some(e), _) => Err(ParseError::Refused(e)),
        (None, Err(e)) => Err(ParseError::Syntax(e)),
        (None, Ok(v)) => Ok(v),
    }
}

/// Builds one [`Value`], counting its heap memory first.
struct Counted<'a> {
    budget: &'a mut DecodeBudget,
    /// The budget's own error: serde's can only carry a message.
    refused: &'a mut Option<PluginError>,
}

impl Counted<'_> {
    fn charge<E: serde::de::Error>(&mut self, bytes: u64) -> Result<(), E> {
        self.budget.hold(bytes).map_err(|e| {
            let message = E::custom(&e);
            *self.refused = Some(e);
            message
        })
    }

    fn nested(&mut self) -> Counted<'_> {
        Counted {
            budget: self.budget,
            refused: self.refused,
        }
    }
}

impl<'de> DeserializeSeed<'de> for Counted<'_> {
    type Value = Value;

    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<Value, D::Error> {
        de.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Counted<'_> {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("any valid JSON value")
    }

    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_bool<E>(self, v: bool) -> Result<Value, E> {
        Ok(Value::Bool(v))
    }

    fn visit_i64<E>(self, v: i64) -> Result<Value, E> {
        Ok(v.into())
    }

    fn visit_u64<E>(self, v: u64) -> Result<Value, E> {
        Ok(v.into())
    }

    fn visit_f64<E>(self, v: f64) -> Result<Value, E> {
        Ok(v.into())
    }

    fn visit_str<E: serde::de::Error>(mut self, v: &str) -> Result<Value, E> {
        self.charge(text_memory(v.len()))?;
        Ok(Value::String(v.to_owned()))
    }

    fn visit_seq<A: SeqAccess<'de>>(mut self, mut seq: A) -> Result<Value, A::Error> {
        let mut items = Vec::new();
        while let Some(item) = seq.next_element_seed(self.nested())? {
            self.charge(NODE_BYTES)?;
            items.push(item);
        }
        self.charge(grown_array_memory(items.len()) - items.len() as u64 * NODE_BYTES)?;
        Ok(Value::Array(items))
    }

    fn visit_map<A: MapAccess<'de>>(mut self, mut map: A) -> Result<Value, A::Error> {
        let mut out = Map::new();
        while let Some(key) = map.next_key::<String>()? {
            self.charge(map_growth(out.len()) + text_memory(key.len()))?;
            // As in `serde_json`, the last of two equal keys wins.
            out.insert(key, map.next_value_seed(self.nested())?);
        }
        Ok(Value::Object(out))
    }
}
