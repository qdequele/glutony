//! Rhai functions replaced because one call could take unbounded memory or time.
//!
//! The memory of a script is measured between operations ([`crate::meter`]), and rhai
//! checks the size of a value once it is built. A single call that multiplies its input
//! is past both by then: `s.replace("", s)` on two 512 KiB strings builds 256 GiB. The
//! replacements compute the size of the result first and refuse what rhai would have
//! refused afterwards, with the same error, so no script that worked stops working.

use std::fmt::{self, Write};
use std::sync::Arc;

use rhai::{
    Array, Dynamic, Engine, EvalAltResult, FnPtr, INT, ImmutableString, Map, NativeCallContext,
    Position,
};
use serde::de::IgnoredAny;

use crate::meter::{Meter, Stop};

type Result<T> = std::result::Result<T, Box<EvalAltResult>>;

fn too_large(what: &str) -> Box<EvalAltResult> {
    Box::new(EvalAltResult::ErrorDataTooLarge(
        what.to_string(),
        Position::NONE,
    ))
}

/// Replace the functions on `engine`.
pub(crate) fn install(engine: &mut Engine, meter: &Arc<Meter>) {
    // `eval` compiles a text of any length in one call, and nothing documents it.
    engine.disable_symbol("eval");
    // Values attached to a function pointer count for nothing in rhai's size checks, so a
    // script could nest them millions deep, past what any stack can drop.
    engine.disable_symbol("curry");
    // It would block the worker's thread, out of reach of the timeout and of a cancel.
    engine.register_fn("sleep", |_: INT| no_sleep());
    engine.register_fn("sleep", |_: f64| no_sleep());

    replace(engine);
    split(engine);
    engine.register_fn("parse_json", parse_json);
    text(engine, meter);
    equality(engine, meter);
    map(engine);
}

fn no_sleep() -> Result<()> {
    Err("`sleep` is not available in a document script".into())
}

fn replace(engine: &mut Engine) {
    fn run(ctx: &NativeCallContext, s: &mut ImmutableString, from: &str, to: &str) -> Result<()> {
        if s.is_empty() {
            return Ok(());
        }
        let matches = s.matches(from).count();
        let len = (s.len() - matches * from.len()).saturating_add(matches.saturating_mul(to.len()));
        if len > ctx.engine().max_string_size() {
            return Err(too_large("Length of string"));
        }
        *s = s.replace(from, to).into();
        Ok(())
    }
    type Str = ImmutableString;
    engine.register_fn(
        "replace",
        |ctx: NativeCallContext, s: &mut Str, from: Str, to: Str| run(&ctx, s, &from, &to),
    );
    engine.register_fn(
        "replace",
        |ctx: NativeCallContext, s: &mut Str, from: Str, to: char| {
            run(&ctx, s, &from, to.encode_utf8(&mut [0; 4]))
        },
    );
    engine.register_fn(
        "replace",
        |ctx: NativeCallContext, s: &mut Str, from: char, to: Str| {
            run(&ctx, s, from.encode_utf8(&mut [0; 4]), &to)
        },
    );
    engine.register_fn(
        "replace",
        |ctx: NativeCallContext, s: &mut Str, from: char, to: char| {
            run(
                &ctx,
                s,
                from.encode_utf8(&mut [0; 4]),
                to.encode_utf8(&mut [0; 4]),
            )
        },
    );
}

/// Collect `parts`, stopping one past the largest array a script may hold.
fn collect<T: Into<Dynamic>>(
    ctx: &NativeCallContext,
    parts: impl Iterator<Item = T>,
) -> Result<Array> {
    let max = ctx.engine().max_array_size();
    let mut out = Array::new();
    for part in parts {
        if out.len() >= max {
            return Err(too_large("Size of array/BLOB"));
        }
        out.push(part.into());
    }
    Ok(out)
}

/// At most how many parts a `segments` argument asks for: rhai takes any number below 1
/// as 1.
fn segments(n: INT) -> usize {
    usize::try_from(n.max(1)).unwrap_or(usize::MAX)
}

fn split(engine: &mut Engine) {
    type Str = ImmutableString;
    engine.register_fn("to_chars", |ctx: NativeCallContext, s: Str| {
        collect(&ctx, s.chars())
    });
    engine.register_fn("split", |ctx: NativeCallContext, s: &mut Str| {
        if s.is_empty() {
            return Ok(vec![s.clone().into()]);
        }
        collect(&ctx, s.split_whitespace())
    });
    // An empty string is one empty part, even split on "".
    macro_rules! delimited {
        ($name:literal, $delimiter:ty, $split:ident, $splitn:ident) => {
            engine.register_fn(
                $name,
                |ctx: NativeCallContext, s: &mut Str, by: $delimiter| {
                    if s.is_empty() {
                        return Ok(vec![s.clone().into()]);
                    }
                    collect(&ctx, s.$split(pattern(&by)))
                },
            );
            engine.register_fn(
                $name,
                |ctx: NativeCallContext, s: &mut Str, by: $delimiter, n: INT| {
                    if s.is_empty() {
                        return Ok(vec![s.clone().into()]);
                    }
                    collect(&ctx, s.$splitn(segments(n), pattern(&by)))
                },
            );
        };
    }
    {
        fn pattern(by: &ImmutableString) -> &str {
            by
        }
        delimited!("split", Str, split, splitn);
        delimited!("split_rev", Str, rsplit, rsplitn);
    }
    {
        fn pattern(by: &char) -> char {
            *by
        }
        delimited!("split", char, split, splitn);
        delimited!("split_rev", char, rsplit, rsplitn);
    }
}

/// `parse_json`, refusing a text with more elements than the script may hold.
fn parse_json(ctx: NativeCallContext, json: ImmutableString) -> Result<Dynamic> {
    // Punctuation inside strings only counts for nothing in valid JSON; rhai's own
    // syntax has comments and other quotes that could hide elements.
    let valid = serde_json::from_str::<IgnoredAny>(&json).is_ok();
    let (mut elements, mut quoted, mut escaped) = (0usize, false, false);
    for b in json.bytes() {
        match b {
            _ if escaped => escaped = false,
            b'\\' if quoted => escaped = true,
            b'"' if valid => quoted = !quoted,
            b',' | b'[' | b'{' if !quoted => elements += 1,
            _ => {}
        }
    }
    let engine = ctx.engine();
    // Each element also opens at most one container.
    let max = engine
        .max_array_size()
        .saturating_add(engine.max_map_size())
        .saturating_mul(2);
    if elements > max {
        return Err(too_large("Size of array/BLOB"));
    }
    engine.parse_json(&json, true).map(Dynamic::from)
}

/// The functions that turn a value into text. A script can share one string between
/// thousands of elements at no cost, and a character can take several times its size once
/// escaped, so the text is measured before any of it is built.
fn text(engine: &mut Engine, meter: &Arc<Meter>) {
    for name in ["print", "to_string", "debug", "to_debug"] {
        let watch = Arc::clone(meter);
        engine.register_fn(name, move |ctx: NativeCallContext, value: &mut Array| {
            build(&ctx, &watch, |out| write_array(out, value))
        });
        let watch = Arc::clone(meter);
        engine.register_fn(name, move |ctx: NativeCallContext, value: &mut Map| {
            build(&ctx, &watch, |out| write_map(out, value))
        });
    }
    for name in ["debug", "to_debug"] {
        let watch = Arc::clone(meter);
        engine.register_fn(name, move |ctx: NativeCallContext, s: ImmutableString| {
            build(&ctx, &watch, |out| write!(out, "{:?}", s.as_str()))
        });
    }
    let watch = Arc::clone(meter);
    engine.register_fn("to_json", move |ctx: NativeCallContext, map: &mut Map| {
        build(&ctx, &watch, |out| write_json_map(out, map))
    });
}

/// Bytes of text between two looks at the clock.
const CLOCK_EVERY_BYTES: usize = 64 * 1024;

/// A text being measured, then built.
struct Text<'a> {
    ctx: &'a NativeCallContext<'a>,
    meter: &'a Meter,
    /// The text so far. `None`: only measure it.
    built: Option<String>,
    len: usize,
    /// Longest it may be.
    max: usize,
    /// Length at which the clock is read next.
    clock_at: usize,
}

impl fmt::Write for Text<'_> {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        self.len = self.len.saturating_add(s.len());
        if self.len > self.max {
            return Err(fmt::Error);
        }
        if self.len >= self.clock_at {
            self.clock_at = self.len + CLOCK_EVERY_BYTES;
            self.meter.check_clock();
        }
        if let Some(built) = &mut self.built {
            built.push_str(s);
        }
        Ok(())
    }
}

/// The text `write` writes, if it is not longer than a string may be.
///
/// Rhai's string functions and interpolation answer an error by building the text
/// anyway, so a refusal leaves the script instead ([`Meter::abort`]).
fn build(
    ctx: &NativeCallContext,
    meter: &Meter,
    mut write: impl FnMut(&mut Text) -> fmt::Result,
) -> ImmutableString {
    let mut out = Text {
        ctx,
        meter,
        built: None,
        len: 0,
        max: ctx.engine().max_string_size(),
        clock_at: CLOCK_EVERY_BYTES,
    };
    let mut fits = write(&mut out).is_ok();
    if fits {
        if !meter.has_room_for(out.len) {
            meter.stop_document();
            meter.abort();
        }
        out.built = Some(String::with_capacity(out.len));
        (out.len, out.clock_at) = (0, CLOCK_EVERY_BYTES);
        fits = write(&mut out).is_ok();
    }
    if !fits {
        meter.stop(Stop::Document(
            "Length of string too large: the text of a value".into(),
        ));
        meter.abort();
    }
    out.built.unwrap_or_default().into()
}

/// The text of an element, as rhai prints it inside a container.
fn write_element(out: &mut Text, value: &mut Dynamic) -> fmt::Result {
    if let Ok(s) = value.as_immutable_string_ref() {
        return write!(out, "{:?}", s.as_str());
    }
    if let Some(mut array) = value.write_lock::<Array>() {
        return write_array(out, &mut array);
    }
    if let Some(mut map) = value.write_lock::<Map>() {
        return write_map(out, &mut map);
    }
    if out.built.is_none() {
        // A number, a boolean: at least one character, and never many.
        return out.write_str("0");
    }
    match out.ctx.call_native_fn_raw("to_debug", true, &mut [value]) {
        Ok(text) => write!(out, "{text}"),
        // The script is being stopped. An empty text would hide it.
        Err(e) => {
            out.meter.stop(Stop::Document(error_text(e)));
            out.meter.abort()
        }
    }
}

fn write_array(out: &mut Text, array: &mut Array) -> fmt::Result {
    out.write_str("[")?;
    for (i, value) in array.iter_mut().enumerate() {
        if i > 0 {
            out.write_str(", ")?;
        }
        write_element(out, value)?;
    }
    out.write_str("]")
}

fn write_map(out: &mut Text, map: &mut Map) -> fmt::Result {
    out.write_str("#{")?;
    for (i, (key, value)) in map.iter_mut().enumerate() {
        if i > 0 {
            out.write_str(", ")?;
        }
        write!(out, "{key:?}: ")?;
        write_element(out, value)?;
    }
    out.write_str("}")
}

/// What [`rhai::format_map_as_json`] writes, which copies the text of every nested map
/// once per level.
fn write_json_map(out: &mut Text, map: &Map) -> fmt::Result {
    out.write_str("{")?;
    for (i, (key, value)) in map.iter().enumerate() {
        if i > 0 {
            out.write_str(",")?;
        }
        write!(out, "{key:?}:")?;
        write_json(out, value)?;
    }
    out.write_str("}")
}

fn write_json(out: &mut Text, value: &Dynamic) -> fmt::Result {
    fn list<T>(
        out: &mut Text,
        items: impl IntoIterator<Item = T>,
        item: impl Fn(&mut Text, T) -> fmt::Result,
    ) -> fmt::Result {
        out.write_str("[")?;
        for (i, value) in items.into_iter().enumerate() {
            if i > 0 {
                out.write_str(",")?;
            }
            item(out, value)?;
        }
        out.write_str("]")
    }
    if value.is_unit() {
        out.write_str("null")
    } else if let Ok(map) = value.as_map_ref() {
        write_json_map(out, &map)
    } else if let Ok(array) = value.as_array_ref() {
        list(out, array.iter(), write_json)
    } else if let Ok(blob) = value.as_blob_ref() {
        list(out, blob.iter(), |out, byte| write!(out, "{byte}"))
    } else if let Some(f) = value.read_lock::<FnPtr>() {
        write!(out, "{:?}", f.fn_name())
    } else {
        write!(out, "{value:?}")
    }
}

/// `==` and `!=` on arrays and maps. Rhai's measure each nested value again, out of reach
/// of the timeout, so the time they take grows with the square of the depth.
fn equality(engine: &mut Engine, meter: &Arc<Meter>) {
    macro_rules! compare {
        ($type:ty, $equal:ident) => {
            let watch = Arc::clone(meter);
            engine.register_fn(
                "==",
                move |ctx: NativeCallContext, a: &mut $type, mut b: $type| {
                    $equal(&ctx, &watch, a, &mut b)
                },
            );
            let watch = Arc::clone(meter);
            engine.register_fn(
                "!=",
                move |ctx: NativeCallContext, a: &mut $type, mut b: $type| {
                    $equal(&ctx, &watch, a, &mut b).map(|equal| !equal)
                },
            );
        };
    }
    compare!(Array, equal_arrays);
    compare!(Map, equal_maps);
}

fn equal_arrays(
    ctx: &NativeCallContext,
    meter: &Meter,
    a: &mut Array,
    b: &mut Array,
) -> Result<bool> {
    meter.check_clock();
    if a.len() != b.len() {
        return Ok(false);
    }
    for (a, b) in a.iter_mut().zip(b) {
        let equal = equal(ctx, meter, a, b).or_else(|e| match *e {
            // Nothing compares values of two types: they differ. Rhai says the same of
            // two arrays or two maps when nothing compares what is in them.
            EvalAltResult::ErrorFunctionNotFound(ref name, _)
                if name.starts_with("==")
                    && (a.type_id() != b.type_id() || a.is_array() || a.is_map()) =>
            {
                Ok(false)
            }
            _ => Err(e),
        })?;
        if !equal {
            return Ok(false);
        }
    }
    Ok(true)
}

fn equal_maps(ctx: &NativeCallContext, meter: &Meter, a: &mut Map, b: &mut Map) -> Result<bool> {
    meter.check_clock();
    if a.len() != b.len() {
        return Ok(false);
    }
    for (key, a) in a {
        let Some(b) = b.get_mut(key) else {
            return Ok(false);
        };
        if !equal(ctx, meter, a, b)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn equal(ctx: &NativeCallContext, meter: &Meter, a: &mut Dynamic, b: &mut Dynamic) -> Result<bool> {
    if a.is_shared() || b.is_shared() {
        // They may be the same variable, which cannot be locked twice.
        return equal(ctx, meter, &mut a.flatten_clone(), &mut b.flatten_clone());
    }
    if a.is_array() && b.is_array() {
        if let (Some(mut a), Some(mut b)) = (a.write_lock(), b.write_lock()) {
            return equal_arrays(ctx, meter, &mut a, &mut b);
        }
    } else if a.is_map()
        && b.is_map()
        && let (Some(mut a), Some(mut b)) = (a.write_lock(), b.write_lock())
    {
        return equal_maps(ctx, meter, &mut a, &mut b);
    }
    let equal = ctx.call_native_fn_raw("==", true, &mut [a, b])?;
    Ok(equal.as_bool().unwrap_or(false))
}

/// `map` and `zip` store what the script's function returns, which can be the cell a
/// captured variable lives in rather than its value ([`crate::cells`]).
fn map(engine: &mut Engine) {
    fn value(returned: Dynamic) -> Result<Dynamic> {
        let value = returned.flatten();
        if value.is_shared() {
            return Err("the function returns a variable that is being changed".into());
        }
        Ok(value)
    }
    fn index(i: usize) -> [Dynamic; 1] {
        [INT::try_from(i).unwrap_or(INT::MAX).into()]
    }
    engine.register_fn(
        "map",
        |ctx: NativeCallContext, array: &mut Array, f: FnPtr| -> Result<Array> {
            let items = array.iter_mut().enumerate();
            items
                .map(|(i, v)| {
                    value(f.call_raw_with_extra_args(
                        "map",
                        &ctx,
                        Some(v),
                        [],
                        index(i),
                        Some(0),
                    )?)
                })
                .collect()
        },
    );
    engine.register_fn(
        "map",
        |ctx: NativeCallContext, map: &mut Map, f: FnPtr| -> Result<Map> {
            map.iter_mut()
                .map(|(k, v)| {
                    let key = [k.into()];
                    let new = f.call_raw_with_extra_args("map", &ctx, Some(v), key, [], Some(1))?;
                    Ok((k.clone(), value(new)?))
                })
                .collect()
        },
    );
    engine.register_fn(
        "zip",
        |ctx: NativeCallContext, left: &mut Array, right: Array, f: FnPtr| -> Result<Array> {
            let pairs = left.iter().zip(right).enumerate();
            pairs
                .map(|(i, (x, y))| {
                    let pair = [x.clone(), y];
                    value(f.call_raw_with_extra_args("zip", &ctx, None, pair, index(i), None)?)
                })
                .collect()
        },
    );
}

/// Longest error of a script passed on.
const MAX_ERROR: usize = 1_000;

/// The text of a script's error, without the values it carries: what the script throws
/// as a string is its own message, the rest comes from the document.
pub(crate) fn error_text(mut error: Box<EvalAltResult>) -> String {
    let mut inner = &mut *error;
    loop {
        match inner {
            EvalAltResult::ErrorInFunctionCall(.., cause, _) => inner = &mut **cause,
            EvalAltResult::ErrorRuntime(value, _) if !value.is_string() && !value.is_unit() => {
                *value = format!("the script threw a value of type {}", value.type_name()).into();
                break;
            }
            EvalAltResult::ErrorIndexNotFound(value, _) => {
                *value = format!("a value of type {}", value.type_name()).into();
                break;
            }
            _ => break,
        }
    }
    prefix(MAX_ERROR, |out| write!(out, "{error}"))
}

/// The first `max` bytes of what `write` writes. The rest is never built.
pub(crate) fn prefix(max: usize, write: impl FnOnce(&mut Prefix) -> fmt::Result) -> String {
    let mut out = Prefix {
        text: String::new(),
        max,
    };
    // It only fails to end a text that is too long.
    let _ = write(&mut out);
    out.text
}

pub(crate) struct Prefix {
    text: String,
    max: usize,
}

impl fmt::Write for Prefix {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        let left = self.max - self.text.len();
        if s.len() <= left {
            self.text.push_str(s);
            return Ok(());
        }
        self.text.push_str(&s[..s.floor_char_boundary(left)]);
        self.max = self.text.len();
        Err(fmt::Error)
    }
}

/// What a value holds once nothing in it is shared.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct Size {
    /// Values, containers included.
    pub nodes: usize,
    /// Bytes of its strings and map keys.
    pub strings: usize,
}

impl Size {
    pub(crate) fn of_map(map: &Map) -> Self {
        let mut size = Self::default();
        size.add_map(map);
        size
    }

    fn add_map(&mut self, map: &Map) {
        for (key, value) in map {
            self.strings = self.strings.saturating_add(key.len());
            self.add(value);
        }
    }

    fn add(&mut self, value: &Dynamic) {
        self.nodes += 1;
        if let Ok(s) = value.as_immutable_string_ref() {
            self.strings = self.strings.saturating_add(s.len());
        } else if let Ok(map) = value.as_map_ref() {
            self.add_map(&map);
        } else if let Ok(array) = value.as_array_ref() {
            array.iter().for_each(|v| self.add(v));
        } else if let Ok(blob) = value.as_blob_ref() {
            self.nodes = self.nodes.saturating_add(blob.len());
        }
    }

    /// Memory it takes as JSON values.
    pub(crate) fn bytes(self) -> usize {
        const NODE: usize =
            meili_ingest_plugin_sdk::limits::NODE_BYTES as usize + std::mem::size_of::<String>();
        self.strings.saturating_add(self.nodes.saturating_mul(NODE))
    }
}
