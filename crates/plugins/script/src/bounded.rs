//! Rhai functions replaced because one call could take unbounded memory or time.
//!
//! The memory of a script is measured between operations ([`crate::meter`]), and rhai
//! checks the size of a value once it is built. A single call that multiplies its input
//! is past both by then: `s.replace("", s)` on two 512 KiB strings builds 256 GiB. The
//! replacements compute the size of the result first and refuse what rhai would have
//! refused afterwards, with the same error, so no script that worked stops working.

use std::sync::Arc;

use rhai::{
    Array, Dynamic, Engine, EvalAltResult, INT, ImmutableString, Map, NativeCallContext, Position,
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

/// Turning a container into text copies its strings, which a script can share between
/// thousands of elements at no cost.
fn text(engine: &mut Engine, meter: &Arc<Meter>) {
    /// The text `build` makes of a value whose size is `size`.
    ///
    /// Rhai's string functions and interpolation answer an error by building the text
    /// anyway, so a refusal unwinds out of the script instead ([`Meter::abort`]).
    fn bounded(
        ctx: &NativeCallContext,
        meter: &Meter,
        size: Size,
        build: impl FnOnce() -> String,
    ) -> ImmutableString {
        if size.strings > ctx.engine().max_string_size() {
            meter.stop(Stop::Document(
                "Length of string too large: the text of an array or a map".into(),
            ));
            meter.abort();
        }
        if !meter.has_room_for(size.bytes()) {
            meter.stop_document();
            meter.abort();
        }
        build().into()
    }
    /// The text of an element, as rhai prints it inside a container.
    fn element(ctx: &NativeCallContext, value: &mut Dynamic) -> String {
        match ctx.call_native_fn_raw("to_debug", true, &mut [value]) {
            Ok(text) => text.to_string(),
            // Only when the script is being stopped; the size was checked.
            Err(_) => String::new(),
        }
    }
    fn array(ctx: &NativeCallContext, value: &mut Array) -> String {
        let parts: Vec<_> = value.iter_mut().map(|v| element(ctx, v)).collect();
        format!("[{}]", parts.join(", "))
    }
    fn map(ctx: &NativeCallContext, value: &mut Map) -> String {
        let parts: Vec<_> = value
            .iter_mut()
            .map(|(k, v)| format!("{k:?}: {}", element(ctx, v)))
            .collect();
        format!("#{{{}}}", parts.join(", "))
    }
    for name in ["print", "to_string", "debug", "to_debug"] {
        let watch = Arc::clone(meter);
        engine.register_fn(name, move |ctx: NativeCallContext, value: &mut Array| {
            bounded(&ctx, &watch, Size::of_array(value), || array(&ctx, value))
        });
        let watch = Arc::clone(meter);
        engine.register_fn(name, move |ctx: NativeCallContext, value: &mut Map| {
            bounded(&ctx, &watch, Size::of_map(value), || map(&ctx, value))
        });
    }

    let meter = Arc::clone(meter);
    engine.register_fn("to_json", move |ctx: NativeCallContext, map: &mut Map| {
        bounded(&ctx, &meter, Size::of_map(map), || {
            rhai::format_map_as_json(map)
        })
    });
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

    fn of_array(array: &Array) -> Self {
        let mut size = Self::default();
        array.iter().for_each(|v| size.add(v));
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
