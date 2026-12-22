//! # `document_script` — run a sandboxed script over every document
//!
//! Built-in `meili-ingest` plugin that runs one [rhai](https://rhai.rs) script per
//! incoming [`Document`]. It is the general-purpose reshaping step: rename a field,
//! drop fields, compute a new one from the others, promote a field into `title` or
//! `content`, or filter a document out entirely.
//!
//! The document is bound as `doc`, a map with:
//!
//! | binding | type | writable |
//! |---|---|---|
//! | `doc.id` | string | yes — re-sanitised afterwards |
//! | `doc.title` | string or `()` | yes |
//! | `doc.content` | string | yes |
//! | `doc.fields` | map | yes |
//! | `doc.meta` | map | no — writes are discarded |
//!
//! The script mutates `doc` in place. Returning `false` drops the document from the
//! output; any other result keeps it.
//!
//! ```text
//! doc.fields.price = doc.fields.prix;     // rename
//! doc.fields.remove("prix");
//! doc.fields.total = doc.fields.price * doc.fields.qty;
//! doc.title = doc.fields.name;            // promote into title
//! doc.content.trim();
//! if doc.content.is_empty() { return false; }     // drop this document
//! ```
//!
//! Rhai's string methods (`trim`, `to_upper`, `pad`, ...) take `&mut self` and
//! return `()`: they edit the string in place rather than returning a copy. So
//! `doc.content.trim() == ""` is always `false` — trim as its own statement, then
//! test `is_empty()`.
//!
//! Float arithmetic that produces NaN or an infinity (`x / 0.0`, which rhai does
//! not raise on) fails the document rather than writing `null` into the index.
//!
//! ## Sandbox
//!
//! Pipeline configs are tenant-authored, so the engine is locked down. `no_module`
//! removes `import`/`export`, `no_custom_syntax` removes syntax extension and
//! `no_time` removes the clock; rhai has no file, network or process API to begin
//! with, so a script can only reach `doc`. `print` and `debug` are accepted but
//! their output is discarded, so a script cannot write to the worker's logs. On top
//! of that every run is bounded by an
//! operation budget (`max_ops`), a wall-clock budget (`timeout_ms`), fixed caps on
//! script length, expression depth, call depth, string, array and map sizes, and the
//! memory it takes in all: 64 MiB plus four times the size of the document, measured on
//! the heap after every operation, whatever holds it (variables, call frames, nested
//! containers).
//!
//! What the documents of a step may gain in total is the worker's decode limit
//! ([`DecodeLimits::max_decoded_bytes`], `PARSER_MAX_DECODED_MB`), and all of it is
//! drawn from the memory the worker's steps share.
//!
//! Some of rhai is left out: `curry`, `eval` and `sleep` are not available. Anonymous
//! functions may read the variables around them, and be kept anywhere; what they hold is
//! freed with the document ([`cells`]).
//!
//! Configuration:
//!
//! | key | default | meaning |
//! |---|---|---|
//! | `script` | required | the rhai script, run once per document |
//! | `on_error` | `fail` | what a per-document error does: `fail`, `skip` or `keep` |
//! | `max_ops` | `100000` | rhai operations one document may use, at most 100,000,000 |
//! | `timeout_ms` | `1000` | wall-clock milliseconds one document may use, at most 30,000 |
//!
//! Larger budgets are clamped, not rejected. The whole step also has a one-hour
//! budget; running past it, or being cancelled, stops the script that is running
//! and fails the step whatever `on_error` says. Scripts run on a blocking thread,
//! never on the async runtime.

use std::fmt::Write;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use meili_ingest_plugin_sdk::limits::document_size;
use meili_ingest_plugin_sdk::prelude::*;
use meili_ingest_plugin_sdk::{DecodeLimits, MemoryLease};
use rhai::{AST, Dynamic, Engine, Map, OptimizationLevel, Scope};
use serde::Deserialize;
use serde_json::Value;

use crate::bounded::{Size, error_text, prefix};
use crate::clock::Clock;
use crate::depth::Gauge;
use crate::meter::{Meter, Stop};

mod bounded;
mod cells;
mod clock;
mod depth;
mod meter;
mod switch;

/// Plugin name referenced by `steps[].plugin`.
pub const NAME: &str = "document_script";

/// Documents between two heartbeats.
const HEARTBEAT_EVERY: usize = 10;

/// Longest expression nesting a script may use, inside and outside functions.
const MAX_EXPR_DEPTH: usize = 64;
/// Deepest function call chain a script may build (bounds recursion).
const MAX_CALL_LEVELS: usize = 16;
/// String bytes a script may build on top of the document it was given.
const MAX_STRING_SIZE: usize = 512 * 1024;
/// Array elements a script may build on top of the document it was given.
const MAX_ARRAY_SIZE: usize = 10_000;
/// Map entries a script may build on top of the document it was given.
const MAX_MAP_SIZE: usize = 10_000;
/// Longest script accepted, in bytes. Compiling takes memory in proportion, before any
/// limit on running it applies; a long real script is a few KB.
const MAX_SCRIPT_BYTES: usize = 256 * 1024;
/// Deepest nesting a script may leave in a document: what `serde_json` reads back.
const MAX_OUTPUT_DEPTH: usize = 128;
/// Highest `max_ops` honoured; larger values are clamped to it.
const MAX_OPS_CEILING: u64 = 100_000_000;
/// Highest `timeout_ms` honoured; larger values are clamped to it.
const MAX_TIMEOUT_MS: u64 = 30_000;
/// Wall-clock budget of the whole step, across all its documents. A backstop: the
/// per-document budgets alone still allow documents x `timeout_ms`.
const STEP_BUDGET: Duration = Duration::from_secs(60 * 60);

/// The document script plugin. Construct with [`DocumentScriptPlugin::new`].
#[derive(Debug, Clone, Default)]
pub struct DocumentScriptPlugin {
    /// Worker-level bounds on what the documents may grow by.
    limits: DecodeLimits,
}

impl DocumentScriptPlugin {
    /// Create the plugin with the default [`DecodeLimits`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Use other worker-level bounds.
    pub fn with_limits(mut self, limits: DecodeLimits) -> Self {
        self.limits = limits;
        self
    }
}

/// What a per-document script error does to that document.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
enum OnError {
    /// Fail the step, naming the document and the rhai error.
    #[default]
    Fail,
    /// Drop the document and carry on.
    Skip,
    /// Emit the document untouched and carry on.
    Keep,
}

/// Step configuration.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    /// The rhai script, run once per document.
    script: String,
    /// What a per-document error does.
    #[serde(default)]
    on_error: OnError,
    /// Rhai operations one document may use.
    #[serde(default = "default_max_ops")]
    max_ops: u64,
    /// Wall-clock milliseconds one document may use.
    #[serde(default = "default_timeout_ms")]
    timeout_ms: u64,
}

fn default_max_ops() -> u64 {
    100_000
}

fn default_timeout_ms() -> u64 {
    1_000
}

impl Config {
    /// Validate a raw `config:` block. `script` is required, so `null` is an error.
    fn parse(value: Value) -> Result<Self, PluginError> {
        let cfg: Config = serde_json::from_value(value)
            .map_err(|e| PluginError::InvalidConfig(format!("{NAME}: {e}")))?;
        if cfg.script.trim().is_empty() {
            return Err(PluginError::InvalidConfig(format!(
                "{NAME}: `script` must not be empty"
            )));
        }
        if cfg.script.len() > MAX_SCRIPT_BYTES {
            return Err(PluginError::InvalidConfig(format!(
                "{NAME}: `script` is {} bytes long, over the {MAX_SCRIPT_BYTES} allowed",
                cfg.script.len()
            )));
        }
        if cfg.max_ops == 0 {
            return Err(PluginError::InvalidConfig(format!(
                "{NAME}: `max_ops` must be at least 1"
            )));
        }
        if cfg.timeout_ms == 0 {
            return Err(PluginError::InvalidConfig(format!(
                "{NAME}: `timeout_ms` must be at least 1"
            )));
        }
        Ok(cfg)
    }
}

/// One step's compiled script and the engine that runs it.
///
/// The engine is built once and reused for every document: compiling and installing
/// the sandbox per document would dominate the cost of a small script. Rhai's only
/// abort hook is `on_progress`, and an `Engine` cannot be cloned, so the per-document
/// wall-clock budget is carried in a shared [`Clock`] the closure reads and
/// [`Runner::run`] sets again before each document.
///
/// Three things stop a running script from the same closure: the document's own
/// deadline, the whole step's budget, and the activity's cancellation flag. Only the
/// closure and the native functions that take long can, because the script runs on a
/// blocking thread that cannot be aborted from outside.
///
/// The closure also stops a script that takes too much memory ([`Meter`]), which is
/// measured per thread: a runner is built and used on one.
struct Runner {
    engine: Engine,
    ast: AST,
    /// Per-document wall-clock budget, after clamping to [`MAX_TIMEOUT_MS`].
    timeout_ms: u64,
    /// The whole step's wall-clock budget.
    step_budget: Duration,
    /// What the scripts take of the worker's memory and time.
    meter: Arc<Meter>,
}

impl Runner {
    /// Build the sandboxed engine and compile the script, with the default step
    /// budget and a cancellation flag nothing sets.
    #[cfg(test)]
    fn new(cfg: &Config) -> Result<Self, PluginError> {
        Self::with_step_budget(cfg, STEP_BUDGET)
    }

    /// [`Runner::new`] with another step budget.
    #[cfg(test)]
    fn with_step_budget(cfg: &Config, step_budget: Duration) -> Result<Self, PluginError> {
        Self::build(
            cfg,
            step_budget,
            Arc::new(AtomicBool::new(false)),
            DecodeLimits::default(),
            MemoryLease::unlimited(),
        )
    }

    /// Build the sandboxed engine and compile the script.
    ///
    /// `max_ops` and `timeout_ms` are tenant-authored, so they are clamped to
    /// [`MAX_OPS_CEILING`] and [`MAX_TIMEOUT_MS`] rather than rejected: a pipeline
    /// saved with a larger value keeps working, within the server's bounds.
    ///
    /// A syntax error surfaces here — before any document is touched — so it fails
    /// the step as `InvalidConfig` whatever `on_error` says.
    fn build(
        cfg: &Config,
        step_budget: Duration,
        cancelled: Arc<AtomicBool>,
        limits: DecodeLimits,
        memory: MemoryLease,
    ) -> Result<Self, PluginError> {
        let meter = Arc::new(Meter::new(
            Clock::new(step_budget, cancelled),
            limits,
            memory,
        ));
        let max_ops = cfg.max_ops.min(MAX_OPS_CEILING);
        let timeout_ms = cfg.timeout_ms.min(MAX_TIMEOUT_MS);

        let mut engine = Engine::new();
        // Rhai's default handlers `println!` the script's text onto the worker's
        // stdout, next to its logs. Discard it rather than disable the symbols, so
        // scripts that call them keep compiling.
        engine.on_print(|_| {});
        engine.on_debug(|_, _, _| {});
        engine.set_max_operations(max_ops);
        engine.set_max_expr_depths(MAX_EXPR_DEPTH, MAX_EXPR_DEPTH);
        engine.set_max_call_levels(MAX_CALL_LEVELS);
        engine.set_max_string_size(MAX_STRING_SIZE);
        engine.set_max_array_size(MAX_ARRAY_SIZE);
        engine.set_max_map_size(MAX_MAP_SIZE);
        bounded::install(&mut engine, &meter);

        let watch = Arc::clone(&meter);
        // Any `Some` aborts the script; the value is discarded by rhai.
        engine.on_progress(move |_| (!watch.tick()).then_some(Dynamic::UNIT));

        let not_compiled = |e: rhai::ParseError| {
            PluginError::InvalidConfig(format!("{NAME}: script does not compile: {e}"))
        };
        let too_nested = || {
            PluginError::InvalidConfig(format!(
                "{NAME}: the script has too much in `switch` cases with several values, or \
                 too many of them inside each other; move what they do to functions"
            ))
        };
        // Rhai's optimizer has no bound on such scripts either, so they are refused first.
        let optimization = engine.optimization_level();
        engine.set_optimization_level(OptimizationLevel::None);
        let ast = engine.compile(&cfg.script).map_err(not_compiled)?;
        cells::captured(&ast).ok_or_else(too_nested)?;
        engine.set_optimization_level(optimization);
        let ast = engine.compile(&cfg.script).map_err(not_compiled)?;
        // Nothing to do for a script whose functions read no variable.
        let cells::Captured {
            names: captured,
            switches,
            ..
        } = cells::captured(&ast).ok_or_else(too_nested)?;
        let ast = if captured.is_empty() || switches.is_empty() {
            ast
        } else {
            switch::compile_marked(&mut engine, &cfg.script, switches)
                .ok_or_else(|| {
                    PluginError::InvalidConfig(format!(
                        "{NAME}: a line of the script is too long to have a `switch` next to \
                         anonymous functions that read variables; break it into several lines"
                    ))
                })?
                .map_err(not_compiled)?
        };
        if !captured.is_empty() {
            cells::install(&mut engine, captured, &meter);
        }

        Ok(Self {
            engine,
            ast,
            timeout_ms,
            step_budget,
            meter,
        })
    }

    /// Fail the step once it is cancelled or past its whole-step budget.
    ///
    /// Checked between documents and after every per-document error, so that a
    /// script aborted for one of these reasons fails the step instead of going
    /// through `on_error` (which would skip or keep every remaining document).
    fn check_step(&self) -> Result<(), PluginError> {
        if self.meter.clock.is_cancelled() {
            return Err(PluginError::Cancelled);
        }
        if self.meter.clock.step_is_over() {
            return Err(PluginError::NonRetryable(format!(
                "{NAME}: the step ran past its step budget of {}s",
                self.step_budget.as_secs()
            )));
        }
        Ok(())
    }

    /// Give the next document a fresh wall-clock budget.
    fn arm_deadline(&self) {
        self.meter.clock.arm(Duration::from_millis(self.timeout_ms));
    }

    /// Size the string, array and map caps for one document.
    ///
    /// Rhai checks the whole container a value lives in, not what the script added:
    /// after `doc.title = …` it sums every string, array element and map entry in
    /// `doc`, and after `doc.content.trim()` it measures all of `content`. Fixed caps
    /// would fail scripts on large documents they only received, so each cap is the
    /// document's own size plus the fixed headroom. The headroom is added, not
    /// multiplied, so a script on a large document can build no more than one on a
    /// small document.
    fn size_limits_for(&mut self, map: &Map) {
        let (arrays, maps, strings) = map_sizes(map);
        self.engine
            .set_max_string_size(strings.saturating_add(MAX_STRING_SIZE));
        self.engine
            .set_max_array_size(arrays.saturating_add(MAX_ARRAY_SIZE));
        self.engine
            .set_max_map_size(maps.saturating_add(MAX_MAP_SIZE));
    }

    /// Run the script over one document, mutating it in place.
    fn run(&mut self, doc: &mut Document) -> Result<Verdict, Stop> {
        self.meter
            .open_document(document_size(doc))
            .map_err(Stop::Step)?;
        let verdict = self.run_script(doc);
        self.meter.cells.clear();
        // A script stopped by the meter fails with rhai's "terminated", or not at all
        // when that was its last operation.
        match self.meter.take_stop() {
            Some(stop) => Err(stop),
            None => verdict,
        }
    }

    fn run_script(&mut self, doc: &mut Document) -> Result<Verdict, Stop> {
        let failed = |e: PluginError| Stop::Document(e.to_string());
        let map = to_scope_map(doc).map_err(failed)?;
        self.size_limits_for(&map);
        let mut scope = Scope::new();
        scope.push("doc", map);

        self.arm_deadline();
        let result: Dynamic =
            Meter::guard(|| self.engine.eval_ast_with_scope(&mut scope, &self.ast))
                .ok_or_else(|| Stop::Document("the script was stopped".into()))?
                .map_err(|e| failed(PluginError::InvalidInput(error_text(e))))?;

        let map = scope.get_value::<Map>("doc").ok_or_else(|| {
            failed(PluginError::InvalidInput(format!(
                "{NAME}: the script replaced `doc` with a non-map value"
            )))
        })?;
        from_scope_map(&map, doc, &self.meter)?;

        if result.as_bool() == Ok(false) {
            return Ok(Verdict::Drop);
        }
        Ok(Verdict::Keep)
    }
}

/// Run the script over every document, applying `on_error`.
///
/// Synchronous: [`DocumentScriptPlugin::execute`] runs it on a blocking thread so
/// the script never holds an async runtime thread, and heartbeats and cancellation
/// are handled here, between and inside documents.
fn run_all(
    mut runner: Runner,
    docs: Vec<Document>,
    on_error: OnError,
    ctx: &ActivityContext,
) -> Result<Vec<Document>, PluginError> {
    let mut out = Vec::with_capacity(docs.len());
    for (i, mut doc) in docs.into_iter().enumerate() {
        runner.check_step()?;
        if i % HEARTBEAT_EVERY == 0 {
            ctx.heartbeat(format!("document {i}"));
        }
        match runner.run(&mut doc) {
            Ok(Verdict::Keep) => out.push(doc),
            Ok(Verdict::Drop) => {}
            Err(Stop::Step(e)) => return Err(e),
            Err(Stop::Document(e)) => {
                // A script stopped by a cancel or the step budget is not this
                // document's fault.
                runner.check_step()?;
                match on_error {
                    OnError::Fail => {
                        return Err(PluginError::NonRetryable(format!(
                            "{NAME}: document `{}`: {e}",
                            doc.id
                        )));
                    }
                    OnError::Skip => {
                        tracing::warn!(document = %doc.id, error = %e, "{NAME}: dropping document");
                    }
                    OnError::Keep => {
                        tracing::warn!(document = %doc.id, error = %e, "{NAME}: keeping document untouched");
                        out.push(doc);
                    }
                }
            }
        }
        runner.meter.close_document()?;
    }
    Ok(out)
}

/// Run `f` on a thread of its own with a [`depth::STACK`], and wait for it.
///
/// Rhai's values are dropped on it too, so a deeply nested one never reaches a thread
/// with an ordinary stack.
fn on_script_thread<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, PluginError> + Send + 'static,
) -> Result<T, PluginError> {
    std::thread::Builder::new()
        .name(NAME.into())
        .stack_size(depth::STACK)
        .spawn(f)
        .map_err(|e| PluginError::Retryable(format!("{NAME}: cannot start a thread: {e}")))?
        .join()
        .unwrap_or_else(|_| {
            Err(PluginError::NonRetryable(format!(
                "{NAME}: the script engine panicked"
            )))
        })
}

/// Sizes of a map as rhai's data-size check counts them: `(array elements, map
/// entries, string bytes)`, summed over every nested container.
fn map_sizes(map: &Map) -> (usize, usize, usize) {
    let mut total = (0, 0, 0);
    for value in map.values() {
        total.1 += 1;
        add_sizes(&mut total, value);
    }
    total
}

/// Add the sizes of the containers and strings inside `value` to `total`, the way
/// rhai's `calc_data_sizes` does for an element of a map or an array.
fn add_sizes(total: &mut (usize, usize, usize), value: &Dynamic) {
    if let Ok(s) = value.as_immutable_string_ref() {
        total.2 += s.len();
    } else if let Ok(m) = value.as_map_ref() {
        let (a, m, s) = map_sizes(&m);
        total.0 += a;
        total.1 += m;
        total.2 += s;
    } else if let Ok(array) = value.as_array_ref() {
        for v in array.iter() {
            total.0 += 1;
            add_sizes(total, v);
        }
    } else if let Ok(blob) = value.as_blob_ref() {
        total.0 += 1 + blob.len();
    }
}

/// Bind a document as the rhai map the script mutates.
///
/// Built key by key rather than through `serde`: `Document` skips empty `title` and
/// `fields` when it serialises, and a script that cannot count on `doc.fields`
/// existing is unusable.
fn to_scope_map(doc: &Document) -> Result<Map, PluginError> {
    let mut map = Map::new();
    map.insert("id".into(), Dynamic::from(doc.id.clone()));
    map.insert(
        "title".into(),
        match &doc.title {
            Some(t) => Dynamic::from(t.clone()),
            None => Dynamic::UNIT,
        },
    );
    map.insert("content".into(), Dynamic::from(doc.content.clone()));
    map.insert(
        "fields".into(),
        json_to_dynamic(&Value::Object(doc.fields.clone()))?,
    );
    map.insert(
        "meta".into(),
        json_to_dynamic(
            &serde_json::to_value(&doc.meta).map_err(|e| {
                PluginError::NonRetryable(format!("{NAME}: cannot expose meta: {e}"))
            })?,
        )?,
    );
    Ok(map)
}

/// Convert JSON into rhai values.
fn json_to_dynamic(value: &Value) -> Result<Dynamic, PluginError> {
    rhai::serde::to_dynamic(value).map_err(|e| {
        PluginError::NonRetryable(format!("{NAME}: cannot convert to script value: {e}"))
    })
}

/// Reject floats JSON cannot represent, before they are silently turned into `null`, and
/// nesting deeper than [`MAX_OUTPUT_DEPTH`], which later steps could not read back.
///
/// Rhai produces NaN and infinities from ordinary float arithmetic — `x / 0.0` does
/// not raise, unlike integer division — and `serde_json` maps every non-finite float
/// onto `null`. Left alone that writes a null field into the index and reports
/// success, so the conversion refuses instead and the step's `on_error` policy
/// decides what happens to the document.
fn reject_unwritable(value: &Dynamic, name: &str) -> Result<(), PluginError> {
    unwritable(value, 0).map_or(Ok(()), |(path, why)| {
        let place = prefix(MAX_PATH, |out| write!(out, "{name}{path}"));
        Err(PluginError::NonRetryable(match why {
            Unwritable::TooDeep => {
                format!("{NAME}: the document is nested more than {MAX_OUTPUT_DEPTH} levels deep")
            }
            Unwritable::NotFinite(f) => {
                format!("{NAME}: `{place}` is not a finite number ({f})")
            }
        }))
    })
}

/// Longest path to a value in an error.
const MAX_PATH: usize = 500;

/// Why a value cannot be written.
enum Unwritable {
    TooDeep,
    NotFinite(f64),
}

/// The first value inside `value` that cannot be written, and the path to it.
fn unwritable(value: &Dynamic, depth: usize) -> Option<(String, Unwritable)> {
    if depth > MAX_OUTPUT_DEPTH {
        return Some((String::new(), Unwritable::TooDeep));
    }
    if value.is_float() {
        let f = value.as_float().unwrap_or(0.0);
        return (!f.is_finite()).then(|| (String::new(), Unwritable::NotFinite(f)));
    }
    if let Some(map) = value.read_lock::<Map>() {
        return map.iter().find_map(|(k, v)| {
            let (path, why) = unwritable(v, depth + 1)?;
            let path = prefix(MAX_PATH, |out| write!(out, ".{k}{path}"));
            Some((path, why))
        });
    }
    if let Some(array) = value.read_lock::<rhai::Array>() {
        return array.iter().enumerate().find_map(|(i, v)| {
            let (path, why) = unwritable(v, depth + 1)?;
            let path = prefix(MAX_PATH, |out| write!(out, "[{i}]{path}"));
            Some((path, why))
        });
    }
    None
}

/// Convert rhai values back into JSON.
fn dynamic_to_json(value: &Dynamic) -> Result<Value, PluginError> {
    rhai::serde::from_dynamic(value).map_err(|e| {
        PluginError::InvalidInput(format!(
            "{NAME}: script produced a value that is not valid JSON: {e}"
        ))
    })
}

/// Read the mutated map back onto the document.
///
/// `meta` is deliberately not read back: it is provenance the pipeline owns, so the
/// script sees it but cannot rewrite it.
///
/// Every value is converted before any is written, so a failure leaves `doc` exactly
/// as it was: `on_error: keep` promises the document untouched.
fn from_scope_map(map: &Map, doc: &mut Document, meter: &Meter) -> Result<(), Stop> {
    let failed = |e: PluginError| Stop::Document(e.to_string());
    // First of all, it also bounds how deep the next lines go.
    for key in ["id", "title", "content", "fields"] {
        if let Some(v) = map.get(key) {
            reject_unwritable(v, &format!("doc.{key}")).map_err(failed)?;
        }
    }
    let mut size = Size::of_map(map).bytes() as u64;
    meter.check_result(size)?;
    let convert = |value: &Dynamic| dynamic_to_json(value).map_err(failed);
    // A value written where a string goes becomes its JSON text, in which a character
    // can take six bytes: measured and leased before it is built.
    let mut json_text = |value: Value| {
        let mut length = Length {
            bytes: 0,
            max: meter.allowance().saturating_sub(size),
        };
        // Fails past `max` only, and so does the next check.
        let _ = serde_json::to_writer(&mut length, &value);
        size = size.saturating_add(length.bytes);
        meter.check_result(size)?;
        let mut text = Vec::with_capacity(length.bytes as usize);
        serde_json::to_writer(&mut text, &value).map_err(|e| failed(e.into()))?;
        String::from_utf8(text).map_err(|e| Stop::Document(e.utf8_error().to_string()))
    };

    let id = match map.get("id") {
        Some(id) => Some(match convert(id)? {
            Value::String(s) => sanitize_id(prefix_of_id(&s)),
            other => sanitize_id(&prefix(MAX_ID_TEXT, |out| write!(out, "{other}"))),
        }),
        None => None,
    };
    let title = match map.get("title") {
        None => None,
        Some(t) if t.is_unit() => None,
        Some(t) => Some(match convert(t)? {
            Value::String(s) => s,
            other => json_text(other)?,
        }),
    };
    let content = match map.get("content") {
        Some(content) => Some(match convert(content)? {
            Value::String(s) => s,
            Value::Null => String::new(),
            other => json_text(other)?,
        }),
        None => None,
    };
    let fields = match map.get("fields") {
        Some(f) => match convert(f)? {
            Value::Object(o) => o,
            other => {
                return Err(failed(PluginError::InvalidInput(format!(
                    "{NAME}: `doc.fields` must stay a map, got {}",
                    json_type(&other)
                ))));
            }
        },
        None => Default::default(),
    };

    let mut fields = fields;
    for (key, value) in fields.iter_mut() {
        if let Some(original) = doc.fields.get(key) {
            restore_large_integers(value, original);
        }
    }

    if let Some(id) = id {
        doc.id = id;
    }
    doc.title = title;
    if let Some(content) = content {
        doc.content = content;
    }
    doc.fields = fields;
    Ok(())
}

/// Bytes of an id worth reading: [`sanitize_id`] makes one byte of each character and
/// keeps 511.
const MAX_ID_TEXT: usize = 511 * 4;

fn prefix_of_id(id: &str) -> &str {
    &id[..id.floor_char_boundary(MAX_ID_TEXT)]
}

/// Counts what is written to it, until it is more than `max`.
struct Length {
    bytes: u64,
    max: u64,
}

impl std::io::Write for Length {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.bytes += bytes.len() as u64;
        if self.bytes > self.max {
            return Err(std::io::ErrorKind::FileTooLarge.into());
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// What a value is, for an error: never what it holds.
fn json_type(value: &Value) -> &'static str {
    match value {
        Value::Null => "nothing",
        Value::Bool(_) => "a boolean",
        Value::Number(_) => "a number",
        Value::String(_) => "a string",
        Value::Array(_) => "an array",
        Value::Object(_) => "a map",
    }
}

/// Put back the integers above `i64::MAX` the script left alone.
///
/// Rhai integers are i64, so such a u64 reaches the script as a float and would be
/// written back as one (`18446744073709551615` becoming `1.8446744073709552e19`)
/// even when the script never touched it. Wherever the original held such an
/// integer at the same path and the result is the float it was converted to, the
/// original number is restored. A value the script moved to another key, or
/// computed with, stays the float rhai produced.
fn restore_large_integers(new: &mut Value, original: &Value) {
    match (new, original) {
        (Value::Number(n), Value::Number(o)) => {
            if let Some(big) = o.as_u64()
                && big > i64::MAX as u64
                && n.is_f64()
                && n.as_f64() == Some(big as f64)
            {
                *n = o.clone();
            }
        }
        (Value::Object(n), Value::Object(o)) => {
            for (key, value) in n.iter_mut() {
                if let Some(orig) = o.get(key) {
                    restore_large_integers(value, orig);
                }
            }
        }
        (Value::Array(n), Value::Array(o)) => {
            for (value, orig) in n.iter_mut().zip(o) {
                restore_large_integers(value, orig);
            }
        }
        _ => {}
    }
}

/// What the script decided about one document.
enum Verdict {
    /// Keep it, with the script's mutations applied.
    Keep,
    /// Drop it: the script returned `false`.
    Drop,
}

#[async_trait]
impl Plugin for DocumentScriptPlugin {
    fn manifest(&self) -> PluginManifest {
        PluginManifest::new(NAME, env!("CARGO_PKG_VERSION"))
            .description(
                "Runs a sandboxed rhai script over every document: rename and drop fields, \
                 compute new ones from the others, promote a field into title or content, or \
                 return false to filter the document out.",
            )
            .accepts([InputKind::Documents, InputKind::Many])
            .produces(OutputKind::Documents)
            .config_schema(serde_json::json!({
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "additionalProperties": false,
                "required": ["script"],
                "properties": {
                    "script": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Rhai script run once per document. The document is bound as `doc` (id, title, content, fields, and read-only meta); return false to drop it."
                    },
                    "on_error": {
                        "type": "string",
                        "enum": ["fail", "skip", "keep"],
                        "default": "fail",
                        "description": "What a per-document script error does: fail the step, skip that document, or keep it untouched."
                    },
                    "max_ops": {
                        "type": "integer",
                        "minimum": 1,
                        "default": 100000,
                        "description": "Rhai operations one document may use before the script is aborted. Values above 100000000 are clamped to it."
                    },
                    "timeout_ms": {
                        "type": "integer",
                        "minimum": 1,
                        "default": 1000,
                        "description": "Wall-clock milliseconds one document may use before the script is aborted. Values above 30000 are clamped to it."
                    }
                }
            }))
    }

    async fn execute(
        &self,
        ctx: &ActivityContext,
        input: PluginInput,
        config: serde_json::Value,
    ) -> Result<PluginOutput, PluginError> {
        let cfg = Config::parse(config)?;
        let docs = input.into_documents()?;
        let limits = self.limits;
        let ctx = ctx.clone();
        let out = run_blocking(move || {
            on_script_thread(move || {
                let runner = Runner::build(
                    &cfg,
                    STEP_BUDGET,
                    ctx.cancellation_flag(),
                    limits,
                    ctx.memory().clone(),
                )?;
                runner.meter.watch_depth(Gauge::new());
                ctx.check_cancelled()?;
                run_all(runner, docs, cfg.on_error, &ctx)
            })
        })
        .await??;
        Ok(PluginOutput::Documents(out))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};
    use std::sync::atomic::Ordering;

    fn doc(id: &str, content: &str) -> Document {
        Document::with_id(id, content)
    }

    async fn run(docs: Vec<Document>, config: Value) -> Vec<Document> {
        match DocumentScriptPlugin::new()
            .execute(
                &ActivityContext::noop(),
                PluginInput::Documents(docs),
                config,
            )
            .await
            .unwrap()
        {
            PluginOutput::Documents(d) => d,
            other => panic!("expected documents, got {other:?}"),
        }
    }

    async fn try_run(docs: Vec<Document>, config: Value) -> Result<Vec<Document>, PluginError> {
        match DocumentScriptPlugin::new()
            .execute(
                &ActivityContext::noop(),
                PluginInput::Documents(docs),
                config,
            )
            .await?
        {
            PluginOutput::Documents(d) => Ok(d),
            other => panic!("expected documents, got {other:?}"),
        }
    }

    fn script(src: &str) -> Value {
        json!({ "script": src })
    }

    #[tokio::test]
    async fn renames_a_field() {
        let mut d = doc("a", "hello");
        d.fields.insert("prix".into(), json!(10));

        let out = run(
            vec![d],
            script("doc.fields.price = doc.fields.prix; doc.fields.remove(\"prix\");"),
        )
        .await;

        assert_eq!(out.len(), 1);
        assert_eq!(out[0].fields.get("price"), Some(&json!(10)));
        assert!(!out[0].fields.contains_key("prix"));
    }

    #[tokio::test]
    async fn drops_several_fields() {
        let mut d = doc("a", "hello");
        d.fields.insert("keep".into(), json!("yes"));
        d.fields.insert("raw_html".into(), json!("<p>x</p>"));
        d.fields.insert("_internal_ref".into(), json!(7));

        let out = run(
            vec![d],
            script(r#"for k in ["raw_html", "_internal_ref"] { doc.fields.remove(k); }"#),
        )
        .await;

        assert_eq!(out[0].fields.len(), 1);
        assert_eq!(out[0].fields.get("keep"), Some(&json!("yes")));
    }

    #[tokio::test]
    async fn computes_a_field_from_integer_and_float_fields() {
        let mut d = doc("a", "hello");
        d.fields.insert("price".into(), json!(10));
        d.fields.insert("rate".into(), json!(1.2));

        let out = run(
            vec![d],
            script("doc.fields.total = doc.fields.price * doc.fields.rate;"),
        )
        .await;

        let total = out[0].fields.get("total").unwrap().as_f64().unwrap();
        assert!((total - 12.0).abs() < 1e-9, "got {total}");
    }

    #[tokio::test]
    async fn promotes_fields_into_title_and_content() {
        let mut d = doc("a", "");
        d.fields.insert("name".into(), json!("Widget"));
        d.fields.insert("body".into(), json!("a useful widget"));

        let out = run(
            vec![d],
            script("doc.title = doc.fields.name; doc.content = doc.fields.body;"),
        )
        .await;

        assert_eq!(out[0].title.as_deref(), Some("Widget"));
        assert_eq!(out[0].content, "a useful widget");
    }

    #[tokio::test]
    async fn clearing_the_title_leaves_no_title() {
        let mut d = doc("a", "hello");
        d.title = Some("old".into());

        let out = run(vec![d], script("doc.title = ();")).await;

        assert_eq!(out[0].title, None);
    }

    #[tokio::test]
    async fn returning_false_drops_the_document() {
        let out = run(
            vec![doc("a", "   "), doc("b", "kept")],
            script(r#"doc.content.trim(); if doc.content.is_empty() { return false; } true"#),
        )
        .await;

        assert_eq!(out.len(), 1);
        assert_eq!(out[0].id, "b");
    }

    /// Rhai's `trim` takes `&mut self` and returns `()`, so it edits the string in
    /// place rather than returning a trimmed copy. Authors reach for
    /// `doc.content.trim() == ""` and silently get `false`; this pins the behaviour
    /// the docs describe instead.
    #[tokio::test]
    async fn trim_edits_the_string_in_place() {
        let out = run(vec![doc("a", "  padded  ")], script("doc.content.trim();")).await;

        assert_eq!(out[0].content, "padded");
    }

    #[tokio::test]
    async fn a_script_with_no_return_value_keeps_the_document() {
        let out = run(vec![doc("a", "hello")], script("doc.fields.x = 1;")).await;

        assert_eq!(out.len(), 1);
    }

    #[tokio::test]
    async fn a_written_id_is_sanitised() {
        let out = run(vec![doc("a", "hello")], script(r#"doc.id = "a/b c";"#)).await;

        assert_eq!(out[0].id, "a_b_c");
    }

    #[tokio::test]
    async fn meta_is_readable_but_writes_are_discarded() {
        let mut d = doc("a", "hello");
        d.meta.source = Some("upload.csv".into());

        let out = run(
            vec![d],
            script(r#"doc.fields.came_from = doc.meta.source; doc.meta.source = "rewritten";"#),
        )
        .await;

        assert_eq!(out[0].fields.get("came_from"), Some(&json!("upload.csv")));
        assert_eq!(out[0].meta.source.as_deref(), Some("upload.csv"));
    }

    #[tokio::test]
    async fn a_script_that_does_not_compile_is_a_config_error() {
        let err = try_run(vec![doc("a", "hello")], script("doc.fields.x = ;"))
            .await
            .unwrap_err();

        assert!(
            matches!(&err, PluginError::InvalidConfig(m) if m.contains("does not compile")),
            "got {err:?}"
        );
    }

    #[tokio::test]
    async fn an_empty_script_is_a_config_error() {
        let err = try_run(vec![doc("a", "hello")], script("   "))
            .await
            .unwrap_err();

        assert!(
            matches!(&err, PluginError::InvalidConfig(m) if m.contains("must not be empty")),
            "got {err:?}"
        );
    }

    #[tokio::test]
    async fn a_missing_script_is_a_config_error() {
        let err = try_run(vec![doc("a", "hello")], json!({}))
            .await
            .unwrap_err();

        assert!(matches!(err, PluginError::InvalidConfig(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn an_unknown_config_key_is_a_config_error() {
        let err = try_run(vec![doc("a", "hello")], json!({"script": "1", "nope": 1}))
            .await
            .unwrap_err();

        assert!(matches!(err, PluginError::InvalidConfig(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn on_error_fail_names_the_document() {
        let err = try_run(vec![doc("bad-one", "hello")], script("1 / 0"))
            .await
            .unwrap_err();

        assert!(
            matches!(&err, PluginError::NonRetryable(m) if m.contains("bad-one")),
            "got {err:?}"
        );
    }

    #[tokio::test]
    async fn on_error_skip_drops_only_the_failing_document() {
        let mut good = doc("good", "hello");
        good.fields.insert("n".into(), json!(2));
        let bad = doc("bad", "hello");

        let out = try_run(
            vec![bad, good],
            json!({"script": "doc.fields.half = 10 / doc.fields.n;", "on_error": "skip"}),
        )
        .await
        .unwrap();

        assert_eq!(out.len(), 1);
        assert_eq!(out[0].id, "good");
    }

    #[tokio::test]
    async fn on_error_keep_passes_the_failing_document_through_untouched() {
        let mut bad = doc("bad", "hello");
        bad.fields.insert("original".into(), json!(true));

        let out = try_run(
            vec![bad],
            json!({"script": "doc.fields.boom = 1 / 0;", "on_error": "keep"}),
        )
        .await
        .unwrap();

        assert_eq!(out.len(), 1);
        assert_eq!(out[0].fields.get("original"), Some(&json!(true)));
        assert!(!out[0].fields.contains_key("boom"));
    }

    /// The script ran, but reading `doc` back failed after `id`, `title` and
    /// `content` would already have been converted: none of them may stick.
    #[tokio::test]
    async fn on_error_keep_is_untouched_when_the_read_back_fails() {
        let mut bad = doc("a", "hello");
        bad.fields.insert("original".into(), json!(true));

        let out = try_run(
            vec![bad],
            json!({
                "script": r#"doc.id = "other"; doc.title = "New"; doc.content = "changed"; doc.fields = 5;"#,
                "on_error": "keep"
            }),
        )
        .await
        .unwrap();

        assert_eq!(out.len(), 1);
        assert_eq!(out[0].id, "a");
        assert_eq!(out[0].title, None);
        assert_eq!(out[0].content, "hello");
        assert_eq!(out[0].fields.get("original"), Some(&json!(true)));
    }

    #[tokio::test]
    async fn an_endless_loop_is_stopped_by_the_operation_budget() {
        let started = std::time::Instant::now();
        let err = try_run(
            vec![doc("a", "hello")],
            json!({"script": "let i = 0; loop { i += 1; }", "max_ops": 5000, "timeout_ms": 600000}),
        )
        .await
        .unwrap_err();

        // The wall-clock budget is ten minutes here, so only the operation budget
        // can have stopped this — in both the message and the elapsed time.
        assert!(
            matches!(&err, PluginError::NonRetryable(m) if m.contains("Too many operations")),
            "got {err:?}"
        );
        assert!(started.elapsed() < std::time::Duration::from_secs(10));
    }

    #[tokio::test]
    async fn an_endless_loop_is_stopped_by_the_wall_clock_budget() {
        let started = std::time::Instant::now();
        let err = try_run(
            vec![doc("a", "hello")],
            json!({"script": "let i = 0; loop { i += 1; }", "max_ops": 4000000000u64, "timeout_ms": 50}),
        )
        .await
        .unwrap_err();

        // Four billion operations would take far longer than this test allows, so
        // only the deadline can have stopped it.
        assert!(
            matches!(&err, PluginError::NonRetryable(m) if m.contains("Script terminated")),
            "got {err:?}"
        );
        assert!(
            started.elapsed() < std::time::Duration::from_secs(10),
            "took {:?}, the deadline did not fire",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn each_document_gets_a_fresh_deadline() {
        let runner =
            Runner::new(&Config::parse(json!({"script": "1", "timeout_ms": 50})).unwrap()).unwrap();

        runner.arm_deadline();
        let first = runner.meter.clock.deadline();
        std::thread::sleep(std::time::Duration::from_millis(20));
        runner.arm_deadline();
        let second = runner.meter.clock.deadline();

        assert!(
            second > first,
            "arming again must move the deadline forward, {first} -> {second}"
        );
    }

    #[tokio::test]
    async fn a_slow_document_does_not_eat_the_next_one_s_budget() {
        // Each document burns most of its own budget. With one shared deadline the
        // second document would be terminated; with a fresh one per document both
        // finish.
        let out = try_run(
            vec![doc("a", "hello"), doc("b", "hello")],
            json!({
                "script": "let i = 0; while i < 200000 { i += 1; } doc.fields.n = i;",
                "timeout_ms": 10000,
                "max_ops": 4000000000u64
            }),
        )
        .await
        .unwrap();

        assert_eq!(out.len(), 2);
        assert_eq!(out[1].fields.get("n"), Some(&json!(200000)));
    }

    /// Budgets are tenant-authored: without a ceiling `u64::MAX` for both made a
    /// `loop {}` run for centuries.
    #[test]
    fn budgets_are_clamped_to_server_ceilings() {
        let runner = Runner::new(
            &Config::parse(json!({
                "script": "1",
                "max_ops": u64::MAX,
                "timeout_ms": u64::MAX
            }))
            .unwrap(),
        )
        .unwrap();

        assert_eq!(runner.engine.max_operations(), MAX_OPS_CEILING);
        assert_eq!(runner.timeout_ms, MAX_TIMEOUT_MS);

        // Values under the ceiling are kept as configured.
        let runner = Runner::new(
            &Config::parse(json!({"script": "1", "max_ops": 5000, "timeout_ms": 50})).unwrap(),
        )
        .unwrap();
        assert_eq!(runner.engine.max_operations(), 5000);
        assert_eq!(runner.timeout_ms, 50);
    }

    fn cancellable_context() -> (ActivityContext, Arc<std::sync::atomic::AtomicBool>) {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        // Keep the receiver alive for the whole test so heartbeats have somewhere to go.
        std::mem::forget(rx);
        let flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let job_id = ActivityContext::noop().job_id();
        let ctx = ActivityContext::new(job_id, "script", 1, tx, Arc::clone(&flag));
        (ctx, flag)
    }

    /// A cancel must stop a script that is still running, not wait for it to use
    /// up its own budget.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancellation_stops_a_running_script() {
        let (ctx, flag) = cancellable_context();
        std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(200));
            flag.store(true, Ordering::Relaxed);
        });

        let started = std::time::Instant::now();
        let err = DocumentScriptPlugin::new()
            .execute(
                &ctx,
                PluginInput::Documents(vec![doc("a", "x")]),
                json!({
                    "script": "let i = 0; loop { i += 1; }",
                    "max_ops": 4000000000u64,
                    "timeout_ms": 5000,
                    "on_error": "keep"
                }),
            )
            .await
            .unwrap_err();

        assert!(matches!(err, PluginError::Cancelled), "got {err:?}");
        assert!(
            started.elapsed() < std::time::Duration::from_secs(3),
            "took {:?}",
            started.elapsed()
        );
    }

    /// A running script must not hold the async runtime: other tasks on the same
    /// (here single-threaded) runtime keep making progress meanwhile.
    #[tokio::test(flavor = "current_thread")]
    async fn a_running_script_does_not_block_the_runtime() {
        let ticks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = Arc::clone(&ticks);
        let ticker = tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                counter.fetch_add(1, Ordering::Relaxed);
            }
        });

        let out = try_run(
            vec![doc("a", "x")],
            json!({
                "script": "let i = 0; loop { i += 1; }",
                "max_ops": 4000000000u64,
                "timeout_ms": 300,
                "on_error": "keep"
            }),
        )
        .await
        .unwrap();
        ticker.abort();

        assert_eq!(out.len(), 1);
        let ticks = ticks.load(Ordering::Relaxed);
        assert!(ticks >= 5, "the runtime only ticked {ticks} times");
    }

    /// A per-document budget alone still lets documents x timeout run; the whole
    /// step has its own, and running out of it fails the step whatever `on_error`
    /// says instead of skipping every remaining document.
    #[test]
    fn the_step_budget_fails_the_step() {
        let cfg = Config::parse(json!({
            "script": "let i = 0; loop { i += 1; }",
            "max_ops": 4000000000u64,
            "timeout_ms": 10000,
            "on_error": "skip"
        }))
        .unwrap();
        let runner = Runner::with_step_budget(&cfg, std::time::Duration::from_millis(200)).unwrap();

        let started = std::time::Instant::now();
        let err = run_all(
            runner,
            vec![doc("a", "x"), doc("b", "x"), doc("c", "x")],
            cfg.on_error,
            &ActivityContext::noop(),
        )
        .unwrap_err();

        assert!(
            matches!(&err, PluginError::NonRetryable(m) if m.contains("step budget")),
            "got {err:?}"
        );
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
    }

    #[tokio::test]
    async fn scripts_cannot_import_modules() {
        let err = try_run(vec![doc("a", "hello")], script(r#"import "std" as s;"#))
            .await
            .unwrap_err();

        assert!(matches!(err, PluginError::InvalidConfig(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn many_input_is_flattened() {
        let out = match DocumentScriptPlugin::new()
            .execute(
                &ActivityContext::noop(),
                PluginInput::Many(vec![
                    PluginOutput::Documents(vec![doc("a", "hello")]),
                    PluginOutput::Documents(vec![doc("b", "world")]),
                ]),
                script("doc.fields.seen = true;"),
            )
            .await
            .unwrap()
        {
            PluginOutput::Documents(d) => d,
            other => panic!("expected documents, got {other:?}"),
        };

        assert_eq!(out.len(), 2);
        assert!(
            out.iter()
                .all(|d| d.fields.get("seen") == Some(&json!(true)))
        );
    }

    /// A float that JSON cannot represent must not reach the index. Rhai produces
    /// NaN and infinities from ordinary float arithmetic (`x / 0.0`), and
    /// `serde_json` turns every one of them into `null` — so without this check a
    /// divide-by-zero silently writes a null field instead of failing.
    #[tokio::test]
    async fn a_non_finite_number_is_an_error_not_a_null() {
        for expr in ["0.0/0.0", "1.0/0.0", "-1.0/0.0"] {
            let err = try_run(
                vec![doc("a", "x")],
                script(&format!("doc.fields.v = {expr};")),
            )
            .await
            .unwrap_err();

            assert!(
                matches!(&err, PluginError::NonRetryable(m) if m.contains("not a finite number")),
                "{expr} gave {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_non_finite_number_nested_in_a_field_is_caught() {
        let err = try_run(
            vec![doc("a", "x")],
            script("doc.fields.stats = #{ ratios: [1.0, 1.0/0.0] };"),
        )
        .await
        .unwrap_err();

        assert!(
            matches!(&err, PluginError::NonRetryable(m) if m.contains("not a finite number")),
            "got {err:?}"
        );
    }

    #[tokio::test]
    async fn ordinary_floats_still_round_trip() {
        let out = run(vec![doc("a", "x")], script("doc.fields.v = 10.0 / 4.0;")).await;

        assert_eq!(out[0].fields.get("v"), Some(&json!(2.5)));
    }

    /// Set in the child process [`print_and_debug_do_not_reach_stdout`] spawns.
    const PRINT_CHILD_ENV: &str = "DOCUMENT_SCRIPT_PRINT_CHILD";
    const PRINT_MARKER: &str = "forged-log-line-7f3a";

    /// Runs only inside the child process: a script that prints and debugs.
    #[tokio::test]
    async fn print_and_debug_child() {
        if std::env::var_os(PRINT_CHILD_ENV).is_none() {
            return;
        }
        let out = run(
            vec![doc("a", "x")],
            script(&format!(
                r#"print("{PRINT_MARKER}"); debug("{PRINT_MARKER}"); true"#
            )),
        )
        .await;
        assert_eq!(out.len(), 1);
    }

    /// Tenant scripts must not write to the worker's stdout, where they would
    /// interleave forged lines with the structured logs. Rhai's default `print` and
    /// `debug` handlers `println!`, so this runs the script in a child test process
    /// without output capture and checks what reached its stdout.
    #[test]
    fn print_and_debug_do_not_reach_stdout() {
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::print_and_debug_child",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(PRINT_CHILD_ENV, "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(out.status.success(), "child failed: {stdout}");
        assert!(
            stdout.contains("1 passed"),
            "the child test did not run: {stdout}"
        );
        assert!(
            !stdout.contains(PRINT_MARKER),
            "script output reached stdout: {stdout}"
        );
    }

    /// Rhai integers are i64, so a u64 above `i64::MAX` reaches the script as a
    /// float. One the script never touched must still come back as the same integer.
    #[tokio::test]
    async fn untouched_integers_above_i64_max_round_trip() {
        let big = json!(18446744073709551615u64);
        let mut d = doc("a", "x");
        d.fields.insert("snowflake".into(), big.clone());
        d.fields.insert(
            "nested".into(),
            json!({"b": big.clone(), "list": [1, big.clone()]}),
        );

        let out = run(
            vec![d],
            script("doc.fields.seen = true; doc.fields.nested.c = 1;"),
        )
        .await;

        assert_eq!(out[0].fields.get("snowflake"), Some(&big));
        assert_eq!(out[0].fields["nested"]["b"], big);
        assert_eq!(out[0].fields["nested"]["list"], json!([1, big.clone()]));
        assert_eq!(out[0].fields["nested"]["c"], json!(1));
        assert_eq!(out[0].fields["seen"], json!(true));
    }

    #[tokio::test]
    async fn a_large_integer_the_script_rewrites_is_not_restored() {
        let mut d = doc("a", "x");
        d.fields.insert("n".into(), json!(18446744073709551615u64));

        let out = run(vec![d], script("doc.fields.n = 2.5;")).await;

        assert_eq!(out[0].fields["n"], json!(2.5));
    }

    /// The size caps bound what a script builds, not the document it was handed:
    /// rhai checks the whole `doc` map after every assignment into it and the whole
    /// string after every method call on it.
    #[tokio::test]
    async fn a_large_document_is_not_rejected_by_the_size_caps() {
        let big = "x".repeat(600 * 1024);
        let mut d = doc("a", &big);
        d.fields.insert("name".into(), json!("Widget"));

        let out = try_run(vec![d.clone()], script("doc.title = doc.fields.name;"))
            .await
            .unwrap();
        assert_eq!(out[0].title.as_deref(), Some("Widget"));
        assert_eq!(out[0].content, big);

        let out = try_run(vec![d], script("doc.content.trim();"))
            .await
            .unwrap();
        assert_eq!(out[0].content, big);

        let mut d = doc("b", "x");
        d.fields
            .insert("links".into(), json!(vec!["l"; MAX_ARRAY_SIZE + 1]));
        let out = try_run(vec![d], script("doc.fields.x = 1;")).await.unwrap();
        assert_eq!(out[0].fields["x"], json!(1));
    }

    #[tokio::test]
    async fn a_script_still_cannot_build_an_oversized_string() {
        let err = try_run(
            vec![doc("a", "x")],
            script("let s = \"xxxxxxxx\"; loop { s += s; }"),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, PluginError::NonRetryable(m) if m.contains("too large")),
            "got {err:?}"
        );

        // On a large document the headroom is the same fixed cap, not a multiple.
        let err = try_run(
            vec![doc("a", &"x".repeat(600 * 1024))],
            script("doc.content += doc.content;"),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, PluginError::NonRetryable(m) if m.contains("too large")),
            "got {err:?}"
        );
    }

    #[tokio::test]
    async fn manifest_is_correct() {
        let m = DocumentScriptPlugin::new().manifest();

        assert_eq!(m.name, NAME);
        assert_eq!(m.accepts, vec![InputKind::Documents, InputKind::Many]);
        assert_eq!(m.produces, OutputKind::Documents);
        assert!(!m.description.is_empty());
        let props = m.config_schema["properties"].as_object().unwrap();
        for key in ["script", "on_error", "max_ops", "timeout_ms"] {
            assert!(props.contains_key(key), "schema missing {key}");
        }
        assert_eq!(
            m.config_schema["required"],
            json!(["script"]),
            "script must be required"
        );
    }

    /// Evaluates `src` on an engine without the replacements.
    fn stock(src: &str) -> String {
        Engine::new()
            .eval::<Dynamic>(src)
            .map_or_else(|e| format!("error: {e}"), |v| format!("{v:?}"))
    }

    #[test]
    fn the_replaced_functions_answer_as_rhai_does() {
        let runner = Runner::new(&Config::parse(script("1")).unwrap()).unwrap();
        let ours = |src: &str| {
            runner
                .engine
                .eval::<Dynamic>(src)
                .map_or_else(|e| format!("error: {e}"), |v| format!("{v:?}"))
        };
        let mut scripts = vec![
            r#"[1, 2.5, 1.0, "a\"b", 'c', (), true, [1, #{}], #{b: "x", a: [1]}].to_string()"#
                .into(),
            r#"[1, 2.5, 1.0, "a\"b", 'c', (), true, [1, #{}]].to_debug()"#.into(),
            r#"#{b: "x\n", "a b": [1, #{c: ()}], f: 1e30}.to_string()"#.into(),
            r#"#{b: "x\n", "a b": [1, #{c: ()}]}.to_debug()"#.into(),
            r#"[].to_string() + #{}.to_string()"#.into(),
            r#""" + [1, "a"] + #{a: 1}"#.into(),
            r#"`${[1, "a"]} ${#{a: 'x'}}`"#.into(),
            r#"let s = "a"; s += [1]; s"#.into(),
            r#"[1, "a"] + "b""#.into(),
            r#"#{b: "x\n", a: [1, #{c: ()}], f: 1.5}.to_json()"#.into(),
            r#"let s = "a\"b\n\u0001é\\"; s.to_debug() + [s].to_debug() + #{s: [s]}.to_json()"#
                .into(),
            r#"debug("a"); "".to_debug()"#.into(),
            r#"#{a: #{b: [[], #{}, 'c', true, (), 1.0, 1e30, -2]}, "k\"": Fn("f")}.to_json()"#
                .into(),
            r#"let b = blob(3, 7); [b].to_debug() + #{b: b}.to_json()"#.into(),
            r#"[Fn("f"), 1..3].to_string()"#.into(),
            r#"[1, 2, 3].map(|v| v * 2)"#.into(),
            r#"[1, 2, 3].map(|v, i| v * i)"#.into(),
            r#"[1, 2, 3].map(|| this + 1)"#.into(),
            r#"["ab", "c"].map(Fn("len"))"#.into(),
            r#"[1].map(|a, b, c, d| 1)"#.into(),
            r#"[].map(|v| v)"#.into(),
            r#"#{a: 1, b: 2}.map(|k, v| k + v)"#.into(),
            r#"#{a: 1, b: 2}.map(|k| this + k)"#.into(),
            r#"[1, 2, 3].zip([4, 5], |a, b| a * b)"#.into(),
            r#"[1, 2].zip([4, 5], |a, b, i| a * b + i)"#.into(),
            r#"parse_json("{\"a\": [1, {\"b\": \"x,[{\"}], \"c\": null, \"d\": 1.5}")"#.into(),
            r#"parse_json("{\"a\": ")"#.into(),
            r#""a b  c".split()"#.into(),
            r#""  ".split()"#.into(),
            r#""abcd".split(2)"#.into(),
            r#""abcd".split(-1)"#.into(),
            r#""héé".to_chars()"#.into(),
            r#""".to_chars()"#.into(),
        ];
        for s in ["", "a", "a,b,,c", ",", "é,é"] {
            for by in [r#"",""#, "','", r#""""#, r#""zz""#, "'é'"] {
                for f in ["split", "split_rev"] {
                    scripts.push(format!(r#""{s}".{f}({by})"#));
                    for n in [-1, 0, 1, 2, 9] {
                        scripts.push(format!(r#""{s}".{f}({by}, {n})"#));
                    }
                }
                for to in [r#""""#, r#""xy""#, "'z'"] {
                    scripts.push(format!(r#"let s = "{s}"; s.replace({by}, {to}); s"#));
                }
            }
        }
        for src in scripts {
            assert_eq!(ours(&src), stock(&src), "{src}");
        }
    }

    #[tokio::test]
    async fn a_script_out_of_memory_goes_through_on_error() {
        let hungry = r#"
            if doc.id == "bad" {
                let keep = #{}; let i = 0;
                loop { let a = []; a.pad(5000, i); keep["k" + i] = a; i += 1; }
            }
            doc.title = "seen";
        "#;
        let docs = || vec![doc("bad", "x"), doc("good", "x")];
        let config = |on_error: &str| json!({"script": hungry, "on_error": on_error, "max_ops": 10_000_000, "timeout_ms": 30_000});
        let err = try_run(docs(), config("fail")).await.unwrap_err();
        assert!(
            matches!(&err, PluginError::NonRetryable(m) if m.contains("64 MiB of memory") && m.contains("`bad`")),
            "{err:?}"
        );
        let out = run(docs(), config("skip")).await;
        assert_eq!(out.len(), 1);
        // The document after it starts with a clean slate.
        assert_eq!(out[0].title.as_deref(), Some("seen"));
        let out = run(docs(), config("keep")).await;
        assert_eq!((out.len(), out[0].title.as_deref()), (2, None));
    }

    #[tokio::test]
    async fn ordinary_scripts_on_large_documents_are_not_stopped() {
        let mut d = doc("big", &"word ".repeat(4_000_000));
        d.fields.insert("n".into(), json!(vec![1; 300_000]));
        let out = run(
            vec![d],
            json!({"script": "let copy = doc; copy.content.make_upper(); doc.content = copy.content; \
                              doc.fields.count = doc.fields.n.len();",
                   "timeout_ms": 30_000}),
        )
        .await;
        assert!(out[0].content.starts_with("WORD"));
        assert_eq!(out[0].fields.get("count"), Some(&json!(300_000)));
    }

    #[tokio::test]
    async fn documents_may_not_grow_past_the_worker_s_limit() {
        let grow =
            r#"let s = "x"; s.pad(1000, 'x'); s.replace("x", "yyyyyyyyyy"); doc.content = s;"#;
        let docs = || (0..500).map(|i| doc(&format!("d{i}"), "x")).collect();
        let run = |max_decoded_bytes, on_error| {
            let plugin = DocumentScriptPlugin::new().with_limits(DecodeLimits {
                max_decoded_bytes,
                ..Default::default()
            });
            async move {
                plugin
                    .execute(
                        &ActivityContext::noop(),
                        PluginInput::Documents(docs()),
                        json!({"script": grow, "on_error": on_error}),
                    )
                    .await
            }
        };
        // `on_error` is about one document; this is the step.
        let err = run(2_000_000, "skip").await.unwrap_err();
        assert!(
            matches!(&err, PluginError::InvalidInput(m) if m.contains("PARSER_MAX_DECODED_MB")),
            "{err:?}"
        );
        run(20_000_000, "skip").await.unwrap();
    }

    #[tokio::test]
    async fn the_memory_of_a_script_is_drawn_from_the_worker_s() {
        let pool =
            meili_ingest_plugin_sdk::MemoryPool::with_wait(64 << 20, Duration::from_millis(20));
        // 200 arrays of 5,000 values take about 16 MB.
        let run = || async {
            let ctx = ActivityContext::noop().with_memory(pool.lease(Arc::default()));
            DocumentScriptPlugin::new()
                .execute(
                    &ctx,
                    PluginInput::Documents(vec![doc("a", "x")]),
                    json!({"script": "let keep = #{}; \
                                      for i in 0..200 { let a = []; a.pad(5000, i); keep[\"k\" + i] = a; }",
                           "on_error": "skip"}),
                )
                .await
                .map(|_| pool.used())
        };
        assert!(run().await.unwrap() >= 16_000_000);
        // Other steps hold the rest: this one is retried, whatever `on_error` says.
        let neighbour = pool.lease(Arc::default());
        neighbour.grow_blocking(56 << 20).unwrap();
        let err = run().await.unwrap_err();
        assert!(err.is_retryable(), "{err:?}");
    }

    #[tokio::test]
    async fn an_oversized_script_is_refused() {
        let err = try_run(vec![doc("a", "x")], script(&"1;".repeat(MAX_SCRIPT_BYTES)))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, PluginError::InvalidConfig(m) if m.contains("over the 262144 allowed")),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn functions_without_captures_still_work() {
        let mut d = doc("a", "x");
        d.fields.insert("n".into(), json!([1, 2, 3]));
        let out = run(
            vec![d],
            script(
                "fn twice(x) { x * 2 } \
                 doc.fields.n = doc.fields.n.filter(|v| v > 1).map(|v| twice(v));",
            ),
        )
        .await;
        assert_eq!(out[0].fields.get("n"), Some(&json!([4, 6])));
    }

    fn tags() -> Document {
        let mut d = doc("a", "x");
        d.fields.insert("tags".into(), json!(["a", "b"]));
        d
    }

    #[tokio::test]
    async fn a_callback_may_read_the_variables_around_it() {
        for (src, field, expected) in [
            (
                r#"let bad = "b"; doc.fields.t = doc.fields.tags.filter(|t| t != bad);"#,
                "t",
                json!(["a"]),
            ),
            (
                r#"let pre = "p-"; doc.fields.t = doc.fields.tags.map(|t| pre + t);"#,
                "t",
                json!(["p-a", "p-b"]),
            ),
            (
                r#"let ban = ["a"]; doc.fields.tags.retain(|t| !(t in ban));"#,
                "tags",
                json!(["b"]),
            ),
            (
                "let sum = 0; doc.fields.tags.for_each(|| sum += 1); doc.fields.n = sum;",
                "n",
                json!(2),
            ),
            (
                // Nested, and a captured variable in the document.
                r#"let all = [["a", "c"], ["b"]]; let seen = [];
                   doc.fields.t = all.map(|l| l.filter(|t| { seen.push(t); t != "c" }));
                   doc.fields.seen = seen;"#,
                "seen",
                json!(["a", "c", "b"]),
            ),
            (
                // A function kept in a variable is fine as long as it is only called.
                r#"let mark = |t| t + "!"; let end = "?";
                   doc.fields.t = doc.fields.tags.map(|t| mark.call(t) + end);"#,
                "t",
                json!(["a!?", "b!?"]),
            ),
            (
                r#"fn mark(t) { t + "!" } let end = "?";
                   doc.fields.t = doc.fields.tags.map(|t| switch t { "a" => end, _ => mark(t) });"#,
                "t",
                json!(["?", "b!"]),
            ),
            (
                // Reads nothing: may be kept anywhere, as before.
                "let f = #{up: |v| v + 1}; doc.fields.n = f.up(1);",
                "n",
                json!(2),
            ),
        ] {
            let out = run(vec![tags()], script(src)).await;
            assert_eq!(out[0].fields.get(field), Some(&expected), "{src}");
        }
    }

    /// The cells of captured variables are the plugin's own: scripts must not tell.
    #[test]
    fn captured_variables_behave_as_in_rhai() {
        for src in [
            // Kept in a variable, an array, a map, another function; passed and returned.
            "let x = 1; let f = |v| v + x; x = 10; [f.call(1), x]",
            "let x = 1; let f = || { x += 1; x }; f.call(); f.call(); x",
            "let x = 1; let f = #{up: |v| v + x}; x = 5; f.up(1)",
            "let fs = []; for i in 0..3 { fs.push(|v| v * i); } fs.map(|f| f.call(10))",
            "let x = 2; let f = |v| v * x; let g = |v| f.call(v) + 1; x = 3; g.call(5)",
            "fn apply(f, v) { f.call(v) } let k = 3; apply(|v| v + k, 2)",
            "fn adder(n) { |v| v + n } let a = adder(1); let b = adder(2); [a.call(1), b.call(1)]",
            "let k = 1; [1, 2].map(if k == 1 { |v| v + k } else { |v| v - k })",
            "let m = #{n: 1}; m.f = || m.n; m.n = 2; m.f.call()",
            "let o = #{n: 1}; o.add = |v| this.n += v; o.add(2); o.n",
            "let x = 1; let f = loop { break || x; }; x = 2; f.call()",
            "let x = 1; let m = [].reduce(|a, b| a, || x); x = 2; m.call()",
            "let x = 1; let f = |v| x == v; f.to_string().len() > 0 && is_shared(x)",
            // A variable of the same name in an inner scope, and one left behind.
            "let x = 1; let f = || x; { let x = 2; let g = || x; x = 3; [f.call(), g.call(), x] }",
            "let x = 1; let f = || x; let x = 2; [f.call(), x]",
            "let out = []; for v in [1, 2] { let y = v; let f = || y; y += 1; out.push(f.call()); } out",
            // Constants, with variables declared after them.
            "const K = 2; let a = [1]; const L = [3]; let b = #{c: 1}; let f = |v| v + K; \
             b.c = f.call(1); a.push(L.len); [a, b, K, L]",
            "const S = []; [1, 1, 2].filter(|v| if v in S { false } else { S.push(v); true })",
            "const S = []; let z = 1; let f = |v| S.push(v); f.call(1); f.call(2); z += 1; [S, z]",
            "let x = 1; const K = 2; let f = || x + K; let g = || x - K; x = 5; [f.call(), g.call()]",
            "fn f() { const K = 1; let y = 2; let g = |v| v + K + y; y = 3; g.call(1) } [f(), f()]",
            // Errors.
            "let a = [1, 2]; a.for_each(|v| a.push(v)); a",
            "let x = 1; let f = || y; f.call()",
            "let x = 0; try { [1].map(|v| v / x) } catch (e) { x = 7; } x",
            "let x = 5; let f = |v| switch v { 5 => x, _ => 0 }; [f.call(5), f.call(1)]",
            "let x = 5; let f = || x; switch f { 1 => 1, _ => 2 }",
        ] {
            assert_as_in_rhai(src);
            let mut runner = Runner::new(&Config::parse(script(src)).unwrap()).unwrap();
            runner.run(&mut tags()).ok();
        }
    }

    /// Run `src` in the plugin's engine, and in rhai's as it comes.
    fn assert_as_in_rhai(src: &str) {
        let runner = Runner::new(&Config::parse(script(src)).unwrap()).unwrap();
        let ours = runner
            .engine
            .eval_ast::<Dynamic>(&runner.ast)
            .map_or_else(|e| format!("error: {e}"), |v| format!("{v:?}"));
        assert_eq!(ours, stock(src), "{src}");
    }

    /// Next to functions that read variables, a `switch` is compiled in another way.
    #[test]
    fn switches_inside_each_other_do_not_take_minutes_to_compile() {
        let nested = |value: &str, levels: usize| {
            let values: Vec<_> = (0..20).map(|n| n.to_string()).collect();
            let case = format!("switch {value} {{ {} => ", values.join(" | "));
            format!("{}1{}", case.repeat(levels), ", _ => 0 }".repeat(levels))
        };
        let compile = |script: &str| {
            let cfg = serde_json::from_value(json!({ "script": script })).unwrap();
            Runner::new(&cfg)
        };
        // Rhai's optimizer goes through the first one too.
        for value in ["1", "doc.fields.n"] {
            compile(&nested(value, 4)).unwrap();
            let began = std::time::Instant::now();
            let error = compile(&nested(value, 9)).map(|_| ()).unwrap_err();
            assert!(error.to_string().contains("inside each other"), "{error}");
            assert!(began.elapsed() < Duration::from_secs(20));
        }
    }

    #[test]
    fn a_switch_behaves_as_in_rhai_next_to_functions() {
        const F: &str = "let k = 1; let f = |v| v + k;";
        for value in [
            "1",
            "-k",
            "!(k == 1)",
            "'c'",
            "\"s\"",
            "()",
            "2.5",
            "k",
            "k + 1",
            "k * 2 - 1",
            "k == 1",
            "k == 2 || k == 1",
            "k == 1 && k == 2",
            "k | 2",
            "k ^ 3 ^ 1",
            "k ^ 3 | 4",
            "() ?? k",
            "k in [1]",
            "k << 1 | 1",
            "[1, 2]",
            "#{a: 1}",
            "#{a: [f]}",
            "[1, f]",
            "f",
            "f.call(1)",
            "|x| x",
            "|| k",
            "[|x| x]",
            "{ let z = 2; z }",
            "(k)",
            "0..3",
            "0..=k",
            "if k == 1 { 2 } else { 3 }",
            "if k == 2 { 2 } else { f }",
            "[1, 2][k]",
            "#{a: 2}.a",
            "switch k { 1 => 2, _ => 3 }",
            "switch f { 1 => 2, _ => 3 }",
            "`${k}`",
            "`${switch k { 1 => \"s\", _ => k }}`",
            "loop { break switch k { 1 => 2, _ => 3 }; }",
            // Errors, and where they are.
            "k / 0",
            "missing",
            "'c' ^ 1",
            "() | 1",
            "f ^ 1",
        ] {
            assert_as_in_rhai(&format!(
                "{F} switch {value} {{ 1 => 'a', 2 if k == 1 => 'b', 3 | 4 => 'd', \
                 true => 'e', \"s\" => 'f', 'c' => 'g', () => 'h', [1, 2] => 'i', \
                 #{{a: 1}} => 'j', 2.5 => 'k', 5..9 => 'c', _ => 'z' }}"
            ));
            assert_as_in_rhai(&format!("{F} switch {value} {{ 1 => 'a', 2 => missing }}"));
        }
        for src in [
            // Where a `switch` can be, and texts that look like one.
            "switch(k){1=>2,_=>3}",
            "let x=switch k{1=>f.call(1),_=>3};x",
            "let s = \"switch k { }\"; /* switch */ let t = `switch ${switch k { 1 => s, _ => 2 }} switch`; t",
            "let a = 7; let s = `line\nswitch é ${switch a { 7 => \"é\", _ => 2 }}\n`; s + switch a { 7 => 1, _ => 2 }",
            "// switch\r\n\tlet e = \"é\"; \tswitch e { \"é\" => 1, _ => 2 }",
            "let a = 1; [a, switch a { 1 => switch a { 1 => a + 1, _ => 0 }, _ => a }, a]",
            "fn g(v) { switch v { 1 => 2, _ => return switch v { 3 => 4, _ => 5 } } } [g(1), g(3), g(6)]",
            "[1, 2, 3].map(|v| switch v { 1 => k + 0, 2 => f.call(v), _ => 0 })",
            "[1, 2, 3].filter(|v| switch v % 2 { 0 => false, _ => v > k })",
            "let o = #{n: 1}; o.act = || switch this.n { 1 => \"one\", _ => k }; o.act()",
            "for i in 0..switch k { 1 => 3, _ => 0 } { k += i; } k",
            "while switch k { 5 => false, _ => true } { k += 1; } k",
            "try { switch k { 1 => throw 5, _ => 0 } } catch (e) { switch e { 5 => 6, _ => 7 } }",
            "switch true { true if k > 1 => 1, true if k == 1 => 2, _ => 3 }",
            "const C = 1; switch C { 1 => 2, _ => 3 }",
            // Rhai goes through a case once per value it has.
            "switch k { 1 | 2 => switch k { 1 => 'a', _ => 'b' }, _ => 'c' }",
            "switch k { 0..5 => switch k { 7 | 0..=3 => switch f { 1 => 'a', _ => 'b' }, _ => 'c' }, _ => 'd' }",
            "switch k { 1 | 2 | 3..9 if switch k { 1 => true, _ => false } => 'a', _ => 'b' }",
            "fn g(v) { switch v { \"a\" | \"b\" => switch v { \"a\" => 1, _ => 2 }, _ => 3 } } [g(\"a\"), g(\"b\"), g(1)]",
            "switch k { 1 => 2 }\n+ missing",
            "f.call(switch k { 1 => 2, _ => 3 }); k = switch k { 1 => 9, _ => 3 }; k",
            "k += switch k { 1 => 9, _ => 3 }; do { k += 1; } while switch k { 11 => true, _ => false }; k",
        ] {
            assert_as_in_rhai(&format!("{F} {src}"));
        }
    }

    #[tokio::test]
    async fn the_error_of_a_switch_names_a_function_as_rhai_does() {
        let src = "let k = 1; let f = |v| v + k; switch f || true { true => 1, _ => 2 }";
        let error = try_run(vec![tags()], script(src)).await.unwrap_err();
        let error = error.to_string();
        assert!(error.contains("Fn (expecting bool)"), "{error}");
    }

    /// Rhai does not tell positions past 65,535.
    #[test]
    fn a_switch_may_be_far_on_a_line() {
        let start = "let k = 1; let f = |v| v + k; let s = `é ${k} , ; ${f.call(k)}`;";
        let far = "k += 1; s += `, ${k % 7};`; ".repeat(6_000);
        let end = "[s.len, switch k { 6001 => 'a', _ => k }, switch f { 1 => 2, _ => 3 }]";
        let src = format!("{start} {far} {end}");
        let runner = Runner::new(&Config::parse(script(&src)).unwrap()).unwrap();
        let ours = runner.engine.eval_ast::<Dynamic>(&runner.ast).unwrap();
        assert_eq!(format!("{ours:?}"), stock(&src));
    }

    /// The functions it keeps have nothing to do with the `switch`.
    #[tokio::test]
    async fn a_script_with_a_switch_may_keep_many_functions() {
        let mut d = tags();
        let items = (0..3_000).map(|i| json!({"name": format!("n{i}"), "price": i}));
        d.fields.insert("items".into(), items.collect());
        d.fields.insert("status".into(), json!("draft"));
        let src = r#"let formats = #{};
            for item in doc.fields.items { let p = item.price; formats[item.name] = |n| p * n; }
            doc.fields.total = formats.n2999.call(2);
            doc.fields.kind = switch doc.fields.status { "draft" => "hidden", _ => "visible" };"#;
        let out = run(vec![d], script(src)).await;
        assert_eq!(out[0].fields.get("kind"), Some(&json!("hidden")));
        assert_eq!(out[0].fields.get("total"), Some(&json!(5998)));
    }

    #[test]
    fn values_compare_as_in_rhai() {
        let values = [
            "()",
            "1",
            "1.0",
            "2",
            "\"a\"",
            "'a'",
            "[]",
            "#{}",
            "[1]",
            "[1.0]",
            "[1, 2]",
            "[[1], #{a: [2]}]",
            "[[1], #{a: [3]}]",
            "[\"a\", ()]",
            "['a', ()]",
            "#{a: 1}",
            "#{b: 1}",
            "#{a: \"1\"}",
            "#{a: 1, b: [2]}",
            "[#{a: 1}]",
            "[#{a: \"1\"}]",
            "[Fn(\"f\")]",
            "[Fn(\"g\")]",
            "#{a: Fn(\"f\")}",
            "[true]",
            "[0..2]",
            "[blob(2)]",
            // What nothing compares, further down.
            "[[Fn(\"f\")]]",
            "[[0..2]]",
            "[[0..=2]]",
            "[#{a: 0..2}]",
            "[#{a: 0..=2}]",
            "#{a: [0..2]}",
            "#{a: [[0..=2]]}",
            "#{a: [[0..2]]}",
            "[#{a: [Fn(\"f\")]}]",
        ];
        for a in values {
            for b in values {
                assert_as_in_rhai(&format!("{a} == {b}"));
                assert_as_in_rhai(&format!("const A = {a}; let b = {b}; [A != b, b, A]"));
            }
            assert_as_in_rhai(&format!("[1, [1], #{{a: 1}}].contains({a})"));
            assert_as_in_rhai(&format!("let a = [{a}, {a}, 1, {a}]; a.dedup(); a"));
        }
    }

    /// Append `nested` levels, 50 at a time, to `a`.
    fn nest(nested: usize) -> String {
        let path = "[0]".repeat(50);
        format!(
            "let z = 0; for i in 0..50 {{ z = [z]; }} let a = 0; \
             for i in 0..{} {{ let t = z; t{path} = take(a); a = take(t); }}",
            nested / 50
        )
    }

    /// The deepest value a script gets to build goes through anything that follows it down.
    #[tokio::test]
    async fn the_deepest_values_fit_the_stack() {
        async fn run(src: String) -> Result<(), String> {
            let mut d = tags();
            d.fields.insert("zeros".into(), json!(vec![0; 200_000]));
            let config = json!({"script": src, "max_ops": 100_000_000, "timeout_ms": 30_000});
            let out = try_run(vec![d], config).await;
            out.map(|_| ()).map_err(|e| e.to_string())
        }
        // As deep as it gets, give or take what a release build does in a step.
        let (mut fits, mut too_deep) = (10_000, 100_000);
        while too_deep - fits > 3_000 {
            let nested = (fits + too_deep) / 2;
            match run(nest(nested)).await {
                Ok(()) => fits = nested,
                Err(e) => {
                    assert!(e.contains("too deep"), "{e}");
                    too_deep = nested;
                }
            }
        }
        let ends = [
            "let b = a; b = 0; a = 0;",
            "a == a;",
            "#{a: a} != #{a: a};",
            "[a].contains(a);",
            "let b = [a, a]; b.dedup();",
            "a.to_string();",
            "print(a);",
            "#{a: a}.to_json();",
            "switch a { 1 => 2, _ => 3 }",
            "let k = 1; let f = || k; switch [a, f] { 1 => 2, _ => 3 }",
            "let f = || a; switch f { 1 => 2, _ => 3 }",
            "let f = || a; f.to_string();",
            "fn g(v) { v } g(a);",
            "[a].map(|v| v);",
            "doc.meta = take(a);",
            "doc.fields = #{a: take(a)};",
            "doc.title = take(a);",
            "throw a;",
            "a",
        ];
        let runs = ends.map(|end| tokio::spawn(run(format!("{} {end}", nest(fits)))));
        for (run, end) in runs.into_iter().zip(ends) {
            // It may be refused, but the process must be there to say it.
            println!("{fits} levels, {end} {:?}", run.await.unwrap());
        }
    }

    /// One document whose values are too deep says nothing of the next.
    #[tokio::test]
    async fn the_depth_is_each_documents_own() {
        let mut deep = tags();
        deep.fields.insert("zeros".into(), json!(vec![0; 200_000]));
        let src = format!(
            "if doc.fields.contains(\"zeros\") {{ {} }} for i in 0..100 {{ doc.fields.n = i; }}",
            nest(200_000)
        );
        let out = run(
            vec![deep, tags()],
            json!({"script": src, "on_error": "skip", "max_ops": 100_000_000,
                   "timeout_ms": 30_000}),
        )
        .await;
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].fields.get("n"), Some(&json!(99)));
    }

    /// A script may name a variable like one of its functions, and a function like a
    /// built-in.
    #[tokio::test]
    async fn variables_may_have_the_name_of_a_function() {
        let mut d = tags();
        d.fields.insert("name".into(), json!("Café Table"));
        d.fields
            .insert("variants".into(), json!([{"price": 10}, {"price": 8}]));
        for (src, field, expected) in [
            (
                r#"fn slug(s) { s.make_lower(); s.replace(" ", "-"); s }
                   let slug = slug(doc.fields.name); doc.fields.slug = slug;
                   let skip = "a"; doc.fields.tags = doc.fields.tags.filter(|t| t != skip);"#,
                "slug",
                json!("café-table"),
            ),
            (
                "fn total(vs) { let t = 0; for v in vs { t += v.price; } t }
                 let total = total(doc.fields.variants); doc.fields.total = total;
                 let min = 9; doc.fields.variants = doc.fields.variants.filter(|v| v.price > min);",
                "variants",
                json!([{"price": 10}]),
            ),
            (
                r#"fn name(d) { d.fields.name } let name = name(doc); doc.title = name;
                   let ban = ["b"]; doc.fields.tags.retain(|t| !(t in ban));"#,
                "tags",
                json!(["a"]),
            ),
            (
                r#"fn map(d, k) { d.fields[k] } doc.fields.n = map(doc, "name");
                   let k = "!"; doc.fields.tags = doc.fields.tags.map(|t| t + k);"#,
                "tags",
                json!(["a!", "b!"]),
            ),
        ] {
            let out = run(vec![d.clone()], script(src)).await;
            assert_eq!(out[0].fields.get(field), Some(&expected), "{src}");
        }
    }

    /// Runs `src` on one document until it has nothing left to cache, then 20 times
    /// more, and returns what those left on the heap.
    fn left_behind(src: &str) -> i64 {
        let cfg = Config::parse(json!({"script": src, "on_error": "keep"})).unwrap();
        let mut runner = Runner::new(&cfg).unwrap();
        let mut run = |times| {
            for _ in 0..times {
                // The scripts that fail must leave nothing either.
                let _ = runner.run(&mut tags());
            }
            meter::heap()
        };
        let before = run(3);
        run(20) - before
    }

    #[test]
    fn captured_variables_are_freed() {
        // Ways a function can return the cell of a captured variable, not its value.
        let cells = [
            "x",
            "switch 1 { 1 => x, _ => 2 }",
            "loop { break x; }",
            "{ [1].for_each(|| x); while true { break x; } }",
            "[1].reduce(|a, i| switch 1 { 1 => x, _ => 2 }, 0)",
            "[1].find_map(|t| switch 1 { 1 => x, _ => 2 })",
            "cell(x)",
        ];
        // Ways to store it.
        let stores = [
            "y = [CELL];",
            "y = #{k: CELL};",
            "y.push(CELL);",
            "y += CELL;",
            "y = [0]; y[0] = CELL;",
            "y = #{}; y.k = CELL;",
            "y = [1].map(|t| CELL);",
            "y = #{a: 1}.map(|k, v| CELL);",
            "y = [1].zip([1], |a, b| CELL);",
            "y = [1].reduce(|a, i| a, CELL);",
            "try { throw CELL; } catch (e) { y = [e]; }",
            "let o = [[1]]; o.for_each(|| { this.push(CELL); }); y = o;",
            "let o = [1]; o.for_each(|| { this = CELL; }); y = o;",
        ];
        let mut scripts = vec![
            r#"let bad = "b"; doc.fields.tags.filter(|t| t != bad);"#.to_string(),
            "let sum = 0; doc.fields.tags.for_each(|| sum += 1); doc.fields.n = sum;".into(),
            "let s = doc; [1].for_each(|| s.fields.tags.push(s.id)); doc.fields.s = s.fields;"
                .into(),
            "let x = []; x.for_each(|| x.push(x)); x.push(1); x.for_each(|| x.push(x));".into(),
            "let m = #{}; m.f = || m; for i in 0..100 { m[`k${i}`] = || m; }".into(),
            "let m = #{}; m.f = || m; let n = [1]; n.for_each(|| { m.g = || n; throw 1; });".into(),
        ];
        // A function that reads variables, kept where one of them holds it.
        for kept in [
            "m.f = F;",
            "m.f = [F];",
            "m.f = { F };",
            "let g = F; m.f = g;",
            "m.f = if true { F } else { 1 };",
            "m.f = loop { break F; };",
            "m.f = [1].map(|v| F);",
            "m.f = [].reduce(|a, b| a, F);",
            "m.f = [].reduce(|a, b| 1, { F });",
            "m.f = [].reduce_rev(|a, b| a, F);",
            "m.f = reduce([], |a, b| a, F);",
            "m.f = [2].reduce(|a, b| F, F);",
            "m.pad = []; m.pad.pad(3, F);",
            "m.set(\"f\", F);",
            "m += #{f: F};",
            "fn same(f) { f } m.f = same(F);",
            "try { throw F; } catch (e) { m.f = e; }",
            "const K = F; m.f = K;",
            "const K = m; m.f = || K; m.g = F;",
            "let f = |c| { this.saved = c; }; let g = [].reduce(f, f); m.filter = g; m.filter(F);",
            "m.filter = |f| { this.f = f; }; m.filter(F);",
            "[1].for_each(|v| m.f = F);",
            "let n = #{m: m}; n.f = F; n.g = || n; m.f = || n;",
            "for i in 0..9 { let n = #{}; n.f = || m; m[`k${i}`] = || n; }",
            "doc.fields.f = F;",
        ] {
            scripts.push(format!("let m = #{{}}; {}", kept.replace('F', "|| m")));
        }
        for cell in cells {
            for store in stores {
                let store = store.replace("CELL", cell);
                scripts.push(format!(
                    "let x = [1]; let y = []; [1].for_each(|| [x, y]); {store} x = y; x = [y]; \
                     fn cell(a) {{ [1].for_each(|| a); switch 1 {{ 1 => a, _ => 2 }} }}"
                ));
            }
        }
        std::thread::Builder::new()
            .stack_size(depth::STACK)
            .spawn(move || {
                for src in scripts {
                    Runner::new(&Config::parse(script(&src)).unwrap()).expect(&src);
                    assert_eq!(left_behind(&src), 0, "{src}");
                }
            })
            .unwrap()
            .join()
            .unwrap();
    }

    /// Functions chained through the variables they read, one inside the other: rhai alone
    /// frees them on the stack, all at once. On a small one here.
    #[test]
    fn a_chain_of_functions_is_not_freed_on_the_stack() {
        let run = |src: &str| {
            let cfg = Config::parse(json!({
                "script": src, "on_error": "keep", "max_ops": 100_000_000, "timeout_ms": 30_000
            }))
            .unwrap();
            let mut runner = Runner::new(&cfg).unwrap();
            let mut d = doc("a", &"x".repeat(12_000_000));
            runner
                .run(&mut d)
                .map(|_| d.fields.get("n").cloned())
                .map_err(|e| format!("{e:?}"))
        };
        let (run, chain) = (
            &run,
            "let f = || 1; for i in 0..20000 { let g = f; f = NEXT; }",
        );
        std::thread::scope(|scope| {
            for next in [
                "|| g",
                "[].reduce(|a, b| 1, || g)",
                "[|| g]",
                "{ const K = g; || K }",
            ] {
                let chain = chain.replace("NEXT", next);
                std::thread::Builder::new()
                    .stack_size(2 * 1024 * 1024)
                    .spawn_scoped(scope, move || {
                        let kept = format!("{chain} doc.fields.n = 1;");
                        assert_eq!(run(&kept), Ok(Some(json!(1))), "{kept}");
                        let dropped = format!("{chain} f = 0; doc.fields.n = 1;");
                        assert_eq!(run(&dropped), Ok(Some(json!(1))), "{dropped}");
                        // Nothing else looks into them, whatever it answers.
                        let read = format!(
                            "{chain} print(f); f.to_string(); [f].to_debug(); `${{#{{f: f}}}}`; \
                             type_of(f); let g = [f]; let h = g; h = 0; \
                             try {{ f == f; }} catch {{}} try {{ g == [f]; }} catch {{}} \
                             try {{ #{{f: f}}.to_json(); }} catch {{}} \
                             try {{ g.contains(f); }} catch {{}} doc.fields.n = 1;"
                        );
                        assert_eq!(run(&read), Ok(Some(json!(1))), "{read}");
                        let hashed =
                            format!("{chain} doc.fields.n = switch f {{ 1 => 2, _ => 1 }};");
                        assert_eq!(run(&hashed), Ok(Some(json!(1))), "{hashed}");
                    })
                    .unwrap();
            }
        });
    }

    /// Values kept for the functions of a finished turn of a loop must not add up.
    #[tokio::test]
    async fn a_loop_may_make_many_functions() {
        let mut d = tags();
        d.content = "x".repeat(300_000);
        let out = run(
            vec![d],
            json!({"script": r#"let n = 0;
                       for i in 0..3000 {
                           let big = doc.content + i;
                           let near = i;
                           n += doc.fields.tags.filter(|t| t != big && near >= 0).len();
                           switch n { 1 => 1, _ => 2 }
                       }
                       doc.fields.n = n;"#,
                   "max_ops": 10_000_000, "timeout_ms": 30_000}),
        )
        .await;
        assert_eq!(out[0].fields.get("n"), Some(&json!(6000)));
    }

    #[tokio::test]
    async fn errors_do_not_print_values() {
        for src in [
            "doc.fields = [doc.content];",
            "doc.fields = doc.content;",
            "throw doc;",
            "throw [doc.content];",
            "fn f(d) { throw #{a: d.content}; } f(doc);",
            "doc[doc.fields.tags]; doc.fields.tags[doc.content];",
        ] {
            let mut d = tags();
            d.content = "s3cret".into();
            let err = try_run(vec![d], script(src)).await.unwrap_err();
            assert!(!format!("{err:?}").contains("s3cret"), "{src}: {err:?}");
        }
        // What the script says itself stays, up to a point.
        let err = try_run(vec![tags()], script(r#"throw "no price";"#))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("no price"), "{err:?}");
        let err = try_run(
            vec![tags()],
            script(r#"let s = "é"; s.pad(100000, 'é'); throw s;"#),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().len() < 1_200, "{err:?}");
    }

    #[tokio::test]
    async fn a_value_written_where_a_string_goes_becomes_its_json() {
        let out = run(
            vec![tags()],
            script(
                "let v = [\"a\\\"\\u0001\", 1.5, #{b: ()}]; \
                 doc.id = v; doc.title = v; doc.content = v;",
            ),
        )
        .await;
        let text = json!(["a\"\u{1}", 1.5, {"b": null}]).to_string();
        assert_eq!(out[0].content, text);
        assert_eq!(out[0].title.as_deref(), Some(text.as_str()));
        assert_eq!(out[0].id, sanitize_id(&text));
        // An id is cut the same whatever its length.
        let out = run(
            vec![tags()],
            script(r#"let s = "é"; s.pad(5000, 'a'); doc.id = [s];"#),
        )
        .await;
        assert_eq!(out[0].id, format!("___{}", "a".repeat(508)));
    }
}
