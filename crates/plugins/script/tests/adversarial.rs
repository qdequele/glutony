//! Scripts written to exhaust the worker's memory, each run by a child process whose
//! resident memory is watched: it is killed at [`KILL_AT`], and must stay under
//! [`MAX_RSS`]. The budgets are the largest a pipeline can ask for (`max_ops`), except
//! the time, kept short so a script that is stopped by it does not hold the suite.

use std::io::Read;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use meili_ingest_plugin_script::DocumentScriptPlugin;
use meili_ingest_plugin_sdk::prelude::*;
use meili_ingest_plugin_sdk::{DecodeLimits, MemoryPool};
use serde_json::json;

const CASE: &str = "DOCUMENT_SCRIPT_ADVERSARIAL_CASE";
/// Overrides the per-document `timeout_ms`, to run the cases for as long as allowed.
const TIMEOUT: &str = "DOCUMENT_SCRIPT_ADVERSARIAL_TIMEOUT_MS";
const KILL_AT: u64 = 1024 * 1024 * 1024;
const MAX_RSS: u64 = 400 * 1024 * 1024;
/// Memory of a child that has nothing to do: the test binary, its runtime, a thread.
const IDLE_RSS: u64 = 60 * 1024 * 1024;
/// How long a script stopped by its time budget may go on, its process included.
const OVERRUN: Duration = Duration::from_millis(1_500);
/// A child still running then has escaped its time budget.
const HUNG_AFTER: Duration = Duration::from_secs(90);

/// A 512 KiB string in `c` whose every byte takes six as JSON.
const ESCAPED: &str = r#"let c = "\x01"; c.pad(500000, '\x01'); "#;

/// A 512 KiB string in `s`.
const BIG: &str = r#"let s = "x"; s.pad(500000, 'x'); "#;

struct Case {
    name: &'static str,
    script: String,
    /// Built by the child only, so that its memory is the script's.
    docs: Box<dyn Fn() -> Vec<Document> + Sync>,
    /// Part of the error. Empty: the script may also just run out of time.
    expect: &'static str,
    /// Its `timeout_ms`, when it has to be stopped by it, and soon after.
    timeout_ms: Option<u64>,
    /// Steps running it at once, on one memory pool.
    steps: usize,
    /// How many times in a row they run, in one process.
    rounds: usize,
}

impl Default for Case {
    fn default() -> Self {
        Self {
            name: "",
            script: String::new(),
            docs: Box::new(|| doc("hello".into())),
            expect: "",
            timeout_ms: None,
            steps: 1,
            rounds: 1,
        }
    }
}

fn doc(content: String) -> Vec<Document> {
    vec![Document::with_id("a", content)]
}

/// The caps on what a script builds grow with the document.
fn large_array(len: usize) -> Vec<Document> {
    let mut d = Document::with_id("a", "x");
    d.fields.insert("a".into(), json!(vec![0; len]));
    vec![d]
}

/// Lines of ordinary JSON: a quote or a backslash every few characters.
fn json_lines(bytes: usize) -> String {
    let line = "{\"id\": 1, \"name\": \"a \\\"quoted\\\" name\"}\n";
    line.repeat(bytes / line.len())
}

fn cases() -> Vec<Case> {
    const MEMORY: &str = "MiB of memory on this document";
    let case = |name, script: String, expect| Case {
        name,
        script,
        expect,
        ..Case::default()
    };
    // Stopped by its time budget, on a document of its own.
    let slow = |name, script: &str, content: fn() -> String| Case {
        name,
        script: script.into(),
        docs: Box::new(move || doc(content())),
        expect: "Script terminated",
        timeout_ms: Some(1_000),
        ..Case::default()
    };
    // 55 arrays, one inside the other, and the way to the innermost.
    let (zeros, path) = ("let z = 0; for i in 0..55 { z = [z]; }", "[0]".repeat(55));
    // 125 references to one string: 62 MB, within what a document may take, and six
    // times that as JSON.
    let escaped = |to: &str| {
        format!(
            "{ESCAPED} {to} = []; for i in 0..125 {{ {to}.push([]); }} \
             for i in 0..125 {{ {to}[i].push(c); }}"
        )
    };
    // 1,000 arrays of references to one string: 500 MB of text or more, though each array
    // is within the limits and the string is stored once.
    let shared = format!(
        "{BIG} let a = []; for i in 0..1000 {{ a.push([]); }} \
         for i in 0..1000 {{ a[i].push(s); }} "
    );
    let shared_doc = format!(
        "{BIG} doc.fields.a = []; for i in 0..1000 {{ doc.fields.a.push([]); }} \
         for i in 0..1000 {{ doc.fields.a[i].push(s); }} "
    );
    vec![
        case(
            "many_variables",
            (0..6_000).fold(BIG.to_string(), |mut script, i| {
                script.push_str(&format!("let a{i} = s + \"x\"; "));
                script
            }),
            MEMORY,
        ),
        case(
            "captured_variables",
            format!("{BIG} let keep = []; loop {{ let t = s + \"x\"; keep.push(|| t.len); }}"),
            MEMORY,
        ),
        // Freed one inside the other, that many functions take more than any stack.
        Case {
            name: "chained_functions",
            script: "let f = 1; for i in 0..700000 { let g = f; f = [].reduce(|a, b| 1, || g); }"
                .into(),
            docs: Box::new(|| doc("x".repeat(12_000_000))),
            ..Case::default()
        },
        Case {
            name: "chained_functions_in_a_switch",
            script: "let f = 1; for i in 0..700000 { let g = f; f = [|| g]; } \
                     switch f { 1 => 2, _ => 3 }"
                .into(),
            docs: Box::new(|| doc("x".repeat(12_000_000))),
            ..Case::default()
        },
        // The same, with as many arrays between two of them as an expression can open.
        Case {
            name: "deep_values_in_a_switch",
            script: format!(
                "fn link(z, g, n) {{ let t = (); let a = || g; \
                 for j in 0..n {{ t = z; t{path} = take(a); a = z; a{path} = take(t); }} a }} \
                 {zeros} let f = 1; for i in 0..60 {{ f = link(z, take(f), 89); }} \
                 let k = switch f {{ 1 => 2, _ => 3 }}; if k == 3 {{ throw \"default case\"; }}"
            ),
            docs: Box::new(|| large_array(1_800_000)),
            expect: "default case",
            timeout_ms: Some(30_000),
            ..Case::default()
        },
        // One operation, for which rhai alone measures what is below each level again.
        Case {
            name: "deep_values_compared",
            script: format!(
                "{zeros} let a = 0; for i in 0..540 {{ let t = z; t{path} = take(a); a = take(t); }} \
                 let b = a; a == b;"
            ),
            docs: Box::new(|| large_array(600_000)),
            expect: "ok",
            timeout_ms: Some(10_000),
            ..Case::default()
        },
        // Deeper than what goes through a value has stack for.
        Case {
            name: "deeper_and_deeper_values",
            script: format!(
                "fn put(v, n) {{ if n == 0 {{ this{path} = v; }} else {{ this{path}.put(v, n - 1); }} }} \
                 {zeros} let b = z; for i in 0..14 {{ let t = z; t{path} = take(b); b = take(t); }} \
                 let a = 0; loop {{ let t = b; t.put(take(a), 14); a = take(t); }}"
            ),
            docs: Box::new(|| large_array(4_000_000)),
            expect: "inside each other too deep",
            timeout_ms: Some(30_000),
            ..Case::default()
        },
        // 27 MB per document that point at each other: 4 GB in all, if any of it stayed.
        Case {
            name: "variables_that_hold_each_other",
            script: "let big = doc.content; doc.content = \"\"; let f = 1; \
                     for i in 0..55 { let g = [f, big + i]; f = [].reduce(|a, b| 1, || g); } \
                     let m = #{}; m.f = || [m, f];"
                .into(),
            docs: Box::new(|| {
                let content = "x".repeat(500_000);
                (0..50)
                    .map(|i| Document::with_id(format!("d{i}"), content.clone()))
                    .collect()
            }),
            expect: "ok",
            rounds: 3,
            ..Case::default()
        },
        case(
            "curry",
            "let f = Fn(\"f\"); loop { f = Fn(\"f\").curry(take(f)); }".into(),
            "does not compile",
        ),
        case(
            "curry_by_name",
            "let f = Fn(\"curry\").call(Fn(\"f\"), 1); f = Fn(\"curry\").call(Fn(\"f\"), f);"
                .into(),
            "invalid input",
        ),
        case(
            "map_over_a_function",
            "fn f(x) { let s = \"x\"; s.pad(500000, 'x'); s } \
             let a = []; a.pad(9000, 1); a.map(|x| f(x));"
                .into(),
            "",
        ),
        case(
            "nested_containers",
            "let a = #{}; let i = 0; loop { let b = []; b.pad(5000, i); a[\"k\" + i] = b; i += 1; }"
                .into(),
            MEMORY,
        ),
        case(
            "call_frames",
            {
                let locals: String =
                    (0..40).map(|i| format!("let v{i} = s + \"{i}\"; ")).collect();
                format!("fn f(s, n) {{ {locals} if n > 0 {{ f(s, n - 1) }} }} {BIG} f(s, 14);")
            },
            MEMORY,
        ),
        // The caps grow with the document, so a large array allows a deeper nesting.
        Case {
            name: "deep_nesting_in_a_large_document",
            script: "let a = []; loop { let t = []; t.push(take(a)); a = take(t); }".into(),
            docs: Box::new(|| {
                let mut d = Document::with_id("a", "x");
                d.fields.insert("a".into(), json!(vec![0; 500_000]));
                vec![d]
            }),
            expect: "",
            ..Case::default()
        },
        case(
            "deep_nesting",
            "let a = []; loop { a = [a]; }".into(),
            "",
        ),
        case(
            "deep_output",
            "let a = []; for i in 0..1000 { a = [a]; } doc.fields.a = a;".into(),
            "nested more than 128 levels",
        ),
        case(
            "replace_empty_pattern",
            format!("{BIG} s.replace(\"\", s);"),
            "too large",
        ),
        case(
            "replace_every_character",
            format!("{BIG} s.replace('x', s);"),
            "too large",
        ),
        case(
            "text_of_shared_strings",
            format!("{shared} let t = \"\" + a;"),
            "too large",
        ),
        case(
            "interpolated_shared_strings",
            format!("{shared} let t = `${{a}}`; t.len"),
            "too large",
        ),
        case(
            "printed_shared_strings",
            format!("{shared} print(a);"),
            "too large",
        ),
        case(
            "json_of_shared_strings",
            format!("{shared} let t = #{{a: a}}.to_json();"),
            "",
        ),
        case("written_shared_strings", shared_doc, MEMORY),
        case("longest_script", "a+1;".repeat(65_000), "Variable not found"),
        case("eval", "eval(doc.content);".into(), "does not compile"),
        case("sleep", "sleep(1000000);".into(), "`sleep` is not available"),
        case("sleep_float", "sleep(1e6);".into(), "`sleep` is not available"),
        Case {
            name: "split_a_large_text",
            script: "let parts = doc.content.split(\"\");".into(),
            docs: Box::new(|| doc("a".repeat(20_000_000))),
            expect: "too large",
            ..Case::default()
        },
        Case {
            name: "characters_of_a_large_text",
            script: "let parts = doc.content.to_chars();".into(),
            docs: Box::new(|| doc("a".repeat(20_000_000))),
            expect: "too large",
            ..Case::default()
        },
        Case {
            name: "parse_a_large_json",
            script: "let v = parse_json(doc.content);".into(),
            docs: Box::new(|| doc({
                // Within the caps one array at a time, 16 million values in all.
                let row = format!("[{}0],", "0,".repeat(7_999));
                format!("{{\"a\":[{}0]}}", row.repeat(2_000))
            })),
            expect: "too large",
            ..Case::default()
        },
        Case {
            name: "growth_across_documents",
            script: format!("{BIG} doc.content = s + doc.id;"),
            docs: Box::new(|| (0..5_000)
                .map(|i| Document::with_id(format!("d{i}"), "x"))
                .collect()),
            expect: "PARSER_MAX_DECODED_MB",
            ..Case::default()
        },
        case(
            "fields_replaced_by_text_that_escapes",
            escaped("doc.fields"),
            "must stay a map, got an array",
        ),
        case("id_that_escapes", escaped("doc.id"), "ok"),
        case("title_that_escapes", escaped("doc.title"), MEMORY),
        case("content_that_escapes", escaped("doc.content"), MEMORY),
        case(
            "content_map_that_escapes",
            format!("doc.content = #{{}}; {}", escaped("doc.content.k")),
            MEMORY,
        ),
        Case {
            name: "content_of_a_large_document_that_escapes",
            script: "let c = doc.content; doc.content = []; \
                     for i in 0..8 { doc.content.push([]); } \
                     for i in 0..8 { doc.content[i].push(c); }"
                .into(),
            docs: Box::new(|| doc("\u{1}".repeat(10_000_000))),
            expect: MEMORY,
            ..Case::default()
        },
        Case {
            name: "steps_side_by_side",
            script: escaped("doc.fields"),
            expect: "must stay a map, got an array",
            steps: 3,
            ..Case::default()
        },
        Case {
            name: "contents_side_by_side",
            // 7 MB each, 42 MB as text.
            script: format!(
                "{ESCAPED} doc.content = []; for i in 0..14 {{ doc.content.push([]); }} \
                 for i in 0..14 {{ doc.content[i].push(c); }}"
            ),
            expect: "ok",
            steps: 3,
            ..Case::default()
        },
        case(
            "thrown_shared_strings",
            format!("let t = 0; {} throw t;", escaped("t")),
            "Runtime error",
        ),
        case(
            "long_keys_all_the_way_down",
            format!(
                "{BIG} let m = 1; for i in 0..110 {{ let n = #{{}}; n[s + i] = take(m); m = take(n); }} \
                 doc.fields = m;"
            ),
            "",
        ),
        Case {
            name: "text_of_a_quoted_document",
            script: "doc.content = [doc.content].to_string();".into(),
            docs: Box::new(|| doc(json_lines(3_000_000))),
            expect: "too large",
            ..Case::default()
        },
        Case {
            name: "interpolated_quoted_document",
            script: "doc.content = `${#{raw: doc.content}}`;".into(),
            docs: Box::new(|| doc(json_lines(3_000_000))),
            expect: "too large",
            ..Case::default()
        },
        Case {
            name: "json_of_a_quoted_document",
            script: "doc.content = #{raw: doc.content}.to_json();".into(),
            docs: Box::new(|| doc(json_lines(3_000_000))),
            expect: "too large",
            ..Case::default()
        },
        Case {
            name: "debug_text_of_a_large_document",
            script: "let t = doc.content.to_debug();".into(),
            docs: Box::new(|| doc("\u{1}".repeat(40_000_000))),
            expect: "too large",
            ..Case::default()
        },
        slow(
            "text_in_a_loop",
            "let c = [doc.content.sub_string(0, 1500000)]; loop { c.to_debug(); }",
            || json_lines(3_000_000),
        ),
        slow(
            "escaped_text_in_a_loop",
            "let c = [doc.content.sub_string(0, 1000000)]; loop { c.to_debug(); }",
            || "\u{1}".repeat(5_000_000),
        ),
        Case {
            expect: "too large",
            ..slow(
            "refused_text_in_a_loop",
            "let c = [doc.content]; loop { c.to_debug(); }",
            || "\u{1}".repeat(5_000_000),
        )
        },
        slow(
            "replace_in_a_loop",
            "let c = doc.content; loop { c.replace(\"a\", \"b\"); c.replace(\"b\", \"a\"); }",
            || "a".repeat(5_000_000),
        ),
        slow(
            "case_in_a_loop",
            "let c = doc.content; loop { c.make_upper(); c.make_lower(); }",
            || "é".repeat(2_500_000),
        ),
        slow(
            "comparing_shared_strings",
            // Two arrays of 3,000 times 5 MB: one operation, 15 GB to compare.
            "let s = doc.content; let t = s + \"\"; doc.fields.a = []; doc.fields.b = []; \
             for i in 0..3000 { doc.fields.a.push([]); doc.fields.b.push([]); } \
             for i in 0..3000 { doc.fields.a[i].push(s); doc.fields.b[i].push(t); } loop { doc.fields.a == doc.fields.b; }",
            || "a".repeat(5_000_000),
        ),
    ]
}

/// Runs the case named by the environment and prints how it ended. Does nothing in an
/// ordinary run of the suite.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn child() {
    let Ok(name) = std::env::var(CASE) else {
        return;
    };
    let case = cases()
        .into_iter()
        .find(|c| c.name == name)
        .expect("a known case");
    let timeout_ms: u64 = case.timeout_ms.unwrap_or_else(|| {
        std::env::var(TIMEOUT)
            .ok()
            .and_then(|ms| ms.parse().ok())
            .unwrap_or(4_000)
    });
    let pool = MemoryPool::new(1024 * 1024 * 1024);
    let mut leased = 0;
    let mut results = Vec::new();
    for _ in 0..case.rounds {
        let steps: Vec<_> = (0..case.steps)
            .map(|_| {
                let ctx = ActivityContext::noop().with_memory(pool.lease(Arc::default()));
                let docs = PluginInput::Documents((case.docs)());
                let config = json!({
                    "script": case.script, "max_ops": 100_000_000, "timeout_ms": timeout_ms
                });
                tokio::spawn(async move {
                    DocumentScriptPlugin::new()
                        .with_limits(DecodeLimits {
                            max_decoded_bytes: 48 * 1024 * 1024,
                            ..Default::default()
                        })
                        .execute(&ctx, docs, config)
                        .await
                })
            })
            .collect();
        while !steps.iter().all(|s| s.is_finished()) {
            leased = leased.max(pool.used());
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        for step in steps {
            results.push(step.await.expect("step").map(|_| ()));
        }
    }
    println!("LEASED: {leased}");
    for result in results {
        match result {
            Ok(()) => println!("RESULT: ok"),
            Err(e) => {
                let e = e.to_string();
                assert!(e.len() < 2_000, "an error of {} bytes", e.len());
                println!("RESULT: {}", e.replace('\n', " "));
            }
        }
    }
}

/// Resident memory of a process, in bytes.
fn rss(pid: u32) -> u64 {
    let out = Command::new("ps")
        .args(["-o", "rss=", "-p", &pid.to_string()])
        .output()
        .expect("ps");
    let kib: u64 = String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse()
        .unwrap_or(0);
    kib * 1024
}

/// Run one case, returning its output, the most memory it was seen to hold and the most
/// it had leased.
fn run(name: &str) -> (String, u64, u64) {
    let exe = std::env::current_exe().expect("test binary");
    let mut child = Command::new(exe)
        .args(["--exact", "child", "--nocapture"])
        .env(CASE, name)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("child");
    let started = Instant::now();
    let mut peak = 0;
    let killed = loop {
        if child.try_wait().expect("wait").is_some() {
            break false;
        }
        peak = peak.max(rss(child.id()));
        if peak > KILL_AT || started.elapsed() > HUNG_AFTER {
            child.kill().expect("kill");
            child.wait().expect("wait");
            break true;
        }
        std::thread::sleep(Duration::from_millis(5));
    };
    let mut out = String::new();
    child
        .stdout
        .take()
        .expect("stdout")
        .read_to_string(&mut out)
        .expect("output");
    if killed {
        out.push_str("RESULT: killed for its memory or its time");
    }
    let leased = out
        .split("LEASED: ")
        .nth(1)
        .and_then(|r| r.lines().next()?.parse().ok())
        .unwrap_or(0);
    let result = out
        .split("RESULT: ")
        .nth(1)
        .and_then(|r| r.lines().next())
        .unwrap_or("crashed")
        .to_string();
    (result, peak, leased)
}

#[test]
fn hostile_scripts_stay_within_the_memory_of_a_step() {
    // Each case is its own process, measured alone, so a few can run side by side.
    const LANES: usize = 3;
    let cases = cases();
    let next = AtomicUsize::new(0);
    let failures = Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..LANES {
            scope.spawn(|| {
                while let Some(case) = cases.get(next.fetch_add(1, Ordering::Relaxed)) {
                    let started = Instant::now();
                    let (result, peak, leased) = run(case.name);
                    let elapsed = started.elapsed();
                    let late = case
                        .timeout_ms
                        .is_some_and(|ms| elapsed > Duration::from_millis(ms) + OVERRUN);
                    let max_rss = match case.steps {
                        1 => MAX_RSS,
                        _ => IDLE_RSS + leased,
                    };
                    let line = format!(
                        "{}: {} MiB ({} leased), {:.1}s: {result:.200}",
                        case.name,
                        peak / (1024 * 1024),
                        leased / (1024 * 1024),
                        elapsed.as_secs_f32()
                    );
                    println!("{line}");
                    if peak > max_rss
                        || late
                        || result == "crashed"
                        || !result.contains(case.expect)
                    {
                        failures.lock().expect("failures").push(line);
                    }
                }
            });
        }
    });
    let failures = failures.into_inner().expect("failures");
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
