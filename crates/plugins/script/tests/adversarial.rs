//! Scripts written to exhaust the worker's memory, each run by a child process whose
//! resident memory is watched: it is killed at [`KILL_AT`], and must stay under
//! [`MAX_RSS`]. The budgets are the largest a pipeline can ask for (`max_ops`), except
//! the time, kept short so a script that is stopped by it does not hold the suite.

use std::io::Read;
use std::process::{Command, Stdio};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use meili_ingest_plugin_script::DocumentScriptPlugin;
use meili_ingest_plugin_sdk::DecodeLimits;
use meili_ingest_plugin_sdk::prelude::*;
use serde_json::json;

const CASE: &str = "DOCUMENT_SCRIPT_ADVERSARIAL_CASE";
/// Overrides the per-document `timeout_ms`, to run the cases for as long as allowed.
const TIMEOUT: &str = "DOCUMENT_SCRIPT_ADVERSARIAL_TIMEOUT_MS";
const KILL_AT: u64 = 1024 * 1024 * 1024;
const MAX_RSS: u64 = 400 * 1024 * 1024;
/// A child still running then has escaped its time budget.
const HUNG_AFTER: Duration = Duration::from_secs(90);

/// A 512 KiB string in `s`.
const BIG: &str = r#"let s = "x"; s.pad(500000, 'x'); "#;

struct Case {
    name: &'static str,
    script: String,
    docs: Vec<Document>,
    /// Part of the error. Empty: the script may also just run out of time.
    expect: &'static str,
}

fn doc(content: String) -> Vec<Document> {
    vec![Document::with_id("a", content)]
}

fn cases() -> Vec<Case> {
    const MEMORY: &str = "MiB of memory on this document";
    let case = |name, script: String, expect| Case {
        name,
        script,
        docs: doc("hello".into()),
        expect,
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
            "captured_variable",
            format!("{BIG} let keep = []; loop {{ let t = s + \"x\"; keep.push(|| t.len); }}"),
            "",
        ),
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
            MEMORY,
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
            docs: {
                let mut d = Document::with_id("a", "x");
                d.fields.insert("a".into(), json!(vec![0; 500_000]));
                vec![d]
            },
            expect: "",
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
            docs: doc("a".repeat(20_000_000)),
            expect: "too large",
        },
        Case {
            name: "characters_of_a_large_text",
            script: "let parts = doc.content.to_chars();".into(),
            docs: doc("a".repeat(20_000_000)),
            expect: "too large",
        },
        Case {
            name: "parse_a_large_json",
            script: "let v = parse_json(doc.content);".into(),
            docs: doc({
                // Within the caps one array at a time, 16 million values in all.
                let row = format!("[{}0],", "0,".repeat(7_999));
                format!("{{\"a\":[{}0]}}", row.repeat(2_000))
            }),
            expect: "too large",
        },
        Case {
            name: "growth_across_documents",
            script: format!("{BIG} doc.content = s + doc.id;"),
            docs: (0..5_000)
                .map(|i| Document::with_id(format!("d{i}"), "x"))
                .collect(),
            expect: "PARSER_MAX_DECODED_MB",
        },
    ]
}

/// Runs the case named by the environment and prints how it ended. Does nothing in an
/// ordinary run of the suite.
#[tokio::test]
async fn child() {
    let Ok(name) = std::env::var(CASE) else {
        return;
    };
    let case = cases()
        .into_iter()
        .find(|c| c.name == name)
        .expect("a known case");
    let timeout_ms: u64 = std::env::var(TIMEOUT)
        .ok()
        .and_then(|ms| ms.parse().ok())
        .unwrap_or(4_000);
    let result = DocumentScriptPlugin::new()
        .with_limits(DecodeLimits {
            max_decoded_bytes: 48 * 1024 * 1024,
            ..Default::default()
        })
        .execute(
            &ActivityContext::noop(),
            PluginInput::Documents(case.docs),
            json!({"script": case.script, "max_ops": 100_000_000, "timeout_ms": timeout_ms}),
        )
        .await;
    match result {
        Ok(_) => println!("RESULT: ok"),
        Err(e) => println!("RESULT: {}", e.to_string().replace('\n', " ")),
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

/// Run one case, returning its output and the most memory it was seen to hold.
fn run(name: &str) -> (String, u64) {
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
    let result = out
        .split("RESULT: ")
        .nth(1)
        .and_then(|r| r.lines().next())
        .unwrap_or("crashed")
        .to_string();
    (result, peak)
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
                    let (result, peak) = run(case.name);
                    let line = format!(
                        "{}: {} MiB, {:.1}s: {result:.200}",
                        case.name,
                        peak / (1024 * 1024),
                        started.elapsed().as_secs_f32()
                    );
                    println!("{line}");
                    if peak > MAX_RSS || result == "crashed" || !result.contains(case.expect) {
                        failures.lock().expect("failures").push(line);
                    }
                }
            });
        }
    });
    let failures = failures.into_inner().expect("failures");
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
