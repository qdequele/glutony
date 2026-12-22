//! Keeps a job's usage report within one Temporal payload.
//!
//! The report is the input of the activity that writes the job's status and bills it.
//! Temporal refuses a payload over 2 MB, and the job would then stay "running" and never
//! be billed. Every text of the report can come from a tenant (step ids, plugin names,
//! errors, any number of steps), and JSON writes a control character on six bytes, so
//! what is bounded is the serialized report. Everything here is pure: the workflow
//! calls it.

use std::collections::BTreeMap;

use meili_ingest_plugin_sdk::{INDEXER_PLUGIN, JobStatus, StepResult, UsageUnits};
use serde::Serialize;
use uuid::Uuid;

use crate::JobUsageInput;
use crate::lab::OCR_PLUGIN;

/// Most bytes a job's usage report takes serialized: half of what Temporal accepts.
pub const MAX_REPORT_BYTES: usize = 1_000_000;

/// Most serialized bytes [`short_name`] keeps of a name.
const MAX_NAME_BYTES: usize = 256;
/// Serialized bytes the first failed step keeps for its error, which the Lab's `reason`
/// is read from: a whole [`crate::clean_error`] at six bytes per character.
const FIRST_ERROR_BYTES: usize = 6 * crate::MAX_JOB_ERROR_CHARS;
/// Fewest serialized bytes any other failed step keeps for its error.
const MIN_ERROR_BYTES: usize = 200;
/// `,"error":""` around an error.
const ERROR_FIELD_BYTES: usize = 11;
/// Room for the rows [`fold`] makes: one per kind of step and status.
const FOLDED_ROWS_BYTES: usize = 16 * 1024;

impl JobUsageInput {
    /// The same job, small enough to be reported: errors cleaned, and when the report is
    /// still over [`MAX_REPORT_BYTES`], long names shortened and steps bounded
    /// ([`bound_steps`]). What is billed never changes, and the job's own error is kept.
    pub fn bounded(self) -> Self {
        let mut input = self.with_clean_errors();
        if json_size(&input) <= MAX_REPORT_BYTES {
            return input;
        }
        for text in [
            &mut input.pipeline_uid,
            &mut input.region,
            &mut input.index_name,
            &mut input.input_mime,
        ] {
            *text = short_name(text);
        }
        if let Some(group) = &mut input.group {
            group.id = short_name(&group.id);
            group.name = group.name.as_deref().map(short_name);
        }
        let steps = std::mem::take(&mut input.steps);
        input.steps = bound_steps(steps, MAX_REPORT_BYTES.saturating_sub(json_size(&input)));
        input
    }
}

/// `steps` in at most `max_bytes` serialized, unchanged when they already fit.
///
/// Long ids and plugin names are shortened, then the errors share what room the rows
/// leave, then the rows that still do not fit are added up into a few
/// ([`fold`]). The first failed step (the one a failed job reports) and the last step
/// (the documents of a pipeline that does not index) always keep their own row.
pub fn bound_steps(mut steps: Vec<StepResult>, max_bytes: usize) -> Vec<StepResult> {
    if json_size(&steps) <= max_bytes || steps.is_empty() {
        return steps;
    }
    let first_failed = steps.iter().position(|s| s.status == JobStatus::Failed);
    let mut errors = Vec::with_capacity(steps.len());
    let mut sizes = Vec::with_capacity(steps.len());
    for (i, step) in steps.iter_mut().enumerate() {
        step.step_id = short_name(&step.step_id);
        step.plugin = short_name(&step.plugin);
        let error = step.error.take();
        let error_bytes = match &error {
            None => 0,
            Some(_) if Some(i) == first_failed => FIRST_ERROR_BYTES + ERROR_FIELD_BYTES,
            Some(_) => MIN_ERROR_BYTES + ERROR_FIELD_BYTES,
        };
        // The comma after the row.
        sizes.push(json_size(step) + 1 + error_bytes);
        errors.push(error);
    }

    // Which rows stay on their own.
    let last = steps.len() - 1;
    let mut left = max_bytes.saturating_sub(2); // the brackets
    let all_fit = sizes.iter().sum::<usize>() <= left;
    if !all_fit {
        left = left.saturating_sub(FOLDED_ROWS_BYTES);
    }
    let must_stay = |i: usize| i == last || Some(i) == first_failed;
    left = left.saturating_sub((0..=last).filter(|i| must_stay(*i)).map(|i| sizes[i]).sum());
    let mut keep = vec![true; steps.len()];
    for i in (0..=last).filter(|i| !must_stay(*i)) {
        keep[i] = all_fit || sizes[i] <= left;
        if keep[i] {
            left = left.saturating_sub(sizes[i]);
        }
    }

    // The room left goes to the other errors, in equal parts.
    let others = (0..=last)
        .filter(|i| keep[*i] && Some(*i) != first_failed && errors[*i].is_some())
        .count();
    let share = MIN_ERROR_BYTES + left / others.max(1);
    let mut kept = Vec::with_capacity(steps.len());
    let mut folded = Vec::new();
    for (i, (mut step, error)) in steps.into_iter().zip(errors).enumerate() {
        if !keep[i] {
            folded.push(step);
            continue;
        }
        let max = if Some(i) == first_failed {
            FIRST_ERROR_BYTES
        } else {
            share
        };
        step.error = error.map(|e| clip_json(&e, max));
        kept.push(step);
    }
    if let Some(last) = kept.pop() {
        kept.extend(fold(folded));
        kept.push(last);
    }
    kept
}

/// Add up `steps` into one row per status and per kind of step that is billed in its own
/// way: the indexer's documents, the OCR plugin's pages or documents, everything else's
/// units and duration.
fn fold(steps: Vec<StepResult>) -> Vec<StepResult> {
    let mut rows: BTreeMap<(&str, &str), (usize, StepResult)> = BTreeMap::new();
    for step in steps {
        let (kind, plugin) = match step.plugin.as_str() {
            INDEXER_PLUGIN => ("indexer", INDEXER_PLUGIN),
            OCR_PLUGIN if step.usage.pages > 0 => ("ocr pages", OCR_PLUGIN),
            OCR_PLUGIN => ("ocr", OCR_PLUGIN),
            _ => ("other", "(several)"),
        };
        let (count, row) = rows.entry((kind, step.status.as_str())).or_insert_with(|| {
            let empty = StepResult {
                step_id: String::new(),
                plugin: plugin.into(),
                status: step.status,
                document_count: 0,
                branches: 0,
                error: None,
                duration_ms: 0,
                input_bytes: 0,
                usage: UsageUnits::none(),
            };
            (0, empty)
        });
        *count += 1;
        row.document_count = row.document_count.saturating_add(step.document_count);
        row.branches = row.branches.saturating_add(step.branches);
        row.duration_ms = row.duration_ms.saturating_add(step.duration_ms);
        row.input_bytes = row.input_bytes.saturating_add(step.input_bytes);
        row.usage.merge(step.usage);
    }
    rows.into_iter()
        .map(|((kind, status), (count, mut row))| {
            row.step_id = format!("({count} more {kind} steps, {status})");
            row
        })
        .collect()
}

/// `name`, or its start and a hash of the whole when it takes more than
/// [`MAX_NAME_BYTES`] serialized. Two names stay different: a step id is part of the
/// deterministic id of its usage row.
pub fn short_name(name: &str) -> String {
    if escaped_len(name) <= MAX_NAME_BYTES {
        return name.to_string();
    }
    let hash = Uuid::new_v5(&Uuid::NAMESPACE_OID, name.as_bytes()).simple();
    let head = fitting(name.chars(), MAX_NAME_BYTES - 33);
    format!("{}~{hash}", head.into_iter().collect::<String>())
}

/// `text` in at most `max` serialized bytes. A long one loses its middle, like in
/// [`crate::clean_error`].
fn clip_json(text: &str, max: usize) -> String {
    const CUT: &str = " [...] ";
    if escaped_len(text) <= max {
        return text.to_string();
    }
    let tail_max = max / 3;
    let head = fitting(text.chars(), max.saturating_sub(tail_max + CUT.len()));
    let tail = fitting(text.chars().rev(), tail_max);
    head.into_iter()
        .chain(CUT.chars())
        .chain(tail.into_iter().rev())
        .collect()
}

/// The leading `chars` that take at most `max` bytes serialized.
fn fitting(chars: impl Iterator<Item = char>, max: usize) -> Vec<char> {
    let mut used = 0;
    chars
        .take_while(|c| {
            used += escaped_char_len(*c);
            used <= max
        })
        .collect()
}

/// Bytes `text` takes inside a JSON string.
fn escaped_len(text: &str) -> usize {
    text.chars().map(escaped_char_len).sum()
}

fn escaped_char_len(c: char) -> usize {
    match c {
        '"' | '\\' | '\n' | '\r' | '\t' | '\u{8}' | '\u{c}' => 2,
        '\0'..='\u{1f}' => 6,
        c => c.len_utf8(),
    }
}

/// Bytes `value` takes serialized, without building the serialization.
fn json_size(value: &impl Serialize) -> usize {
    struct Counter(usize);
    impl std::io::Write for Counter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 += buf.len();
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut counter = Counter(0);
    match serde_json::to_writer(&mut counter, value) {
        Ok(()) => counter.0,
        // Neither the counter nor these types can fail; if one did, assume the worst.
        Err(_) => usize::MAX,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;
    use crate::lab::{lab_event_for_job, lab_job_event_for_job};
    use crate::{MAX_JOB_ERROR_CHARS, events_for_job};

    const TENANT: &str = "0192f3c1-7c2e-7b1a-9f00-3c9d2e4a5b61";

    fn step(id: impl Into<String>, plugin: &str, status: JobStatus, n: u64) -> StepResult {
        StepResult {
            step_id: id.into(),
            plugin: plugin.into(),
            status,
            document_count: n as usize,
            branches: 1,
            error: None,
            duration_ms: n,
            input_bytes: n,
            usage: UsageUnits {
                pages: if plugin == OCR_PLUGIN && n.is_multiple_of(2) {
                    n
                } else {
                    0
                },
                cost_micro_usd: n,
                ..UsageUnits::llm(n, 1)
            },
        }
    }

    fn failed(id: impl Into<String>, error: &str) -> StepResult {
        StepResult {
            error: Some(error.into()),
            ..step(id, "document_script", JobStatus::Failed, 1)
        }
    }

    fn job(status: JobStatus, steps: Vec<StepResult>) -> JobUsageInput {
        JobUsageInput {
            tenant_id: TENANT.into(),
            pipeline_uid: "p".into(),
            status,
            steps,
            error: (status == JobStatus::Failed).then(|| "\u{1}".repeat(1_500)),
            ..Default::default()
        }
    }

    /// Bound `input` and check what must hold of every report.
    fn check(input: JobUsageInput) -> JobUsageInput {
        let clean = input.clone().with_clean_errors();
        let bounded = input.bounded();
        let size = serde_json::to_vec(&bounded).unwrap().len();
        assert!(size <= MAX_REPORT_BYTES, "{size} bytes");
        assert_eq!(size, json_size(&bounded));
        assert_eq!(bounded.error, clean.error, "the job's error is kept");
        let bill = |i: &JobUsageInput| serde_json::to_value(lab_event_for_job(i).unwrap()).unwrap();
        assert_eq!(
            bill(&bounded),
            bill(&clean),
            "what is billed does not change"
        );
        let end = |i: &JobUsageInput| {
            let event = serde_json::to_value(lab_job_event_for_job(i).unwrap()).unwrap();
            event["data"]["reason"].clone()
        };
        assert_eq!(end(&bounded), end(&clean));
        let ids: Vec<_> = events_for_job(&bounded)
            .into_iter()
            .map(|e| e.event_id)
            .collect();
        assert_eq!(ids.iter().collect::<HashSet<_>>().len(), ids.len());
        assert_eq!(bounded.clone().bounded(), bounded, "idempotent");
        bounded
    }

    #[test]
    fn a_report_that_fits_is_left_alone() {
        let input = job(
            JobStatus::Failed,
            vec![
                step("s".repeat(5_000), INDEXER_PLUGIN, JobStatus::Succeeded, 50),
                failed("x", "boom"),
            ],
        );
        assert_eq!(input.clone().bounded(), input.with_clean_errors());
    }

    #[test]
    fn hundreds_of_failed_steps_full_of_control_characters_fit() {
        let mut steps = vec![step("index", INDEXER_PLUGIN, JobStatus::Succeeded, 50)];
        let error = format!("{} invalid config: x", "\u{1}".repeat(MAX_JOB_ERROR_CHARS));
        steps.extend((0..400).map(|i| failed(format!("s{i}"), &error)));
        let bounded = check(job(JobStatus::Failed, steps));
        assert_eq!(bounded.steps.len(), 401, "every step keeps its row");
        for s in &bounded.steps[1..] {
            let error = s.error.as_deref().unwrap();
            assert!(error.ends_with("invalid config: x"), "{error:?}");
        }
    }

    #[test]
    fn huge_names_fit_and_stay_distinct() {
        let long = "s".repeat(1_050_000);
        let steps = vec![
            step("index", INDEXER_PLUGIN, JobStatus::Succeeded, 50),
            failed(format!("{long}a"), "boom"),
            failed(format!("{long}b"), "boom"),
            step("x", &"\u{1}".repeat(400_000), JobStatus::Succeeded, 3),
        ];
        let bounded = check(job(JobStatus::Failed, steps));
        assert_eq!(bounded.steps.len(), 4);
        assert!(bounded.steps[1].step_id.starts_with("sss"));
        assert!(escaped_len(&bounded.steps[3].plugin) <= MAX_NAME_BYTES);
        // Every other text too.
        let huge = || "é".repeat(300_000);
        let bounded = JobUsageInput {
            pipeline_uid: huge(),
            index_name: huge(),
            region: huge(),
            input_mime: huge(),
            ..job(JobStatus::Succeeded, vec![])
        }
        .bounded();
        assert!(json_size(&bounded) < 5_000);
    }

    #[test]
    fn any_number_of_steps_fits_and_bills_the_same() {
        let plugins = [INDEXER_PLUGIN, OCR_PLUGIN, "chunker", "document_script"];
        let many = |indexers: bool, fail: bool| -> Vec<StepResult> {
            (0..20_000u64)
                .map(|i| {
                    let plugin = plugins[(i % 4) as usize];
                    let plugin = if !indexers && plugin == INDEXER_PLUGIN {
                        "chunker"
                    } else {
                        plugin
                    };
                    if fail && i > 10_000 && i % 3 == 0 {
                        failed(format!("s{i}"), &"\u{1}".repeat(MAX_JOB_ERROR_CHARS))
                    } else {
                        step(format!("s{i}"), plugin, JobStatus::Succeeded, i % 100)
                    }
                })
                .collect()
        };
        let bounded = check(job(JobStatus::Failed, many(true, true)));
        let first = bounded.steps.iter().find(|s| s.status == JobStatus::Failed);
        assert_eq!(first.unwrap().step_id, "s10002");
        assert!(bounded.steps.iter().any(|s| s.step_id.contains("more")));
        check(job(JobStatus::Cancelled, many(true, false)));
        // Without an indexer the last step's documents are the job's.
        let bounded = check(job(JobStatus::Succeeded, many(false, false)));
        assert_eq!(bounded.steps.last().unwrap().step_id, "s19999");
    }

    #[test]
    fn a_text_is_cut_by_its_serialized_size() {
        for text in ["\u{1}".repeat(500), "é\"\n".repeat(200), "😀".repeat(200)] {
            let cut = clip_json(&text, 200);
            let size = serde_json::to_string(&cut).unwrap().len() - 2;
            assert_eq!(size, escaped_len(&cut));
            assert!(size <= 200 && size > 150, "{size}");
            assert!(serde_json::to_string(&short_name(&text)).unwrap().len() - 2 <= MAX_NAME_BYTES);
        }
        assert_eq!(short_name("index"), "index");
    }
}
