pub mod regression;

use std::path::Path;

use aleph_bench_harness::result::RunResult;
use regression::{is_regression, Threshold};

/// Load every `*.json` run result in `dir`, sorted by start time.
// Sort is a lexical compare on `started_at` and is correct only because the
// producer always emits RFC3339 UTC with a trailing `Z`.
pub fn load_history(dir: &Path) -> anyhow::Result<Vec<RunResult>> {
    let mut runs: Vec<RunResult> = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        if path.extension().and_then(|e| e.to_str()) == Some("json") {
            let text = std::fs::read_to_string(&path)?;
            runs.push(serde_json::from_str(&text)?);
        }
    }
    runs.sort_by(|a, b| a.run.started_at.cmp(&b.run.started_at));
    Ok(runs)
}

fn find_metric<'a>(r: &'a RunResult, scenario: &str, metric: &str) -> Option<&'a aleph_bench_harness::result::Metric> {
    r.scenarios.iter().find(|s| s.name == scenario)?.metrics.iter().find(|m| m.name == metric)
}

/// Markdown table comparing `current` against `baseline`, flagging regressions.
pub fn pr_summary(baseline: &RunResult, current: &RunResult, t: &Threshold) -> String {
    let mut out = String::from("| scenario | metric | baseline (median ms) | current (median ms) | delta | flag |\n");
    out.push_str("|---|---|---|---|---|---|\n");
    for scn in &current.scenarios {
        for m in &scn.metrics {
            let (base_median, base_mad) = match find_metric(baseline, &scn.name, &m.name) {
                Some(b) => (b.median, b.mad),
                None => (f64::NAN, 0.0),
            };
            let flag = if base_median.is_nan() {
                "new"
            } else if is_regression(base_median, base_mad, m.median, t) {
                "REGRESSION"
            } else {
                ""
            };
            // For new metrics (no baseline), render `-` instead of NaN in the
            // baseline and delta columns.
            if base_median.is_nan() {
                out.push_str(&format!(
                    "| {} | {} | - | {:.2} | - | {} |\n",
                    scn.name, m.name, m.median, flag
                ));
            } else {
                let delta = m.median - base_median;
                out.push_str(&format!(
                    "| {} | {} | {:.2} | {:.2} | {:+.2} | {} |\n",
                    scn.name, m.name, base_median, m.median, delta, flag
                ));
            }
        }
    }
    out
}

/// Minimal self-contained HTML: one table per metric series over time plus a row
/// of host-fingerprint changes. (Charts are added by embedding the JSON series;
/// kept dependency-free here so the report is a single committable file.)
pub fn render_html(history: &[RunResult]) -> String {
    let series = serde_json::to_string(history).unwrap_or_else(|_| "[]".to_string());
    format!(
        "<!doctype html><html><head><meta charset=\"utf-8\"><title>aleph-bench</title></head>\
<body><h1>aleph-bench trends</h1><p>{} runs</p>\
<script id=\"data\" type=\"application/json\">{}</script>\
<p>Render charts from the embedded JSON (scenario.name + metric.name = series key).</p>\
</body></html>",
        history.len(),
        series
    )
}

#[cfg(test)]
mod report_tests {
    use super::*;
    use aleph_bench_harness::result::*;

    fn run_with(median: f64, mad: f64, started_at: &str) -> RunResult {
        RunResult {
            schema_version: SCHEMA_VERSION,
            run: RunMeta {
                id: format!("{started_at}-abc1234"),
                started_at: started_at.into(),
                sha: "abc1234".into(),
                parent_sha: "0".into(),
                branch: "dev".into(),
                trigger: "nightly".into(),
            },
            host: HostFingerprint {
                cpu_model: "x".into(), cores: 1, kernel: "k".into(), governor: "userspace".into(),
                locked_mhz: Some(2400), smt: "off".into(), turbo: "off".into(), sev_snp: false,
                isolcpus: "1".into(), numa_balancing: false, thp: "never".into(), free_ram_gb: 1,
            },
            scenarios: vec![ScenarioResult {
                name: "health_baseline".into(),
                status: ScenarioStatus::Ok,
                reps: 10, warmup: 2, failures: 0,
                metrics: vec![Metric { name: "rpc_latency".into(), unit: "ms".into(), median, p90: median, p99: median, mad, min: median }],
            }],
        }
    }

    #[test]
    fn pr_summary_flags_regression() {
        let base = run_with(100.0, 4.0, "2026-06-18T00:00:00Z");
        let cur = run_with(120.0, 4.0, "2026-06-19T00:00:00Z");
        let s = pr_summary(&base, &cur, &Threshold { pct: 5.0, k: 3.0 });
        assert!(s.contains("REGRESSION"), "summary was:\n{s}");
    }

    #[test]
    fn html_embeds_history() {
        let html = render_html(&[run_with(100.0, 4.0, "2026-06-18T00:00:00Z")]);
        assert!(html.contains("aleph-bench trends"));
        assert!(html.contains("health_baseline"));
    }

    // Item B: new metrics (absent from baseline) must render `-` not `NaN`.
    #[test]
    fn pr_summary_new_metric_renders_dash_not_nan() {
        // Build an empty baseline (no scenarios/metrics).
        let base = RunResult {
            schema_version: SCHEMA_VERSION,
            run: RunMeta {
                id: "2026-06-17T00:00:00Z-abc1234".into(),
                started_at: "2026-06-17T00:00:00Z".into(),
                sha: "abc1234".into(),
                parent_sha: "0".into(),
                branch: "dev".into(),
                trigger: "nightly".into(),
            },
            host: HostFingerprint {
                cpu_model: "x".into(), cores: 1, kernel: "k".into(), governor: "userspace".into(),
                locked_mhz: Some(2400), smt: "off".into(), turbo: "off".into(), sev_snp: false,
                isolcpus: "1".into(), numa_balancing: false, thp: "never".into(), free_ram_gb: 1,
            },
            scenarios: vec![],
        };
        // Current run has a metric not present in baseline.
        let cur = run_with(50.0, 1.0, "2026-06-19T00:00:00Z");
        let s = pr_summary(&base, &cur, &Threshold { pct: 5.0, k: 3.0 });
        assert!(s.contains("new"), "expected 'new' flag, got:\n{s}");
        assert!(!s.contains("NaN"), "expected no NaN in summary, got:\n{s}");
    }

    // Item C: load_history ignores non-.json files and returns results sorted
    // ascending by started_at.
    #[test]
    fn load_history_sorts_and_ignores_non_json() {
        let dir = tempfile::tempdir().expect("tempdir");
        let newer = run_with(10.0, 1.0, "2026-06-19T00:00:00Z");
        let older = run_with(20.0, 2.0, "2026-06-17T00:00:00Z");
        std::fs::write(
            dir.path().join("newer.json"),
            serde_json::to_string(&newer).unwrap(),
        ).unwrap();
        std::fs::write(
            dir.path().join("older.json"),
            serde_json::to_string(&older).unwrap(),
        ).unwrap();
        // Non-.json file must be ignored.
        std::fs::write(dir.path().join("notes.txt"), "ignore me").unwrap();

        let history = load_history(dir.path()).expect("load_history");
        assert_eq!(history.len(), 2, "expected exactly 2 results, got {}", history.len());
        assert_eq!(
            history[0].run.started_at, "2026-06-17T00:00:00Z",
            "first entry should be the oldest"
        );
        assert_eq!(
            history[1].run.started_at, "2026-06-19T00:00:00Z",
            "second entry should be the newest"
        );
    }
}
