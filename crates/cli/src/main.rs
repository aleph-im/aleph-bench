//! aleph-bench CLI. `run` drives selected scenarios against a supervisor and
//! writes one versioned JSON result. Wall-clock (run id/timestamp) is stamped
//! here at the process boundary; the engine itself is clock-free.

use std::path::PathBuf;
use std::time::Duration;

use aleph_bench_harness::result::{RunMeta, RunResult, ScenarioResult, SCHEMA_VERSION};
use aleph_bench_harness::scenario::{run_scenario, Ctx, RunCfg, Scenario};
use aleph_bench_orchestrator::{fingerprint, supervisor};
use aleph_bench_scenarios::health_baseline::HealthBaseline;
use aleph_bench_scenarios::microvm_cold_hot::{MicrovmColdHot, MicrovmSpec};
use anyhow::Context as _;
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "aleph-bench")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    Run(RunArgs),
    Report(ReportArgs),
    PrSummary(PrSummaryArgs),
}

#[derive(clap::Parser)]
struct ReportArgs {
    #[arg(long)]
    history: std::path::PathBuf,
    #[arg(long)]
    html_out: std::path::PathBuf,
}

#[derive(clap::Parser)]
struct PrSummaryArgs {
    /// Path to the baseline RunResult JSON file.
    #[arg(long)]
    baseline: PathBuf,
    /// Path to the current RunResult JSON file.
    #[arg(long)]
    current: PathBuf,
    /// Output path for the markdown summary.
    #[arg(long)]
    out: PathBuf,
    /// Relative regression threshold in percent.
    #[arg(long, default_value_t = 5.0)]
    pct: f64,
    /// Noise multiplier (k * MAD).
    #[arg(long, default_value_t = 3.0)]
    k: f64,
    /// Exit with a non-zero code if the summary contains a REGRESSION.
    #[arg(long, default_value_t = false)]
    fail_on_regression: bool,
}

#[derive(Parser)]
struct RunArgs {
    #[arg(long)]
    socket: PathBuf,
    #[arg(long)]
    out: PathBuf,
    #[arg(long)]
    sha: String,
    #[arg(long, default_value = "unknown")]
    parent_sha: String,
    #[arg(long, default_value = "dev")]
    branch: String,
    #[arg(long, default_value = "manual")]
    trigger: String,
    /// Comma-separated scenario names. Default: all v1 scenarios.
    #[arg(long)]
    scenarios: Option<String>,
    #[arg(long, default_value_t = 10)]
    reps: u32,
    #[arg(long, default_value_t = 2)]
    warmup: u32,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Run(args) => run(args).await,
        Cmd::Report(args) => {
            let history = aleph_bench_report::load_history(&args.history)?;
            std::fs::write(&args.html_out, aleph_bench_report::render_html(&history))?;
            println!("wrote {}", args.html_out.display());
            Ok(())
        }
        Cmd::PrSummary(args) => pr_summary_cmd(args),
    }
}

fn pr_summary_cmd(args: PrSummaryArgs) -> anyhow::Result<()> {
    let baseline_text = std::fs::read_to_string(&args.baseline)
        .with_context(|| format!("reading baseline {}", args.baseline.display()))?;
    let current_text = std::fs::read_to_string(&args.current)
        .with_context(|| format!("reading current {}", args.current.display()))?;
    let baseline: aleph_bench_harness::result::RunResult = serde_json::from_str(&baseline_text)
        .with_context(|| format!("deserializing baseline {}", args.baseline.display()))?;
    let current: aleph_bench_harness::result::RunResult = serde_json::from_str(&current_text)
        .with_context(|| format!("deserializing current {}", args.current.display()))?;
    let threshold = aleph_bench_report::regression::Threshold { pct: args.pct, k: args.k };
    let md = aleph_bench_report::pr_summary(&baseline, &current, &threshold);
    // Write the file before checking for regressions so CI can always read it.
    std::fs::write(&args.out, &md)
        .with_context(|| format!("writing summary to {}", args.out.display()))?;
    print!("{md}");
    if args.fail_on_regression && md.contains("REGRESSION") {
        anyhow::bail!("regression(s) detected");
    }
    Ok(())
}

fn selected(names: &Option<String>) -> Vec<String> {
    match names {
        Some(csv) => csv.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect(),
        None => vec!["health_baseline".to_string(), "microvm_cold_hot".to_string()],
    }
}

// Returns Box<dyn Scenario + Send> so run_scenario can accept the trait object
// (run_scenario takes &mut (dyn Scenario + Send)).
fn build_scenario(name: &str) -> Option<Box<dyn Scenario + Send>> {
    match name {
        "health_baseline" => Some(Box::new(HealthBaseline)),
        "microvm_cold_hot" => Some(Box::new(MicrovmColdHot::new(microvm_spec_from_env()))),
        _ => None,
    }
}

// Tier 2 microVM artifacts come from the environment (real kernel/rootfs paths).
fn microvm_spec_from_env() -> MicrovmSpec {
    MicrovmSpec {
        kernel_path: std::env::var("ALEPH_BENCH_KERNEL").unwrap_or_default(),
        rootfs_path: std::env::var("ALEPH_BENCH_ROOTFS").unwrap_or_default(),
        vcpus: 1,
        memory_mib: 256,
        ready_port: 52,
        scope_msgpack: vec![0x80],
        hot_iterations: 10,
    }
}

async fn run(args: RunArgs) -> anyhow::Result<()> {
    let client = supervisor::connect_existing(&args.socket, Duration::from_secs(30))
        .await
        .context("connecting to supervisor")?;
    let ctx = Ctx { client };

    let cfg = RunCfg { warmup: args.warmup, reps: args.reps, max_failure_ratio: 0.2 };
    let mut scenarios: Vec<ScenarioResult> = Vec::new();
    for name in selected(&args.scenarios) {
        match build_scenario(&name) {
            Some(mut scn) => scenarios.push(run_scenario(scn.as_mut(), &ctx, &cfg).await),
            None => anyhow::bail!("unknown scenario: {name}"),
        }
    }

    let now = time::OffsetDateTime::now_utc();
    let ts = now.format(&time::format_description::well_known::Rfc3339)?;
    let short = &args.sha[..args.sha.len().min(7)];
    let id = format!("{ts}-{short}");

    let result = RunResult {
        schema_version: SCHEMA_VERSION,
        run: RunMeta {
            id: id.clone(),
            started_at: ts,
            sha: args.sha,
            parent_sha: args.parent_sha,
            branch: args.branch,
            trigger: args.trigger,
        },
        host: fingerprint::capture(),
        scenarios,
    };

    std::fs::create_dir_all(&args.out)?;
    let path = args.out.join(format!("{id}.json"));
    std::fs::write(&path, serde_json::to_string_pretty(&result)?)?;
    println!("wrote {}", path.display());
    Ok(())
}
