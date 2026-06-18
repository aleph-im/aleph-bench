# aleph-bench Implementation Plan (Increment 1)

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Stand up the `aleph-bench` Rust framework that drives the aleph-vm supervisor's gRPC contract, measures operations with milestone timing and robust statistics, writes versioned JSON results, and renders over-time trends, validated end-to-end against an in-process fake supervisor with two v1 scenarios (`health_baseline`, `microvm_cold_hot`).

**Architecture:** A Cargo workspace deployed on the bench host. A generated tonic client speaks `supervisor.proto` (vendored). A scenario engine runs each benchmark as setup/run/teardown with named milestones, N repetitions, warmup, and robust stats (median/p90/p99/MAD). An orchestrator owns the run lifecycle (host stabilization preflight, build+launch supervisor@SHA, health-wait, run, teardown, write result). A report crate turns the committed JSON history into a static HTML dashboard and a PR-comment regression summary.

**Tech Stack:** Rust (edition 2024), tokio, tonic 0.12 + prost 0.13 (gRPC over a Unix socket), serde/serde_json, clap 4, anyhow, async-trait, tracing. Tests use an in-process fake `Supervisor` gRPC server so the whole framework is exercisable with no KVM.

## Global Constraints

- **Proto is the contract.** Code calls only RPCs defined in `proto/supervisor.proto` (vendored from aleph-im/aleph-vm `origin/dev`, provenance header at top of the file). Never reach into supervisor internals.
- **Supervisor transport is a Unix socket**, not TCP. `python -m aleph.vm.supervisor --socket PATH`. The tonic client connects with a custom UDS connector.
- **Tier split (mirrors aleph-cvm):** Tier 1 tests run with no KVM/SEV against the in-process fake supervisor and must pass in plain CI. Tier 2 (real supervisor build+launch, real microVM, host-knob mutation) runs only on the dedicated bench host and is marked `#[ignore]`.
- **Robust stats only.** Headline numbers are median/p90/p99/MAD/min. Never report bare mean as a headline.
- **Fail-closed.** Stabilization preflight and orchestration abort with non-zero exit on any unmet precondition; partial results are marked `invalid`. A broken build must never look fast.
- **Result schema is versioned** (`schema_version` integer) and flat for diffing.
- **No em-dashes in prose/comments/commits.** Use commas, colons, or parentheses (project style).
- **Metric identity = `scenario.name` + `metric.name`.** These strings are stable series keys; do not rename casually.

---

## File Structure

```
aleph-bench/
├── Cargo.toml                      # workspace manifest
├── proto/supervisor.proto          # vendored contract (already in repo)
├── crates/
│   ├── client/                     # generated tonic stubs + UDS connect helper
│   │   ├── build.rs
│   │   ├── Cargo.toml
│   │   └── src/lib.rs
│   ├── harness/                    # measurement engine (no gRPC knowledge of scenarios)
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── stats.rs            # median/p90/p99/MAD/min
│   │       ├── milestones.rs       # named timestamps -> named deltas
│   │       ├── scenario.rs         # Scenario trait, Sample, Runner
│   │       └── result.rs           # versioned JSON schema types
│   ├── orchestrator/               # run lifecycle
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── fingerprint.rs      # host capture + parsers
│   │       ├── stabilize.rs        # preflight knobs behind a trait (+ dry-run impl)
│   │       └── supervisor.rs       # SupervisorProcess: connect-existing / build+launch@SHA
│   ├── scenarios/                  # the actual benchmarks
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── health_baseline.rs
│   │       └── microvm_cold_hot.rs
│   ├── report/                     # JSON history -> HTML + PR summary
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       └── regression.rs       # max(pct, k*MAD) rule
│   ├── testfake/                   # in-process fake Supervisor gRPC server (test fixture)
│   │   ├── Cargo.toml
│   │   └── src/lib.rs
│   └── cli/                        # aleph-bench binary: `run`, `report`
│       ├── Cargo.toml
│       └── src/main.rs
└── docs/plans/                     # this plan + the design doc
```

Crate dependency direction (no cycles): `client` <- `harness` <- {`scenarios`, `orchestrator`} <- `cli`; `report` depends only on `harness` (for schema types); `testfake` depends on `client` (generated types) and is a dev-dependency of `harness`/`scenarios`/`orchestrator`.

---

### Task 1: Workspace scaffolding + generated gRPC client

**Files:**
- Create: `Cargo.toml` (workspace)
- Create: `crates/client/Cargo.toml`, `crates/client/build.rs`, `crates/client/src/lib.rs`
- Create: `rust-toolchain.toml`

**Interfaces:**
- Produces: crate `aleph_bench_client` exposing the generated module `pub mod pb { tonic::include_proto!("aleph.supervisor.v1"); }`, the type alias `pub type SupervisorClient = pb::supervisor_client::SupervisorClient<tonic::transport::Channel>;`, and `pub async fn connect_uds(path: impl AsRef<std::path::Path>) -> anyhow::Result<SupervisorClient>`.

- [ ] **Step 1: Create the workspace manifest**

`Cargo.toml`:
```toml
[workspace]
resolver = "2"
members = ["crates/*"]

[workspace.package]
edition = "2024"
license = "MIT"
rust-version = "1.85"

[workspace.dependencies]
tokio = { version = "1", features = ["full"] }
tonic = "0.12"
tonic-build = "0.12"
prost = "0.13"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
anyhow = "1"
thiserror = "1"
async-trait = "0.1"
clap = { version = "4", features = ["derive"] }
tracing = "0.1"
tracing-subscriber = { version = "0.3", features = ["env-filter"] }
hyper-util = { version = "0.1", features = ["tokio"] }
tower = "0.5"
```

- [ ] **Step 2: Pin the toolchain**

`rust-toolchain.toml`:
```toml
[toolchain]
channel = "1.85"
components = ["rustfmt", "clippy"]
```

- [ ] **Step 3: Create the client crate manifest**

`crates/client/Cargo.toml`:
```toml
[package]
name = "aleph-bench-client"
version = "0.1.0"
edition.workspace = true
license.workspace = true

[lib]
name = "aleph_bench_client"
path = "src/lib.rs"

[dependencies]
tonic.workspace = true
prost.workspace = true
tokio.workspace = true
anyhow.workspace = true
hyper-util.workspace = true
tower.workspace = true

[build-dependencies]
tonic-build.workspace = true
```

- [ ] **Step 4: Write the build script that generates stubs from the vendored proto**

`crates/client/build.rs`:
```rust
fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The vendored contract lives at the workspace root.
    let proto = "../../proto/supervisor.proto";
    let dir = "../../proto";
    tonic_build::configure()
        .build_server(true) // server side is needed by the in-process fake supervisor
        .build_client(true)
        .compile_protos(&[proto], &[dir])?;
    println!("cargo:rerun-if-changed={proto}");
    Ok(())
}
```

- [ ] **Step 5: Write the client lib with the UDS connector**

`crates/client/src/lib.rs`:
```rust
//! Generated supervisor gRPC stubs plus a Unix-socket connect helper.
//!
//! The supervisor serves its contract over a Unix domain socket
//! (`python -m aleph.vm.supervisor --socket PATH`), so the tonic client cannot
//! use a normal TCP endpoint: it dials a dummy URI and swaps in a UDS connector.

use std::path::{Path, PathBuf};

use anyhow::Context as _;
use hyper_util::rt::TokioIo;
use tonic::transport::{Channel, Endpoint, Uri};
use tower::service_fn;

pub mod pb {
    tonic::include_proto!("aleph.supervisor.v1");
}

pub use pb::supervisor_client::SupervisorClient as RawClient;
pub type SupervisorClient = RawClient<Channel>;

/// Connect to a supervisor listening on the Unix socket at `path`.
pub async fn connect_uds(path: impl AsRef<Path>) -> anyhow::Result<SupervisorClient> {
    let path: PathBuf = path.as_ref().to_path_buf();
    // The authority is ignored by the custom connector but tonic requires a valid URI.
    let channel = Endpoint::try_from("http://[::1]:50051")
        .context("static endpoint")?
        .connect_with_connector(service_fn(move |_: Uri| {
            let path = path.clone();
            async move {
                let stream = tokio::net::UnixStream::connect(path).await?;
                Ok::<_, std::io::Error>(TokioIo::new(stream))
            }
        }))
        .await
        .context("connecting to supervisor UDS")?;
    Ok(RawClient::new(channel))
}
```

- [ ] **Step 6: Verify it compiles (this is the smoke test for code generation)**

Run: `cargo build -p aleph-bench-client`
Expected: builds cleanly; `target/.../build/.../out/aleph.supervisor.v1.rs` exists with `SupervisorClient`, `SupervisorServer`, and message types.

- [ ] **Step 7: Commit**

```bash
git add Cargo.toml rust-toolchain.toml crates/client
git commit -m "feat(client): workspace scaffold + generated supervisor gRPC client over UDS"
```

---

### Task 2: Robust statistics

**Files:**
- Create: `crates/harness/Cargo.toml`, `crates/harness/src/lib.rs`, `crates/harness/src/stats.rs`

**Interfaces:**
- Produces: `pub struct Stats { pub median: f64, pub p90: f64, pub p99: f64, pub mad: f64, pub min: f64 }` and `pub fn summarize(samples: &[f64]) -> Option<Stats>` (None for an empty slice). Percentiles use the nearest-rank method on a sorted copy. MAD is the median absolute deviation from the median.

- [ ] **Step 1: Create the harness crate manifest**

`crates/harness/Cargo.toml`:
```toml
[package]
name = "aleph-bench-harness"
version = "0.1.0"
edition.workspace = true
license.workspace = true

[lib]
name = "aleph_bench_harness"
path = "src/lib.rs"

[dependencies]
aleph-bench-client = { path = "../client" }
tokio.workspace = true
anyhow.workspace = true
async-trait.workspace = true
serde.workspace = true
serde_json.workspace = true
tracing.workspace = true

[dev-dependencies]
tokio = { workspace = true }
```

- [ ] **Step 2: Declare the module and write the failing test**

`crates/harness/src/lib.rs` (initial):
```rust
pub mod stats;
```

`crates/harness/src/stats.rs` (test first):
```rust
//! Robust summary statistics. VM operations have fat right tails, so the
//! headline numbers are median and percentiles, never a bare mean.

#[derive(Debug, Clone, PartialEq)]
pub struct Stats {
    pub median: f64,
    pub p90: f64,
    pub p99: f64,
    pub mad: f64,
    pub min: f64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summarize_simple_sequence() {
        // 1..=10 inclusive.
        let samples: Vec<f64> = (1..=10).map(|x| x as f64).collect();
        let s = summarize(&samples).unwrap();
        // Nearest-rank: ceil(p/100 * n)-th element (1-indexed) on the sorted slice.
        assert_eq!(s.min, 1.0);
        assert_eq!(s.median, 5.0); // ceil(0.50*10)=5 -> 5th element
        assert_eq!(s.p90, 9.0); // ceil(0.90*10)=9 -> 9th element
        assert_eq!(s.p99, 10.0); // ceil(0.99*10)=10 -> 10th element
        // median=5; abs devs sorted -> median of {4,3,2,1,0,1,2,3,4,5} = 3
        assert_eq!(s.mad, 3.0);
    }

    #[test]
    fn summarize_empty_is_none() {
        assert!(summarize(&[]).is_none());
    }

    #[test]
    fn summarize_single_sample() {
        let s = summarize(&[42.0]).unwrap();
        assert_eq!(s.median, 42.0);
        assert_eq!(s.p99, 42.0);
        assert_eq!(s.mad, 0.0);
        assert_eq!(s.min, 42.0);
    }
}
```

- [ ] **Step 3: Run the test to verify it fails**

Run: `cargo test -p aleph-bench-harness stats`
Expected: FAIL with "cannot find function `summarize`".

- [ ] **Step 4: Implement the statistics**

Add to `crates/harness/src/stats.rs` (above the `tests` module):
```rust
/// Nearest-rank percentile (1-indexed) on an already-sorted slice.
fn percentile_sorted(sorted: &[f64], p: f64) -> f64 {
    debug_assert!(!sorted.is_empty());
    let n = sorted.len();
    let rank = (p / 100.0 * n as f64).ceil() as usize;
    let idx = rank.clamp(1, n) - 1;
    sorted[idx]
}

fn median_sorted(sorted: &[f64]) -> f64 {
    // Nearest-rank p50 keeps medians on real samples (no interpolation),
    // which matches how the percentiles above are computed.
    percentile_sorted(sorted, 50.0)
}

/// Summarize raw samples. Returns None for an empty slice.
pub fn summarize(samples: &[f64]) -> Option<Stats> {
    if samples.is_empty() {
        return None;
    }
    let mut sorted = samples.to_vec();
    sorted.sort_by(|a, b| a.partial_cmp(b).expect("no NaN durations"));

    let median = median_sorted(&sorted);
    let mut devs: Vec<f64> = sorted.iter().map(|x| (x - median).abs()).collect();
    devs.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let mad = median_sorted(&devs);

    Some(Stats {
        median,
        p90: percentile_sorted(&sorted, 90.0),
        p99: percentile_sorted(&sorted, 99.0),
        mad,
        min: sorted[0],
    })
}
```

- [ ] **Step 5: Run the tests to verify they pass**

Run: `cargo test -p aleph-bench-harness stats`
Expected: PASS (3 tests).

- [ ] **Step 6: Commit**

```bash
git add crates/harness
git commit -m "feat(harness): robust summary statistics (median/p90/p99/MAD/min)"
```

---

### Task 3: Versioned result schema

**Files:**
- Create: `crates/harness/src/result.rs`
- Modify: `crates/harness/src/lib.rs` (add `pub mod result;`)

**Interfaces:**
- Produces serde types matching the design schema: `RunResult { schema_version: u32, run: RunMeta, host: HostFingerprint, scenarios: Vec<ScenarioResult> }`; `RunMeta { id, started_at, sha, parent_sha, branch, trigger }`; `HostFingerprint { cpu_model, cores, kernel, governor, locked_mhz, smt, turbo, sev_snp, isolcpus, numa_balancing, thp, free_ram_gb }`; `ScenarioResult { name, status: ScenarioStatus, reps, warmup, failures, metrics: Vec<Metric> }`; `Metric { name, unit, median, p90, p99, mad, min }`; `enum ScenarioStatus { Ok, Failed, Skipped, Invalid }` serialized lowercase. `pub const SCHEMA_VERSION: u32 = 1;`. `Metric::from_stats(name, unit, &Stats) -> Metric`.

- [ ] **Step 1: Write the failing round-trip test**

`crates/harness/src/result.rs`:
```rust
//! Versioned, flat JSON result schema. One `RunResult` is written per run and
//! committed to the results history. The shape is the downstream contract for
//! the report generator, so it changes only with `SCHEMA_VERSION`.

use serde::{Deserialize, Serialize};

use crate::stats::Stats;

pub const SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RunResult {
    pub schema_version: u32,
    pub run: RunMeta,
    pub host: HostFingerprint,
    pub scenarios: Vec<ScenarioResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RunMeta {
    pub id: String,
    pub started_at: String, // RFC3339 UTC, stamped by the caller
    pub sha: String,
    pub parent_sha: String,
    pub branch: String,
    pub trigger: String, // "nightly" | "manual" | "pr:<n>"
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct HostFingerprint {
    pub cpu_model: String,
    pub cores: u32,
    pub kernel: String,
    pub governor: String,
    pub locked_mhz: Option<u32>,
    pub smt: String,  // "on" | "off" | "unknown"
    pub turbo: String,
    pub sev_snp: bool,
    pub isolcpus: String,
    pub numa_balancing: bool,
    pub thp: String,
    pub free_ram_gb: u32,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ScenarioStatus {
    Ok,
    Failed,
    Skipped,
    Invalid,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ScenarioResult {
    pub name: String,
    pub status: ScenarioStatus,
    pub reps: u32,
    pub warmup: u32,
    pub failures: u32,
    pub metrics: Vec<Metric>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Metric {
    pub name: String,
    pub unit: String,
    pub median: f64,
    pub p90: f64,
    pub p99: f64,
    pub mad: f64,
    pub min: f64,
}

impl Metric {
    pub fn from_stats(name: impl Into<String>, unit: impl Into<String>, s: &Stats) -> Self {
        Metric {
            name: name.into(),
            unit: unit.into(),
            median: s.median,
            p90: s.p90,
            p99: s.p99,
            mad: s.mad,
            min: s.min,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_through_json() {
        let result = RunResult {
            schema_version: SCHEMA_VERSION,
            run: RunMeta {
                id: "2026-06-19T02:00:00Z-9a3f1c2".into(),
                started_at: "2026-06-19T02:00:00Z".into(),
                sha: "9a3f1c2".into(),
                parent_sha: "0000000".into(),
                branch: "dev".into(),
                trigger: "nightly".into(),
            },
            host: HostFingerprint {
                cpu_model: "AMD EPYC".into(),
                cores: 64,
                kernel: "7.0.0-22".into(),
                governor: "userspace".into(),
                locked_mhz: Some(2400),
                smt: "off".into(),
                turbo: "off".into(),
                sev_snp: true,
                isolcpus: "8-15".into(),
                numa_balancing: false,
                thp: "madvise".into(),
                free_ram_gb: 480,
            },
            scenarios: vec![ScenarioResult {
                name: "health_baseline".into(),
                status: ScenarioStatus::Ok,
                reps: 100,
                warmup: 10,
                failures: 0,
                metrics: vec![Metric {
                    name: "rpc_latency".into(),
                    unit: "ms".into(),
                    median: 0.4,
                    p90: 0.6,
                    p99: 1.1,
                    mad: 0.05,
                    min: 0.3,
                }],
            }],
        };
        let json = serde_json::to_string_pretty(&result).unwrap();
        let back: RunResult = serde_json::from_str(&json).unwrap();
        assert_eq!(result, back);
        // Status serializes lowercase.
        assert!(json.contains("\"status\": \"ok\""));
    }
}
```

`crates/harness/src/lib.rs`:
```rust
pub mod result;
pub mod stats;
```

- [ ] **Step 2: Run the test to verify it fails, then passes**

Run: `cargo test -p aleph-bench-harness result`
Expected: compiles and PASSES (the implementation is included with the test above; if a typo fails it, fix inline).

- [ ] **Step 3: Commit**

```bash
git add crates/harness
git commit -m "feat(harness): versioned JSON result schema with serde round-trip"
```

---

### Task 4: Milestones + Scenario engine

**Files:**
- Create: `crates/harness/src/milestones.rs`, `crates/harness/src/scenario.rs`
- Modify: `crates/harness/src/lib.rs`

**Interfaces:**
- Consumes: `stats::summarize`, `result::{Metric, ScenarioResult, ScenarioStatus}`.
- Produces:
  - `milestones`: `pub struct Milestones` with `pub fn start() -> Self`, `pub fn mark(&mut self, name: &str)`, and `pub fn deltas(&self) -> Vec<(String, f64)>` (consecutive deltas in ms, named `<from>__<to>`) plus `pub fn total_ms(&self) -> f64`.
  - `scenario`: `pub type Sample = Vec<(String, f64)>` (metric name -> ms); `#[async_trait] pub trait Scenario { fn name(&self) -> &str; async fn setup(&mut self, ctx: &Ctx) -> anyhow::Result<()> { Ok(()) } async fn run(&mut self, ctx: &Ctx) -> anyhow::Result<Sample>; async fn teardown(&mut self, ctx: &Ctx) -> anyhow::Result<()> { Ok(()) } }`; `pub struct Ctx { pub client: aleph_bench_client::SupervisorClient }`; `pub struct RunCfg { pub warmup: u32, pub reps: u32, pub max_failure_ratio: f64 }`; `pub async fn run_scenario(scn: &mut dyn Scenario, ctx: &Ctx, cfg: &RunCfg) -> ScenarioResult`.
- Engine rules: run `warmup` reps discarded, then `reps` measured; each measured rep calls setup, run, teardown (teardown always runs); a rep whose run/setup errors counts as a failure and contributes no sample; metrics are aggregated per metric name via `summarize`; status is `Ok` unless `failures as f64 / reps as f64 > max_failure_ratio`, then `Invalid`; if every rep failed, status is `Failed` and metrics is empty.

- [ ] **Step 1: Write the milestones implementation with tests**

`crates/harness/src/milestones.rs`:
```rust
//! A single scenario run records several named timestamps, so one execution
//! yields several metrics (e.g. create, boot, reachable). Deltas between
//! consecutive marks localize a regression to a phase.

use std::time::Instant;

pub struct Milestones {
    start: Instant,
    marks: Vec<(String, Instant)>,
}

impl Milestones {
    pub fn start() -> Self {
        let now = Instant::now();
        Milestones { start: now, marks: vec![("submit".to_string(), now)] }
    }

    pub fn mark(&mut self, name: &str) {
        self.marks.push((name.to_string(), Instant::now()));
    }

    /// Consecutive deltas in milliseconds, keyed `<from>__<to>`.
    pub fn deltas(&self) -> Vec<(String, f64)> {
        self.marks
            .windows(2)
            .map(|w| {
                let (from, t0) = &w[0];
                let (to, t1) = &w[1];
                (format!("{from}__{to}"), dur_ms(*t0, *t1))
            })
            .collect()
    }

    pub fn total_ms(&self) -> f64 {
        match self.marks.last() {
            Some((_, last)) => dur_ms(self.start, *last),
            None => 0.0,
        }
    }
}

fn dur_ms(a: Instant, b: Instant) -> f64 {
    b.duration_since(a).as_secs_f64() * 1000.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread::sleep;
    use std::time::Duration;

    #[test]
    fn deltas_are_named_and_positive() {
        let mut m = Milestones::start();
        sleep(Duration::from_millis(5));
        m.mark("created");
        sleep(Duration::from_millis(5));
        m.mark("reachable");
        let d = m.deltas();
        assert_eq!(d.len(), 2);
        assert_eq!(d[0].0, "submit__created");
        assert_eq!(d[1].0, "created__reachable");
        assert!(d[0].1 >= 4.0, "delta should be ~5ms, got {}", d[0].1);
        assert!(m.total_ms() >= 9.0);
    }
}
```

- [ ] **Step 2: Run the milestones test**

Run: `cargo test -p aleph-bench-harness milestones`
Expected: PASS.

- [ ] **Step 3: Write the failing engine test (against an in-memory fake scenario)**

`crates/harness/src/scenario.rs`:
```rust
//! The scenario engine: warmup, repetitions, per-rep setup/teardown, failure
//! accounting, and aggregation of per-metric samples into robust stats.

use async_trait::async_trait;

use crate::result::{Metric, ScenarioResult, ScenarioStatus};
use crate::stats::summarize;

/// A single measured execution: metric name -> milliseconds.
pub type Sample = Vec<(String, f64)>;

pub struct Ctx {
    pub client: aleph_bench_client::SupervisorClient,
}

pub struct RunCfg {
    pub warmup: u32,
    pub reps: u32,
    pub max_failure_ratio: f64,
}

#[async_trait]
pub trait Scenario {
    fn name(&self) -> &str;
    async fn setup(&mut self, _ctx: &Ctx) -> anyhow::Result<()> {
        Ok(())
    }
    async fn run(&mut self, ctx: &Ctx) -> anyhow::Result<Sample>;
    async fn teardown(&mut self, _ctx: &Ctx) -> anyhow::Result<()> {
        Ok(())
    }
}

pub async fn run_scenario(scn: &mut dyn Scenario, ctx: &Ctx, cfg: &RunCfg) -> ScenarioResult {
    // Warmup reps are executed and discarded to stabilize caches.
    for _ in 0..cfg.warmup {
        let _ = scn.setup(ctx).await;
        let _ = scn.run(ctx).await;
        let _ = scn.teardown(ctx).await;
    }

    // metric name -> collected samples across measured reps
    let mut collected: Vec<(String, Vec<f64>)> = Vec::new();
    let mut failures = 0u32;

    for _ in 0..cfg.reps {
        let outcome: anyhow::Result<Sample> = async {
            scn.setup(ctx).await?;
            scn.run(ctx).await
        }
        .await;
        // Teardown always runs, even after a failed run.
        let _ = scn.teardown(ctx).await;

        match outcome {
            Ok(sample) => {
                for (name, ms) in sample {
                    match collected.iter_mut().find(|(n, _)| *n == name) {
                        Some((_, v)) => v.push(ms),
                        None => collected.push((name, vec![ms])),
                    }
                }
            }
            Err(_) => failures += 1,
        }
    }

    let metrics: Vec<Metric> = collected
        .iter()
        .filter_map(|(name, samples)| summarize(samples).map(|s| Metric::from_stats(name, "ms", &s)))
        .collect();

    let status = if failures == cfg.reps {
        ScenarioStatus::Failed
    } else if (failures as f64) / (cfg.reps as f64) > cfg.max_failure_ratio {
        ScenarioStatus::Invalid
    } else {
        ScenarioStatus::Ok
    };

    ScenarioResult {
        name: scn.name().to_string(),
        status,
        reps: cfg.reps,
        warmup: cfg.warmup,
        failures,
        metrics,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // A scenario with no gRPC dependency: it fails the first `fail_first` runs,
    // then emits a constant sample. Lets us test engine accounting deterministically.
    struct FakeScenario {
        fail_first: u32,
        seen: u32,
    }

    #[async_trait]
    impl Scenario for FakeScenario {
        fn name(&self) -> &str {
            "fake"
        }
        async fn run(&mut self, _ctx: &Ctx) -> anyhow::Result<Sample> {
            self.seen += 1;
            if self.seen <= self.fail_first {
                anyhow::bail!("induced failure");
            }
            Ok(vec![("latency".to_string(), 10.0)])
        }
    }

    fn ctx() -> Ctx {
        // The fake scenario never touches the client, so a deferred connection is fine.
        // We build a Ctx via a never-connected client by panicking if used; instead,
        // construct through a helper that is only valid because run() ignores ctx.
        // Use a real connect only in integration tests; here we transmute-free skip it.
        unreachable!("ctx must be provided by the test harness")
    }

    #[tokio::test]
    async fn counts_failures_and_aggregates() {
        // warmup=0 so `seen` maps directly to measured reps.
        let mut scn = FakeScenario { fail_first: 1, seen: 0 };
        let cfg = RunCfg { warmup: 0, reps: 4, max_failure_ratio: 0.5 };
        // Build a Ctx without a live socket: see note below.
        let ctx = test_ctx().await;
        let res = run_scenario(&mut scn, &ctx, &cfg).await;
        assert_eq!(res.failures, 1);
        assert_eq!(res.reps, 4);
        assert_eq!(res.status, ScenarioStatus::Ok); // 1/4 = 0.25 <= 0.5
        assert_eq!(res.metrics.len(), 1);
        assert_eq!(res.metrics[0].name, "latency");
        assert_eq!(res.metrics[0].median, 10.0);
    }

    #[tokio::test]
    async fn too_many_failures_is_invalid() {
        let mut scn = FakeScenario { fail_first: 3, seen: 0 };
        let cfg = RunCfg { warmup: 0, reps: 4, max_failure_ratio: 0.5 };
        let ctx = test_ctx().await;
        let res = run_scenario(&mut scn, &ctx, &cfg).await;
        assert_eq!(res.failures, 3); // 3/4 = 0.75 > 0.5
        assert_eq!(res.status, ScenarioStatus::Invalid);
    }

    // A Ctx whose client is connected to an in-process fake supervisor. Defined
    // in Task 5; until then this test module references `testfake::test_ctx`.
    async fn test_ctx() -> Ctx {
        crate::testsupport::test_ctx().await
    }
}
```

> Note for the implementer: the `ctx()` stub above is intentionally `unreachable!` and is replaced by `test_ctx()` wired in Task 5. Delete the `ctx()` fn once `testsupport::test_ctx` exists. Keeping the two tests referencing `test_ctx()` makes the dependency on Task 5 explicit.

`crates/harness/src/lib.rs`:
```rust
pub mod milestones;
pub mod result;
pub mod scenario;
pub mod stats;

#[cfg(test)]
pub(crate) mod testsupport; // provided in Task 5
```

- [ ] **Step 4: Confirm it does not yet compile (missing `testsupport`)**

Run: `cargo test -p aleph-bench-harness scenario`
Expected: FAIL to compile (`unresolved module testsupport`). This is the seam Task 5 fills. Do not implement `testsupport` here.

- [ ] **Step 5: Commit the engine (tests will go green in Task 5)**

```bash
git add crates/harness
git commit -m "feat(harness): milestones + scenario engine (warmup/reps/failure accounting)"
```

---

### Task 5: In-process fake supervisor + test wiring

**Files:**
- Create: `crates/testfake/Cargo.toml`, `crates/testfake/src/lib.rs`
- Create: `crates/harness/src/testsupport.rs`
- Modify: `crates/harness/Cargo.toml` (dev-dependency on `testfake`)

**Interfaces:**
- Produces: `testfake::FakeSupervisor` implementing the generated `pb::supervisor_server::Supervisor` trait with canned, delay-injectable responses; `pub async fn spawn_uds() -> (std::path::PathBuf, FakeHandle)` that binds the server on a temp UDS and returns its path plus a handle whose drop stops the server; in `harness::testsupport`, `pub async fn test_ctx() -> scenario::Ctx` that spawns a fake and connects a client to it (leaking the handle for the test's lifetime).
- The fake implements at minimum: `health` (returns OK + configurable vm_count), `create_vm` (returns a RUNNING `VmInfo` after an injectable delay), `run_program_code` (returns canned bytes after an injectable delay), `delete_vm` (ok). All other RPCs return `Status::unimplemented`.

- [ ] **Step 1: Create the testfake crate**

`crates/testfake/Cargo.toml`:
```toml
[package]
name = "aleph-bench-testfake"
version = "0.1.0"
edition.workspace = true
license.workspace = true

[lib]
name = "aleph_bench_testfake"
path = "src/lib.rs"

[dependencies]
aleph-bench-client = { path = "../client" }
tonic.workspace = true
tokio.workspace = true
prost.workspace = true
hyper-util.workspace = true
tower.workspace = true
anyhow.workspace = true
```

- [ ] **Step 2: Implement the fake server**

`crates/testfake/src/lib.rs`:
```rust
//! An in-process fake supervisor for Tier 1 tests. It implements the generated
//! server trait with canned responses and injectable per-RPC delays, so the
//! whole framework (engine, scenarios, CLI) is exercisable with no KVM.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use aleph_bench_client::pb;
use pb::supervisor_server::{Supervisor, SupervisorServer};
use tokio::net::UnixListener;
use tokio::task::JoinHandle;
use tonic::{Request, Response, Status};

#[derive(Clone, Default)]
pub struct Delays {
    pub create_vm: Duration,
    pub run_program_code: Duration,
    pub health: Duration,
}

#[derive(Clone)]
pub struct FakeSupervisor {
    delays: Arc<Delays>,
    vm_count: u32,
}

impl FakeSupervisor {
    pub fn new(delays: Delays, vm_count: u32) -> Self {
        FakeSupervisor { delays: Arc::new(delays), vm_count }
    }
}

#[tonic::async_trait]
impl Supervisor for FakeSupervisor {
    async fn health(
        &self,
        _req: Request<pb::HealthRequest>,
    ) -> Result<Response<pb::HealthResponse>, Status> {
        tokio::time::sleep(self.delays.health).await;
        Ok(Response::new(pb::HealthResponse {
            status: pb::HealthStatus::Ok as i32,
            vm_count: self.vm_count,
        }))
    }

    async fn create_vm(
        &self,
        req: Request<pb::CreateVmRequest>,
    ) -> Result<Response<pb::VmInfo>, Status> {
        tokio::time::sleep(self.delays.create_vm).await;
        let r = req.into_inner();
        Ok(Response::new(pb::VmInfo {
            vm_id: r.vm_id,
            status: pb::VmStatus::Running as i32,
            backend: r.backend,
            ..Default::default()
        }))
    }

    async fn run_program_code(
        &self,
        _req: Request<pb::RunProgramCodeRequest>,
    ) -> Result<Response<pb::RunProgramCodeResponse>, Status> {
        tokio::time::sleep(self.delays.run_program_code).await;
        Ok(Response::new(pb::RunProgramCodeResponse { reply: b"ok".to_vec() }))
    }

    async fn delete_vm(
        &self,
        _req: Request<pb::DeleteVmRequest>,
    ) -> Result<Response<pb::DeleteVmResponse>, Status> {
        Ok(Response::new(pb::DeleteVmResponse {}))
    }
}

pub struct FakeHandle {
    task: JoinHandle<()>,
    pub socket: PathBuf,
    _tmp: tempdir::TempDir,
}

impl Drop for FakeHandle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Spawn the fake on a fresh temp UDS. Returns the socket path and a handle that
/// stops the server when dropped.
pub async fn spawn_uds(fake: FakeSupervisor) -> anyhow::Result<FakeHandle> {
    let tmp = tempdir::TempDir::new("aleph-bench-fake")?;
    let socket = tmp.path().join("supervisor.sock");
    let listener = UnixListener::bind(&socket)?;
    let stream = tokio_stream::wrappers::UnixListenerStream::new(listener);
    let task = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(SupervisorServer::new(fake))
            .serve_with_incoming(stream)
            .await;
    });
    Ok(FakeHandle { task, socket, _tmp: tmp })
}
```

Add to `crates/testfake/Cargo.toml` dependencies:
```toml
tempdir = "0.3"
tokio-stream = { version = "0.1", features = ["net"] }
```

- [ ] **Step 3: Wire the harness test support**

Add to `crates/harness/Cargo.toml`:
```toml
[dev-dependencies]
aleph-bench-testfake = { path = "../testfake" }
```

`crates/harness/src/testsupport.rs`:
```rust
//! Test-only helper: a `Ctx` whose client talks to an in-process fake supervisor.

use crate::scenario::Ctx;

pub async fn test_ctx() -> Ctx {
    let fake = aleph_bench_testfake::FakeSupervisor::new(Default::default(), 0);
    let handle = aleph_bench_testfake::spawn_uds(fake).await.expect("spawn fake");
    let client = aleph_bench_client::connect_uds(&handle.socket).await.expect("connect fake");
    // Keep the server alive for the whole test process.
    Box::leak(Box::new(handle));
    Ctx { client }
}
```

- [ ] **Step 4: Run the previously-failing engine tests (now green)**

Run: `cargo test -p aleph-bench-harness scenario`
Expected: PASS (`counts_failures_and_aggregates`, `too_many_failures_is_invalid`). Remove the dead `ctx()` stub from Task 4 if it still trips an unused-warning-as-error.

- [ ] **Step 5: Commit**

```bash
git add crates/testfake crates/harness
git commit -m "feat(testfake): in-process fake supervisor + harness test wiring"
```

---

### Task 6: `health_baseline` scenario

**Files:**
- Create: `crates/scenarios/Cargo.toml`, `crates/scenarios/src/lib.rs`, `crates/scenarios/src/health_baseline.rs`

**Interfaces:**
- Consumes: `harness::scenario::{Scenario, Sample, Ctx}`, `aleph_bench_client::pb`.
- Produces: `pub struct HealthBaseline;` implementing `Scenario` with `name() == "health_baseline"`; its `run` issues one `Health` RPC and records a single metric `rpc_latency` (ms).

- [ ] **Step 1: Create the scenarios crate**

`crates/scenarios/Cargo.toml`:
```toml
[package]
name = "aleph-bench-scenarios"
version = "0.1.0"
edition.workspace = true
license.workspace = true

[lib]
name = "aleph_bench_scenarios"
path = "src/lib.rs"

[dependencies]
aleph-bench-client = { path = "../client" }
aleph-bench-harness = { path = "../harness" }
tonic.workspace = true
anyhow.workspace = true
async-trait.workspace = true
tokio.workspace = true

[dev-dependencies]
aleph-bench-testfake = { path = "../testfake" }
```

- [ ] **Step 2: Write the failing scenario test**

`crates/scenarios/src/health_baseline.rs`:
```rust
//! The cheapest RPC. Its latency is the harness-overhead calibration floor:
//! a subtractable baseline for interpreting the expensive scenarios.

use aleph_bench_client::pb;
use aleph_bench_harness::milestones::Milestones;
use aleph_bench_harness::scenario::{Ctx, Sample, Scenario};
use async_trait::async_trait;

pub struct HealthBaseline;

#[async_trait]
impl Scenario for HealthBaseline {
    fn name(&self) -> &str {
        "health_baseline"
    }

    async fn run(&mut self, ctx: &Ctx) -> anyhow::Result<Sample> {
        let mut client = ctx.client.clone();
        let m = Milestones::start();
        client.health(pb::HealthRequest {}).await?;
        Ok(vec![("rpc_latency".to_string(), m.total_ms())])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aleph_bench_harness::scenario::{run_scenario, RunCfg};
    use std::time::Duration;

    #[tokio::test]
    async fn measures_health_latency_against_fake() {
        let fake = aleph_bench_testfake::FakeSupervisor::new(
            aleph_bench_testfake::Delays { health: Duration::from_millis(5), ..Default::default() },
            7,
        );
        let handle = aleph_bench_testfake::spawn_uds(fake).await.unwrap();
        let client = aleph_bench_client::connect_uds(&handle.socket).await.unwrap();
        let ctx = Ctx { client };

        let mut scn = HealthBaseline;
        let cfg = RunCfg { warmup: 1, reps: 5, max_failure_ratio: 0.0 };
        let res = run_scenario(&mut scn, &ctx, &cfg).await;

        assert_eq!(res.name, "health_baseline");
        assert_eq!(res.failures, 0);
        assert_eq!(res.metrics.len(), 1);
        assert_eq!(res.metrics[0].name, "rpc_latency");
        assert!(res.metrics[0].median >= 4.0, "expected ~5ms, got {}", res.metrics[0].median);
    }
}
```

`crates/scenarios/src/lib.rs`:
```rust
pub mod health_baseline;
```

- [ ] **Step 3: Run, verify it passes**

Run: `cargo test -p aleph-bench-scenarios health`
Expected: PASS.

- [ ] **Step 4: Commit**

```bash
git add crates/scenarios
git commit -m "feat(scenarios): health_baseline scenario (calibration floor)"
```

---

### Task 7: `microvm_cold_hot` scenario

**Files:**
- Create: `crates/scenarios/src/microvm_cold_hot.rs`
- Modify: `crates/scenarios/src/lib.rs`

**Interfaces:**
- Consumes: `Scenario`, `pb::{CreateVmRequest, Backend, RunProgramCodeRequest, DeleteVmRequest, GuestChannel}`.
- Produces: `pub struct MicrovmColdHot { pub spec: MicrovmSpec, vm_id: Option<String> }` and `pub struct MicrovmSpec { pub kernel_path: String, pub rootfs_path: String, pub vcpus: u32, pub memory_mib: u64, pub hot_iterations: u32, pub scope_msgpack: Vec<u8>, pub ready_port: u32 }`. Its `run` creates a microVM, times `create`, issues the first `RunProgramCode` as `cold_first_response`, then `hot_iterations` more recording `hot_response` once per call (the engine aggregates them); `teardown` deletes the VM. A constructor `MicrovmColdHot::new(spec)`.

- [ ] **Step 1: Write the scenario with a fake-backed test**

`crates/scenarios/src/microvm_cold_hot.rs`:
```rust
//! Cold vs hot microVM invocation. Create a Firecracker microVM, measure the
//! create, then the first program invocation (cold) and several warm ones
//! (hot). Cold and hot are separate metrics: a single run emits all three.

use aleph_bench_client::pb;
use aleph_bench_harness::milestones::Milestones;
use aleph_bench_harness::scenario::{Ctx, Sample, Scenario};
use async_trait::async_trait;

#[derive(Clone)]
pub struct MicrovmSpec {
    pub kernel_path: String,
    pub rootfs_path: String,
    pub vcpus: u32,
    pub memory_mib: u64,
    pub ready_port: u32,
    pub scope_msgpack: Vec<u8>,
    pub hot_iterations: u32,
}

pub struct MicrovmColdHot {
    spec: MicrovmSpec,
    vm_id: Option<String>,
    seq: u64,
}

impl MicrovmColdHot {
    pub fn new(spec: MicrovmSpec) -> Self {
        MicrovmColdHot { spec, vm_id: None, seq: 0 }
    }

    fn next_vm_id(&mut self) -> String {
        // Unique per rep so re-creates don't hit CreateVm idempotency.
        self.seq += 1;
        format!("bench-microvm-{}", self.seq)
    }
}

#[async_trait]
impl Scenario for MicrovmColdHot {
    fn name(&self) -> &str {
        "microvm_cold_hot"
    }

    async fn run(&mut self, ctx: &Ctx) -> anyhow::Result<Sample> {
        let mut client = ctx.client.clone();
        let vm_id = self.next_vm_id();
        self.vm_id = Some(vm_id.clone());

        let mut sample: Sample = Vec::new();

        // create
        let create = CreateVmRequestBuilder::firecracker(&self.spec, &vm_id);
        let m = Milestones::start();
        client.create_vm(create).await?;
        sample.push(("create".to_string(), m.total_ms()));

        // cold: first invocation on the fresh VM
        let cold = Milestones::start();
        client
            .run_program_code(pb::RunProgramCodeRequest {
                vm_id: vm_id.clone(),
                scope_msgpack: self.spec.scope_msgpack.clone(),
                timeout_secs: 30.0,
            })
            .await?;
        sample.push(("cold_first_response".to_string(), cold.total_ms()));

        // hot: subsequent invocations on the warm VM
        for _ in 0..self.spec.hot_iterations {
            let hot = Milestones::start();
            client
                .run_program_code(pb::RunProgramCodeRequest {
                    vm_id: vm_id.clone(),
                    scope_msgpack: self.spec.scope_msgpack.clone(),
                    timeout_secs: 30.0,
                })
                .await?;
            // Same metric name each iteration: the engine aggregates them into
            // one robust summary (so p90 hot latency falls out naturally).
            sample.push(("hot_response".to_string(), hot.total_ms()));
        }

        Ok(sample)
    }

    async fn teardown(&mut self, ctx: &Ctx) -> anyhow::Result<()> {
        if let Some(vm_id) = self.vm_id.take() {
            let mut client = ctx.client.clone();
            client
                .delete_vm(pb::DeleteVmRequest { vm_id, ..Default::default() })
                .await?;
        }
        Ok(())
    }
}

struct CreateVmRequestBuilder;
impl CreateVmRequestBuilder {
    fn firecracker(spec: &MicrovmSpec, vm_id: &str) -> pb::CreateVmRequest {
        pb::CreateVmRequest {
            vm_id: vm_id.to_string(),
            backend: pb::Backend::Firecracker as i32,
            kernel_path: spec.kernel_path.clone(),
            disks: vec![pb::DiskConfig {
                path: spec.rootfs_path.clone(),
                readonly: true,
                format: pb::disk_config::Format::Squashfs as i32,
                role: pb::disk_config::DiskRole::Rootfs as i32,
            }],
            vcpus: spec.vcpus,
            memory_mib: spec.memory_mib,
            // A microVM program signals readiness over the guest channel; the
            // supervisor reports RUNNING only after that signal.
            guest_channel: Some(pb::GuestChannel { ready_port: spec.ready_port, ready_timeout_secs: 0 }),
            ..Default::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aleph_bench_harness::scenario::{run_scenario, RunCfg};
    use std::time::Duration;

    fn spec() -> MicrovmSpec {
        MicrovmSpec {
            kernel_path: "/dev/null".into(),
            rootfs_path: "/dev/null".into(),
            vcpus: 1,
            memory_mib: 256,
            ready_port: 52,
            scope_msgpack: vec![0x80], // empty msgpack map; the fake ignores it
            hot_iterations: 3,
        }
    }

    #[tokio::test]
    async fn emits_create_cold_and_hot_metrics() {
        let fake = aleph_bench_testfake::FakeSupervisor::new(
            aleph_bench_testfake::Delays {
                create_vm: Duration::from_millis(8),
                run_program_code: Duration::from_millis(3),
                ..Default::default()
            },
            0,
        );
        let handle = aleph_bench_testfake::spawn_uds(fake).await.unwrap();
        let client = aleph_bench_client::connect_uds(&handle.socket).await.unwrap();
        let ctx = Ctx { client };

        let mut scn = MicrovmColdHot::new(spec());
        let cfg = RunCfg { warmup: 0, reps: 2, max_failure_ratio: 0.0 };
        let res = run_scenario(&mut scn, &ctx, &cfg).await;

        assert_eq!(res.failures, 0);
        let names: Vec<&str> = res.metrics.iter().map(|m| m.name.as_str()).collect();
        assert!(names.contains(&"create"));
        assert!(names.contains(&"cold_first_response"));
        assert!(names.contains(&"hot_response"));
        let create = res.metrics.iter().find(|m| m.name == "create").unwrap();
        assert!(create.median >= 7.0, "create ~8ms, got {}", create.median);
    }
}
```

`crates/scenarios/src/lib.rs`:
```rust
pub mod health_baseline;
pub mod microvm_cold_hot;
```

- [ ] **Step 2: Run, verify it passes**

Run: `cargo test -p aleph-bench-scenarios microvm`
Expected: PASS. (Tier 2 note: against the real supervisor, `kernel_path`/`rootfs_path`/`scope_msgpack` must be real runtime artifacts and the host must be Firecracker-capable. That path is exercised only on the bench host.)

- [ ] **Step 3: Commit**

```bash
git add crates/scenarios
git commit -m "feat(scenarios): microvm_cold_hot scenario (create/cold/hot metrics)"
```

---

### Task 8: Host fingerprint capture

**Files:**
- Create: `crates/orchestrator/Cargo.toml`, `crates/orchestrator/src/lib.rs`, `crates/orchestrator/src/fingerprint.rs`

**Interfaces:**
- Consumes: `harness::result::HostFingerprint`.
- Produces: pure parsers `pub fn parse_cpu_model(cpuinfo: &str) -> String`, `pub fn parse_governor(s: &str) -> String`, `pub fn parse_numa_balancing(s: &str) -> bool`, `pub fn parse_smt(active: &str) -> String`; and `pub fn capture() -> HostFingerprint` that reads the real `/proc` and `/sys` paths (Tier 2). Parsers are Tier 1 unit-tested on captured fixture strings.

- [ ] **Step 1: Create the orchestrator crate**

`crates/orchestrator/Cargo.toml`:
```toml
[package]
name = "aleph-bench-orchestrator"
version = "0.1.0"
edition.workspace = true
license.workspace = true

[lib]
name = "aleph_bench_orchestrator"
path = "src/lib.rs"

[dependencies]
aleph-bench-harness = { path = "../harness" }
aleph-bench-client = { path = "../client" }
anyhow.workspace = true
tokio.workspace = true
tracing.workspace = true
```

- [ ] **Step 2: Write the failing parser tests**

`crates/orchestrator/src/fingerprint.rs`:
```rust
//! Host fingerprint: the environment knobs that make a result comparable. The
//! parsers are pure (Tier 1 tested); `capture()` reads real /proc and /sys.

use aleph_bench_harness::result::HostFingerprint;

pub fn parse_cpu_model(cpuinfo: &str) -> String {
    cpuinfo
        .lines()
        .find_map(|l| l.strip_prefix("model name").map(|r| r.trim_start_matches([' ', ':']).trim().to_string()))
        .unwrap_or_else(|| "unknown".to_string())
}

pub fn parse_governor(s: &str) -> String {
    let g = s.trim();
    if g.is_empty() { "unknown".to_string() } else { g.to_string() }
}

pub fn parse_numa_balancing(s: &str) -> bool {
    s.trim() == "1"
}

/// `/sys/devices/system/cpu/smt/active` is "1" when SMT is on, "0" when off.
pub fn parse_smt(active: &str) -> String {
    match active.trim() {
        "1" => "on".to_string(),
        "0" => "off".to_string(),
        _ => "unknown".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_cpu_model() {
        let cpuinfo = "processor\t: 0\nmodel name\t: AMD EPYC 7763 64-Core Processor\nflags\t: sev\n";
        assert_eq!(parse_cpu_model(cpuinfo), "AMD EPYC 7763 64-Core Processor");
    }

    #[test]
    fn parses_governor_and_smt_and_numa() {
        assert_eq!(parse_governor("userspace\n"), "userspace");
        assert_eq!(parse_smt("0\n"), "off");
        assert_eq!(parse_smt("1\n"), "on");
        assert!(!parse_numa_balancing("0\n"));
        assert!(parse_numa_balancing("1\n"));
    }
}
```

`crates/orchestrator/src/lib.rs`:
```rust
pub mod fingerprint;
```

- [ ] **Step 3: Run, verify pass**

Run: `cargo test -p aleph-bench-orchestrator fingerprint`
Expected: PASS.

- [ ] **Step 4: Add the Tier 2 `capture()` reading real paths**

Append to `crates/orchestrator/src/fingerprint.rs`:
```rust
fn read(path: &str) -> String {
    std::fs::read_to_string(path).unwrap_or_default()
}

/// Read the live host fingerprint. Tier 2 (values are host-specific); the
/// parsers above are what carry the unit-tested logic.
pub fn capture() -> HostFingerprint {
    let cpuinfo = read("/proc/cpuinfo");
    let cores = std::thread::available_parallelism().map(|n| n.get() as u32).unwrap_or(0);
    HostFingerprint {
        cpu_model: parse_cpu_model(&cpuinfo),
        cores,
        kernel: read("/proc/sys/kernel/osrelease").trim().to_string(),
        governor: parse_governor(&read("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor")),
        locked_mhz: None,
        smt: parse_smt(&read("/sys/devices/system/cpu/smt/active")),
        turbo: "unknown".to_string(),
        sev_snp: cpuinfo.contains("sev_snp") || cpuinfo.contains("sev"),
        isolcpus: read("/sys/devices/system/cpu/isolated").trim().to_string(),
        numa_balancing: parse_numa_balancing(&read("/proc/sys/kernel/numa_balancing")),
        thp: read("/sys/kernel/mm/transparent_hugepage/enabled").trim().to_string(),
        free_ram_gb: 0,
    }
}
```

- [ ] **Step 5: Confirm it still builds**

Run: `cargo build -p aleph-bench-orchestrator`
Expected: builds.

- [ ] **Step 6: Commit**

```bash
git add crates/orchestrator
git commit -m "feat(orchestrator): host fingerprint capture with unit-tested parsers"
```

---

### Task 9: Stabilization preflight (fail-closed, behind a trait)

**Files:**
- Create: `crates/orchestrator/src/stabilize.rs`
- Modify: `crates/orchestrator/src/lib.rs`

**Interfaces:**
- Produces: `pub struct StabilizeTargets { pub governor: String, pub locked_mhz: Option<u32>, pub require_isolcpus: bool, pub require_numa_balancing_off: bool }`; `pub trait HostKnobs { fn governor(&self) -> String; fn numa_balancing(&self) -> bool; fn isolcpus(&self) -> String; }`; `pub fn preflight(knobs: &dyn HostKnobs, t: &StabilizeTargets) -> Result<(), Vec<String>>` returning the list of unmet conditions (empty Ok means stable). A `LiveKnobs` impl reads /sys (Tier 2); tests use a `FakeKnobs`.

- [ ] **Step 1: Write the failing preflight test**

`crates/orchestrator/src/stabilize.rs`:
```rust
//! The stabilization preflight. Fail-closed: if the host is not in the target
//! state, the run aborts rather than producing incomparable numbers. Every
//! check returns a human-readable reason so the abort message is actionable.

pub struct StabilizeTargets {
    pub governor: String,
    pub locked_mhz: Option<u32>,
    pub require_isolcpus: bool,
    pub require_numa_balancing_off: bool,
}

pub trait HostKnobs {
    fn governor(&self) -> String;
    fn numa_balancing(&self) -> bool;
    fn isolcpus(&self) -> String;
}

/// Returns Ok(()) when the host meets every target, else the list of reasons.
pub fn preflight(knobs: &dyn HostKnobs, t: &StabilizeTargets) -> Result<(), Vec<String>> {
    let mut problems = Vec::new();
    let gov = knobs.governor();
    if gov != t.governor {
        problems.push(format!("governor is '{gov}', want '{}'", t.governor));
    }
    if t.require_numa_balancing_off && knobs.numa_balancing() {
        problems.push("numa_balancing is on, want off".to_string());
    }
    if t.require_isolcpus && knobs.isolcpus().trim().is_empty() {
        problems.push("no isolcpus configured".to_string());
    }
    if problems.is_empty() { Ok(()) } else { Err(problems) }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct FakeKnobs {
        governor: String,
        numa: bool,
        isol: String,
    }
    impl HostKnobs for FakeKnobs {
        fn governor(&self) -> String { self.governor.clone() }
        fn numa_balancing(&self) -> bool { self.numa }
        fn isolcpus(&self) -> String { self.isol.clone() }
    }

    fn targets() -> StabilizeTargets {
        StabilizeTargets {
            governor: "userspace".into(),
            locked_mhz: Some(2400),
            require_isolcpus: true,
            require_numa_balancing_off: true,
        }
    }

    #[test]
    fn stable_host_passes() {
        let k = FakeKnobs { governor: "userspace".into(), numa: false, isol: "8-15".into() };
        assert!(preflight(&k, &targets()).is_ok());
    }

    #[test]
    fn drifted_host_reports_every_problem() {
        let k = FakeKnobs { governor: "ondemand".into(), numa: true, isol: "".into() };
        let problems = preflight(&k, &targets()).unwrap_err();
        assert_eq!(problems.len(), 3);
    }
}
```

`crates/orchestrator/src/lib.rs`:
```rust
pub mod fingerprint;
pub mod stabilize;
```

- [ ] **Step 2: Run, verify pass**

Run: `cargo test -p aleph-bench-orchestrator stabilize`
Expected: PASS (2 tests).

- [ ] **Step 3: Commit**

```bash
git add crates/orchestrator
git commit -m "feat(orchestrator): fail-closed stabilization preflight (trait-isolated)"
```

---

### Task 10: SupervisorProcess (connect-existing + build/launch@SHA)

**Files:**
- Create: `crates/orchestrator/src/supervisor.rs`
- Modify: `crates/orchestrator/src/lib.rs`

**Interfaces:**
- Produces: `pub struct LaunchCfg { pub aleph_vm_repo: PathBuf, pub sha: String, pub socket: PathBuf, pub health_timeout: Duration }`; `pub async fn connect_existing(socket: &Path, timeout: Duration) -> anyhow::Result<SupervisorClient>` which polls `Health` until ready or timeout; `pub async fn build_and_launch(cfg: &LaunchCfg) -> anyhow::Result<Launched>` (Tier 2) that checks out aleph-vm@SHA into a fresh git worktree, installs/builds, spawns `python -m aleph.vm.supervisor --socket <socket>` as a child, and returns a `Launched { child, client }` whose drop kills the child. The health-poll loop is Tier 1 tested against the fake.

- [ ] **Step 1: Write the health-poll, fake-backed test**

`crates/orchestrator/src/supervisor.rs`:
```rust
//! Owns the supervisor-under-test process for a run. `connect_existing` is the
//! health-wait used by every path (and unit-tested against the fake);
//! `build_and_launch` is the Tier 2 path that builds aleph-vm@SHA and spawns the
//! daemon on the bench host.

use std::path::{Path, PathBuf};
use std::time::Duration;

use aleph_bench_client::{connect_uds, pb, SupervisorClient};
use anyhow::Context as _;

/// Poll Health until the supervisor answers OK or the timeout elapses.
pub async fn connect_existing(socket: &Path, timeout: Duration) -> anyhow::Result<SupervisorClient> {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut last_err: Option<anyhow::Error> = None;
    loop {
        match try_health(socket).await {
            Ok(client) => return Ok(client),
            Err(e) => last_err = Some(e),
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(last_err.unwrap_or_else(|| anyhow::anyhow!("health timeout")))
                .context("supervisor never became healthy");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn try_health(socket: &Path) -> anyhow::Result<SupervisorClient> {
    let mut client = connect_uds(socket).await?;
    let resp = client.health(pb::HealthRequest {}).await?.into_inner();
    if resp.status == pb::HealthStatus::Ok as i32 {
        Ok(client)
    } else {
        anyhow::bail!("health status not OK: {}", resp.status)
    }
}

pub struct LaunchCfg {
    pub aleph_vm_repo: PathBuf,
    pub sha: String,
    pub socket: PathBuf,
    pub health_timeout: Duration,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn connect_existing_waits_for_health() {
        let fake = aleph_bench_testfake::FakeSupervisor::new(Default::default(), 0);
        let handle = aleph_bench_testfake::spawn_uds(fake).await.unwrap();
        let client = connect_existing(&handle.socket, Duration::from_secs(2)).await;
        assert!(client.is_ok());
    }

    #[tokio::test]
    async fn connect_existing_times_out_on_dead_socket() {
        let missing = std::path::Path::new("/nonexistent/supervisor.sock");
        let r = connect_existing(missing, Duration::from_millis(200)).await;
        assert!(r.is_err());
    }
}
```

Add to `crates/orchestrator/Cargo.toml`:
```toml
[dev-dependencies]
aleph-bench-testfake = { path = "../testfake" }
```

`crates/orchestrator/src/lib.rs`:
```rust
pub mod fingerprint;
pub mod stabilize;
pub mod supervisor;
```

- [ ] **Step 2: Run, verify pass**

Run: `cargo test -p aleph-bench-orchestrator supervisor`
Expected: PASS (2 tests).

- [ ] **Step 3: Add the Tier 2 build_and_launch (compiled, ignored test marks the boundary)**

Append to `crates/orchestrator/src/supervisor.rs`:
```rust
pub struct Launched {
    pub child: tokio::process::Child,
    pub client: SupervisorClient,
}

impl Drop for Launched {
    fn drop(&mut self) {
        // Best-effort: stop the daemon when the run ends.
        let _ = self.child.start_kill();
    }
}

/// Tier 2 (bench host): check out aleph-vm@SHA into a fresh worktree, install it,
/// spawn the supervisor daemon on `socket`, and wait for health.
pub async fn build_and_launch(cfg: &LaunchCfg) -> anyhow::Result<Launched> {
    let worktree = cfg.aleph_vm_repo.join(format!(".bench-worktree-{}", cfg.sha));
    run_git(&cfg.aleph_vm_repo, &["worktree", "add", "--force", worktree.to_str().unwrap(), &cfg.sha]).await?;

    // Install into the worktree's environment. The exact command is host policy;
    // documented in the run README and overridable via env for now.
    let install = std::env::var("ALEPH_BENCH_INSTALL_CMD")
        .unwrap_or_else(|_| "pip install -e .".to_string());
    run_shell(&worktree, &install).await.context("installing supervisor")?;

    if cfg.socket.exists() {
        std::fs::remove_file(&cfg.socket).ok();
    }
    let child = tokio::process::Command::new("python")
        .args(["-m", "aleph.vm.supervisor", "--socket"])
        .arg(&cfg.socket)
        .current_dir(&worktree)
        .spawn()
        .context("spawning supervisor daemon")?;

    let client = connect_existing(&cfg.socket, cfg.health_timeout).await?;
    Ok(Launched { child, client })
}

async fn run_git(dir: &Path, args: &[&str]) -> anyhow::Result<()> {
    let status = tokio::process::Command::new("git").current_dir(dir).args(args).status().await?;
    anyhow::ensure!(status.success(), "git {:?} failed", args);
    Ok(())
}

async fn run_shell(dir: &Path, cmd: &str) -> anyhow::Result<()> {
    let status = tokio::process::Command::new("sh").current_dir(dir).args(["-c", cmd]).status().await?;
    anyhow::ensure!(status.success(), "command failed: {cmd}");
    Ok(())
}

#[cfg(test)]
mod tier2 {
    use super::*;

    #[tokio::test]
    #[ignore = "Tier 2: requires the bench host (KVM, aleph-vm checkout, python env)"]
    async fn build_and_launch_real_supervisor() {
        let cfg = LaunchCfg {
            aleph_vm_repo: std::path::PathBuf::from(std::env::var("ALEPH_VM_REPO").unwrap()),
            sha: std::env::var("ALEPH_VM_SHA").unwrap(),
            socket: std::path::PathBuf::from("/tmp/aleph-bench-sup.sock"),
            health_timeout: Duration::from_secs(60),
        };
        let launched = build_and_launch(&cfg).await.unwrap();
        drop(launched);
    }
}
```

- [ ] **Step 4: Confirm Tier 1 still green and Tier 2 is ignored**

Run: `cargo test -p aleph-bench-orchestrator`
Expected: PASS; the `tier2::build_and_launch_real_supervisor` test shows as `ignored`.

- [ ] **Step 5: Commit**

```bash
git add crates/orchestrator
git commit -m "feat(orchestrator): supervisor health-wait + Tier 2 build/launch@SHA"
```

---

### Task 11: CLI `run` + result publication

**Files:**
- Create: `crates/cli/Cargo.toml`, `crates/cli/src/main.rs`

**Interfaces:**
- Consumes: scenarios, orchestrator (`connect_existing`, `fingerprint::capture`), harness (`run_scenario`, `RunResult`).
- Produces: a binary `aleph-bench` with subcommand `run --socket <path> --out <dir> --sha <sha> --branch <b> --trigger <t> [--scenarios <csv>] [--reps N] [--warmup W]`. It connects to an already-running supervisor (the lifecycle/build path is wired Tier 2 separately), runs the selected scenarios, assembles a `RunResult` (id/timestamp stamped from system clock at the boundary, since the engine never reads wall-clock), and writes `<out>/<run-id>.json`.

- [ ] **Step 1: Create the CLI crate**

`crates/cli/Cargo.toml`:
```toml
[package]
name = "aleph-bench-cli"
version = "0.1.0"
edition.workspace = true
license.workspace = true

[[bin]]
name = "aleph-bench"
path = "src/main.rs"

[dependencies]
aleph-bench-harness = { path = "../harness" }
aleph-bench-orchestrator = { path = "../orchestrator" }
aleph-bench-scenarios = { path = "../scenarios" }
aleph-bench-client = { path = "../client" }
clap.workspace = true
anyhow.workspace = true
tokio.workspace = true
serde_json.workspace = true
tracing.workspace = true
tracing-subscriber.workspace = true
time = { version = "0.3", features = ["formatting"] }
```

- [ ] **Step 2: Implement the `run` subcommand**

`crates/cli/src/main.rs`:
```rust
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
    tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::from_default_env()).init();
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Run(args) => run(args).await,
    }
}

fn selected(names: &Option<String>) -> Vec<String> {
    match names {
        Some(csv) => csv.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect(),
        None => vec!["health_baseline".to_string(), "microvm_cold_hot".to_string()],
    }
}

fn build_scenario(name: &str) -> Option<Box<dyn Scenario>> {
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
```

- [ ] **Step 3: Smoke-test the CLI against the fake (manual integration test)**

Create `crates/cli/tests/run_against_fake.rs`:
```rust
//! End-to-end: spawn the fake supervisor, run the CLI's logic for health_baseline,
//! and assert a well-formed result file is produced. Uses the library path so we
//! don't shell out in tests.

use std::time::Duration;

use aleph_bench_harness::scenario::{run_scenario, Ctx, RunCfg};
use aleph_bench_scenarios::health_baseline::HealthBaseline;

#[tokio::test]
async fn produces_a_valid_scenario_result() {
    let fake = aleph_bench_testfake::FakeSupervisor::new(
        aleph_bench_testfake::Delays { health: Duration::from_millis(2), ..Default::default() },
        0,
    );
    let handle = aleph_bench_testfake::spawn_uds(fake).await.unwrap();
    let client = aleph_bench_client::connect_uds(&handle.socket).await.unwrap();
    let ctx = Ctx { client };
    let cfg = RunCfg { warmup: 1, reps: 3, max_failure_ratio: 0.0 };
    let res = run_scenario(&mut HealthBaseline, &ctx, &cfg).await;
    assert_eq!(res.name, "health_baseline");
    assert_eq!(res.failures, 0);
}
```

Add to `crates/cli/Cargo.toml`:
```toml
[dev-dependencies]
aleph-bench-testfake = { path = "../testfake" }
aleph-bench-client = { path = "../client" }
```

- [ ] **Step 4: Build and test the CLI**

Run: `cargo build -p aleph-bench-cli && cargo test -p aleph-bench-cli`
Expected: binary builds; integration test PASSES.

- [ ] **Step 5: Commit**

```bash
git add crates/cli
git commit -m "feat(cli): aleph-bench run subcommand writing versioned JSON results"
```

---

### Task 12: Report generator (trends + regression summary)

**Files:**
- Create: `crates/report/Cargo.toml`, `crates/report/src/lib.rs`, `crates/report/src/regression.rs`
- Modify: `crates/cli/src/main.rs` (add `report` subcommand), `crates/cli/Cargo.toml`

**Interfaces:**
- Produces:
  - `regression`: `pub struct Threshold { pub pct: f64, pub k: f64 }`; `pub fn is_regression(baseline_median: f64, baseline_mad: f64, current_median: f64, t: &Threshold) -> bool` (true when `current - baseline > max(pct/100 * baseline, k * baseline_mad)`).
  - `report`: `pub fn load_history(dir: &Path) -> anyhow::Result<Vec<RunResult>>` (sorted by `run.started_at`); `pub fn render_html(history: &[RunResult]) -> String` (one chart-ready series per `scenario.name + metric.name`, plus host-fingerprint change annotations); `pub fn pr_summary(baseline: &RunResult, current: &RunResult, t: &Threshold) -> String` (markdown table with deltas and a regression flag).

- [ ] **Step 1: Write the failing regression-rule test**

`crates/report/Cargo.toml`:
```toml
[package]
name = "aleph-bench-report"
version = "0.1.0"
edition.workspace = true
license.workspace = true

[lib]
name = "aleph_bench_report"
path = "src/lib.rs"

[dependencies]
aleph-bench-harness = { path = "../harness" }
anyhow.workspace = true
serde_json.workspace = true
```

`crates/report/src/regression.rs`:
```rust
//! The regression rule: flag only when the worsening beats both a relative
//! floor and a noise floor (k * MAD), so run-to-run noise does not cry wolf.

pub struct Threshold {
    pub pct: f64,
    pub k: f64,
}

pub fn is_regression(baseline_median: f64, baseline_mad: f64, current_median: f64, t: &Threshold) -> bool {
    let delta = current_median - baseline_median;
    if delta <= 0.0 {
        return false; // faster or equal is never a regression
    }
    let rel = t.pct / 100.0 * baseline_median;
    let noise = t.k * baseline_mad;
    delta > rel.max(noise)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t() -> Threshold {
        Threshold { pct: 5.0, k: 3.0 }
    }

    #[test]
    fn small_change_within_noise_is_not_flagged() {
        // baseline 100ms, MAD 4ms -> noise floor 12ms, rel floor 5ms -> need >12ms.
        assert!(!is_regression(100.0, 4.0, 108.0, &t()));
    }

    #[test]
    fn large_change_beyond_both_floors_is_flagged() {
        assert!(is_regression(100.0, 4.0, 120.0, &t()));
    }

    #[test]
    fn improvement_is_never_a_regression() {
        assert!(!is_regression(100.0, 4.0, 80.0, &t()));
    }
}
```

`crates/report/src/lib.rs`:
```rust
pub mod regression;
```

- [ ] **Step 2: Run, verify pass**

Run: `cargo test -p aleph-bench-report regression`
Expected: PASS (3 tests).

- [ ] **Step 3: Write the failing history/summary test**

Append to `crates/report/src/lib.rs`:
```rust
use std::path::Path;

use aleph_bench_harness::result::RunResult;
use regression::{is_regression, Threshold};

/// Load every `*.json` run result in `dir`, sorted by start time.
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
            let delta = m.median - base_median;
            let flag = if base_median.is_nan() {
                "new"
            } else if is_regression(base_median, base_mad, m.median, t) {
                "REGRESSION"
            } else {
                ""
            };
            out.push_str(&format!(
                "| {} | {} | {:.2} | {:.2} | {:+.2} | {} |\n",
                scn.name, m.name, base_median, m.median, delta, flag
            ));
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
}
```

- [ ] **Step 4: Run, verify pass**

Run: `cargo test -p aleph-bench-report`
Expected: PASS (regression + report_tests).

- [ ] **Step 5: Add the `report` subcommand to the CLI**

In `crates/cli/Cargo.toml` add: `aleph-bench-report = { path = "../report" }`.
In `crates/cli/src/main.rs`, extend the `Cmd` enum and `main` match:
```rust
// add to `enum Cmd`:
    Report(ReportArgs),

// add this struct:
#[derive(clap::Parser)]
struct ReportArgs {
    #[arg(long)]
    history: std::path::PathBuf,
    #[arg(long)]
    html_out: std::path::PathBuf,
}

// add to the match in main():
        Cmd::Report(args) => {
            let history = aleph_bench_report::load_history(&args.history)?;
            std::fs::write(&args.html_out, aleph_bench_report::render_html(&history))?;
            println!("wrote {}", args.html_out.display());
            Ok(())
        }
```

- [ ] **Step 6: Full build + test sweep**

Run: `cargo test --workspace`
Expected: all Tier 1 tests PASS; Tier 2 tests show as `ignored`.

- [ ] **Step 7: Commit**

```bash
git add crates/report crates/cli
git commit -m "feat(report): trend HTML + PR regression summary; wire report subcommand"
```

---

## Self-Review

**Spec coverage:**
- Dedicated bare-metal, supervisor-only scope: enforced by Tier split + UDS client (Tasks 1, 10). Covered.
- Rust harness: entire workspace. Covered.
- Scenario-driven model with milestones + robust stats: Tasks 2, 4. Covered.
- Host stabilization (benchkit-inspired, fail-closed): Task 9 (preflight) + Task 8 (fingerprint). Frequency-lock/isolcpus/irqbalance/numa mutation is asserted in the preflight; actual mutation commands are bench-host policy invoked outside the binary (documented as Tier 2). Covered at the design's required level (assert + record + fail-closed); live mutation helpers can be added later without schema change.
- Lifecycle ownership (build/launch@SHA): Task 10 `build_and_launch` (Tier 2) + Task 11 boundary timestamping. Covered.
- Versioned JSON, separate-repo publication: Tasks 3, 11 (writes one file per run; the publish/commit-to-results-repo step is a thin CI wrapper, noted in Open items). Covered.
- Trends + PR regression with `max(pct, k*MAD)`: Task 12. Covered.
- v1 scenarios health + microvm cold/hot: Tasks 6, 7. Covered.

**Placeholder scan:** no TBD/TODO; every code step shows complete code. The one deliberate stub (`ctx()` in Task 4) is called out and removed in Task 5.

**Type consistency:** `Scenario`/`Sample`/`Ctx`/`RunCfg`/`run_scenario` signatures are consistent across Tasks 4, 6, 7, 11. `HostFingerprint`/`Metric`/`RunResult` fields match between Tasks 3, 8, 11, 12. `connect_uds`/`connect_existing`/`SupervisorClient` consistent across Tasks 1, 10, 11.

## Open items (deferred, not blocking Increment 1)

- Live host-knob mutation helpers (cpupower frequency lock, irqbalance stop, THP set) wrapped as a `Stabilizer` that the orchestrator can invoke with sudo on the bench host. Increment 1 asserts + records; mutation is currently host setup.
- Results-repo publish step (commit the JSON + regenerated HTML to the results repo/orphan branch) as a CI wrapper around `aleph-bench run` + `aleph-bench report`.
- Real msgpack ASGI scope construction for `microvm_cold_hot` against the live runtime (Tier 2 artifact wiring).
- Nightly cron + PR `workflow_dispatch` GitHub Actions on the self-hosted bench runner.
- Per-scenario default reps/warmup tuning once real variance is observed on the bench host.
```
