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

pub async fn run_scenario(scn: &mut (dyn Scenario + Send), ctx: &Ctx, cfg: &RunCfg) -> ScenarioResult {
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
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    // A scenario with no gRPC dependency: it fails the first `fail_first` runs,
    // then emits a constant sample. Lets us test engine accounting deterministically.
    // `teardown_count` is incremented on every teardown call so tests can verify
    // teardown-always-runs guarantees.
    struct FakeScenario {
        fail_first: u32,
        seen: u32,
        teardown_count: Arc<AtomicUsize>,
    }

    impl FakeScenario {
        fn new(fail_first: u32) -> (Self, Arc<AtomicUsize>) {
            let counter = Arc::new(AtomicUsize::new(0));
            let scn = FakeScenario { fail_first, seen: 0, teardown_count: Arc::clone(&counter) };
            (scn, counter)
        }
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
        async fn teardown(&mut self, _ctx: &Ctx) -> anyhow::Result<()> {
            self.teardown_count.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    #[tokio::test]
    async fn counts_failures_and_aggregates() {
        // warmup=0 so `seen` maps directly to measured reps.
        let (mut scn, _) = FakeScenario::new(1);
        let cfg = RunCfg { warmup: 0, reps: 4, max_failure_ratio: 0.5 };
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
        let (mut scn, _) = FakeScenario::new(3);
        let cfg = RunCfg { warmup: 0, reps: 4, max_failure_ratio: 0.5 };
        let ctx = test_ctx().await;
        let res = run_scenario(&mut scn, &ctx, &cfg).await;
        assert_eq!(res.failures, 3); // 3/4 = 0.75 > 0.5
        assert_eq!(res.status, ScenarioStatus::Invalid);
    }

    #[tokio::test]
    async fn all_failures_is_failed_with_no_metrics() {
        let (mut scn, _) = FakeScenario::new(4);
        let cfg = RunCfg { warmup: 0, reps: 4, max_failure_ratio: 0.5 };
        let ctx = test_ctx().await;
        let res = run_scenario(&mut scn, &ctx, &cfg).await;
        assert_eq!(res.failures, 4);
        assert_eq!(res.status, ScenarioStatus::Failed);
        assert!(res.metrics.is_empty());
    }

    #[tokio::test]
    async fn teardown_runs_even_when_rep_fails() {
        // All 3 reps fail; teardown must still be called once per rep.
        let (mut scn, teardown_count) = FakeScenario::new(3);
        let cfg = RunCfg { warmup: 0, reps: 3, max_failure_ratio: 0.5 };
        let ctx = test_ctx().await;
        let _res = run_scenario(&mut scn, &ctx, &cfg).await;
        assert_eq!(teardown_count.load(Ordering::Relaxed), 3);
    }

    // A Ctx whose client is connected to an in-process fake supervisor. Defined
    // in testsupport; wired by the dev-dependency on aleph-bench-testfake.
    async fn test_ctx() -> Ctx {
        crate::testsupport::test_ctx().await
    }
}
