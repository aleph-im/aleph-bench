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
        let mut m = Milestones::start();
        client.health(pb::HealthRequest {}).await?;
        m.mark("done");
        Ok(vec![("rpc_latency".to_string(), m.total_ms())])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aleph_bench_harness::scenario::{RunCfg, run_scenario};
    use std::time::Duration;

    #[tokio::test]
    async fn measures_health_latency_against_fake() {
        let fake = aleph_bench_testfake::FakeSupervisor::new(
            aleph_bench_testfake::Delays {
                health: Duration::from_millis(5),
                ..Default::default()
            },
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
