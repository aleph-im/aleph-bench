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
