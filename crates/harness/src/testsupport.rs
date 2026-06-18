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
