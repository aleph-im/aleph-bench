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

        // create: measure how long CreateVm takes end-to-end.
        let create = pb::CreateVmRequest {
            vm_id: vm_id.clone(),
            backend: pb::Backend::Firecracker as i32,
            kernel_path: self.spec.kernel_path.clone(),
            disks: vec![pb::DiskConfig {
                path: self.spec.rootfs_path.clone(),
                readonly: true,
                format: pb::disk_config::Format::Squashfs as i32,
                role: pb::disk_config::DiskRole::Rootfs as i32,
            }],
            vcpus: self.spec.vcpus,
            memory_mib: self.spec.memory_mib,
            guest_channel: Some(pb::GuestChannel {
                ready_port: self.spec.ready_port,
                ready_timeout_secs: 0,
            }),
            ..Default::default()
        };
        let mut m = Milestones::start();
        client.create_vm(create).await?;
        m.mark("done");
        sample.push(("create".to_string(), m.total_ms()));

        // cold: first invocation on the fresh VM.
        let mut cold = Milestones::start();
        client
            .run_program_code(pb::RunProgramCodeRequest {
                vm_id: vm_id.clone(),
                scope_msgpack: self.spec.scope_msgpack.clone(),
                timeout_secs: 30.0,
            })
            .await?;
        cold.mark("done");
        sample.push(("cold_first_response".to_string(), cold.total_ms()));

        // hot: subsequent invocations on the warm VM.
        for _ in 0..self.spec.hot_iterations {
            let mut hot = Milestones::start();
            client
                .run_program_code(pb::RunProgramCodeRequest {
                    vm_id: vm_id.clone(),
                    scope_msgpack: self.spec.scope_msgpack.clone(),
                    timeout_secs: 30.0,
                })
                .await?;
            // Same metric name each iteration: the engine aggregates them into
            // one robust summary (so p90 hot latency falls out naturally).
            hot.mark("done");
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

#[cfg(test)]
mod tests {
    use super::*;
    use aleph_bench_harness::scenario::{RunCfg, run_scenario};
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
