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

// Type alias for server-streaming method return streams.
type BoxStream<T> =
    std::pin::Pin<Box<dyn tokio_stream::Stream<Item = Result<T, Status>> + Send + 'static>>;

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

fn unimplemented<T>() -> Result<Response<T>, Status> {
    Err(Status::unimplemented("not used by aleph-bench fake"))
}

#[tonic::async_trait]
impl Supervisor for FakeSupervisor {
    // -- Real implementations (4 RPCs used by aleph-bench) --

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

    // -- Unimplemented unary stubs --

    async fn get_host_info(
        &self,
        _req: Request<pb::GetHostInfoRequest>,
    ) -> Result<Response<pb::HostInfo>, Status> {
        unimplemented()
    }

    async fn get_vm(
        &self,
        _req: Request<pb::GetVmRequest>,
    ) -> Result<Response<pb::VmInfo>, Status> {
        unimplemented()
    }

    async fn get_vm_spec(
        &self,
        _req: Request<pb::GetVmSpecRequest>,
    ) -> Result<Response<pb::CreateVmRequest>, Status> {
        unimplemented()
    }

    async fn list_vms(
        &self,
        _req: Request<pb::ListVmsRequest>,
    ) -> Result<Response<pb::ListVmsResponse>, Status> {
        unimplemented()
    }

    async fn stop_vm(
        &self,
        _req: Request<pb::StopVmRequest>,
    ) -> Result<Response<pb::VmInfo>, Status> {
        unimplemented()
    }

    async fn start_vm(
        &self,
        _req: Request<pb::StartVmRequest>,
    ) -> Result<Response<pb::VmInfo>, Status> {
        unimplemented()
    }

    async fn reboot_vm(
        &self,
        _req: Request<pb::RebootVmRequest>,
    ) -> Result<Response<pb::VmInfo>, Status> {
        unimplemented()
    }

    async fn reinstall_vm(
        &self,
        _req: Request<pb::ReinstallVmRequest>,
    ) -> Result<Response<pb::VmInfo>, Status> {
        unimplemented()
    }

    async fn restore_from_image(
        &self,
        _req: Request<pb::RestoreFromImageRequest>,
    ) -> Result<Response<pb::VmInfo>, Status> {
        unimplemented()
    }

    async fn add_port_forward(
        &self,
        _req: Request<pb::AddPortForwardRequest>,
    ) -> Result<Response<pb::PortForwardInfo>, Status> {
        unimplemented()
    }

    async fn remove_port_forward(
        &self,
        _req: Request<pb::RemovePortForwardRequest>,
    ) -> Result<Response<pb::RemovePortForwardResponse>, Status> {
        unimplemented()
    }

    async fn list_port_forwards(
        &self,
        _req: Request<pb::ListPortForwardsRequest>,
    ) -> Result<Response<pb::ListPortForwardsResponse>, Status> {
        unimplemented()
    }

    async fn get_logs(
        &self,
        _req: Request<pb::GetLogsRequest>,
    ) -> Result<Response<pb::GetLogsResponse>, Status> {
        unimplemented()
    }

    async fn start_backup(
        &self,
        _req: Request<pb::StartBackupRequest>,
    ) -> Result<Response<pb::BackupInfo>, Status> {
        unimplemented()
    }

    async fn get_backup_status(
        &self,
        _req: Request<pb::GetBackupStatusRequest>,
    ) -> Result<Response<pb::BackupInfo>, Status> {
        unimplemented()
    }

    async fn list_backups(
        &self,
        _req: Request<pb::ListBackupsRequest>,
    ) -> Result<Response<pb::ListBackupsResponse>, Status> {
        unimplemented()
    }

    async fn delete_backup(
        &self,
        _req: Request<pb::DeleteBackupRequest>,
    ) -> Result<Response<pb::DeleteBackupResponse>, Status> {
        unimplemented()
    }

    async fn restore_backup(
        &self,
        _req: Request<pb::RestoreBackupRequest>,
    ) -> Result<Response<pb::VmInfo>, Status> {
        unimplemented()
    }

    async fn initialize_confidential(
        &self,
        _req: Request<pb::InitializeConfidentialRequest>,
    ) -> Result<Response<pb::InitializeConfidentialResponse>, Status> {
        unimplemented()
    }

    async fn get_measurement(
        &self,
        _req: Request<pb::GetMeasurementRequest>,
    ) -> Result<Response<pb::Measurement>, Status> {
        unimplemented()
    }

    async fn inject_secret(
        &self,
        _req: Request<pb::InjectSecretRequest>,
    ) -> Result<Response<pb::InjectSecretResponse>, Status> {
        unimplemented()
    }

    async fn recreate_network(
        &self,
        _req: Request<pb::RecreateNetworkRequest>,
    ) -> Result<Response<pb::RecreateNetworkResponse>, Status> {
        unimplemented()
    }

    async fn reserve_resources(
        &self,
        _req: Request<pb::ReserveResourcesRequest>,
    ) -> Result<Response<pb::ReserveResourcesResponse>, Status> {
        unimplemented()
    }

    // -- Server-streaming stubs (3 methods, each needs a concrete associated type) --

    type WatchEventsStream = BoxStream<pb::VmEvent>;

    async fn watch_events(
        &self,
        _req: Request<pb::WatchEventsRequest>,
    ) -> Result<Response<Self::WatchEventsStream>, Status> {
        Err(Status::unimplemented("not used by aleph-bench fake"))
    }

    type StreamLogsStream = BoxStream<pb::LogChunk>;

    async fn stream_logs(
        &self,
        _req: Request<pb::StreamLogsRequest>,
    ) -> Result<Response<Self::StreamLogsStream>, Status> {
        Err(Status::unimplemented("not used by aleph-bench fake"))
    }

    type DownloadBackupStream = BoxStream<pb::BackupChunk>;

    async fn download_backup(
        &self,
        _req: Request<pb::DownloadBackupRequest>,
    ) -> Result<Response<Self::DownloadBackupStream>, Status> {
        Err(Status::unimplemented("not used by aleph-bench fake"))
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

/// Spawn the fake on a fresh temp UDS. Returns a handle that stops the server
/// when dropped.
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
