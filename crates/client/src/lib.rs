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
