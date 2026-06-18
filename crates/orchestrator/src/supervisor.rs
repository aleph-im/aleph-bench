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
    loop {
        let err = match try_health(socket).await {
            Ok(client) => return Ok(client),
            Err(e) => e,
        };
        if tokio::time::Instant::now() >= deadline {
            return Err(err).context("supervisor never became healthy");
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
