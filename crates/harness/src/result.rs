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
