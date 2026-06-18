//! Host fingerprint: the environment knobs that make a result comparable. The
//! parsers are pure (Tier 1 tested); `capture()` reads real /proc and /sys.

use aleph_bench_harness::result::HostFingerprint;
use std::fs;

pub fn parse_cpu_model(cpuinfo: &str) -> String {
    cpuinfo
        .lines()
        .find_map(|l| l.strip_prefix("model name").map(|r| r.trim_start_matches([' ', ':', '\t']).trim().to_string()))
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

/// True only when the SEV-SNP CPU flag is present. Legacy SEV (without SNP)
/// must NOT set this: the field gates confidential-VM compatibility.
pub fn parse_sev_snp(cpuinfo: &str) -> bool {
    cpuinfo.contains("sev_snp")
}

fn read(path: &str) -> String {
    fs::read_to_string(path).unwrap_or_default()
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
        sev_snp: parse_sev_snp(&cpuinfo),
        isolcpus: read("/sys/devices/system/cpu/isolated").trim().to_string(),
        numa_balancing: parse_numa_balancing(&read("/proc/sys/kernel/numa_balancing")),
        thp: read("/sys/kernel/mm/transparent_hugepage/enabled").trim().to_string(),
        free_ram_gb: 0,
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

    #[test]
    fn sev_snp_requires_snp_flag_not_legacy_sev() {
        assert!(!parse_sev_snp("flags\t: fpu vme sev\n"));   // legacy SEV only -> false
        assert!(parse_sev_snp("flags\t: fpu vme sev sev_snp\n")); // SNP present -> true
    }
}
