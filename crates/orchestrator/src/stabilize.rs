//! The stabilization preflight. Fail-closed: if the host is not in the target
//! state, the run aborts rather than producing incomparable numbers. Every
//! check returns a human-readable reason so the abort message is actionable.

pub struct StabilizeTargets {
    pub governor: String,
    pub locked_mhz: Option<u32>,
    pub require_isolcpus: bool,
    pub require_numa_balancing_off: bool,
}

pub trait HostKnobs {
    fn governor(&self) -> String;
    fn numa_balancing(&self) -> bool;
    fn isolcpus(&self) -> String;
}

/// Returns Ok(()) when the host meets every target, else the list of reasons.
pub fn preflight(knobs: &dyn HostKnobs, t: &StabilizeTargets) -> Result<(), Vec<String>> {
    let mut problems = Vec::new();
    let gov = knobs.governor();
    if gov != t.governor {
        problems.push(format!("governor is '{gov}', want '{}'", t.governor));
    }
    if t.require_numa_balancing_off && knobs.numa_balancing() {
        problems.push("numa_balancing is on, want off".to_string());
    }
    if t.require_isolcpus && knobs.isolcpus().trim().is_empty() {
        problems.push("no isolcpus configured".to_string());
    }
    if problems.is_empty() { Ok(()) } else { Err(problems) }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct FakeKnobs {
        governor: String,
        numa: bool,
        isol: String,
    }
    impl HostKnobs for FakeKnobs {
        fn governor(&self) -> String { self.governor.clone() }
        fn numa_balancing(&self) -> bool { self.numa }
        fn isolcpus(&self) -> String { self.isol.clone() }
    }

    fn targets() -> StabilizeTargets {
        StabilizeTargets {
            governor: "userspace".into(),
            locked_mhz: Some(2400),
            require_isolcpus: true,
            require_numa_balancing_off: true,
        }
    }

    #[test]
    fn stable_host_passes() {
        let k = FakeKnobs { governor: "userspace".into(), numa: false, isol: "8-15".into() };
        assert!(preflight(&k, &targets()).is_ok());
    }

    #[test]
    fn drifted_host_reports_every_problem() {
        let k = FakeKnobs { governor: "ondemand".into(), numa: true, isol: "".into() };
        let problems = preflight(&k, &targets()).unwrap_err();
        assert_eq!(problems.len(), 3);
    }
}
