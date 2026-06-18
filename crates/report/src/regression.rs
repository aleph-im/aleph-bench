//! The regression rule: flag only when the worsening exceeds the larger of the
//! two floors (max(relative, noise)), where noise = k * MAD, so run-to-run
//! noise does not cry wolf.

pub struct Threshold {
    pub pct: f64,
    pub k: f64,
}

pub fn is_regression(baseline_median: f64, baseline_mad: f64, current_median: f64, t: &Threshold) -> bool {
    let delta = current_median - baseline_median;
    if delta <= 0.0 {
        return false; // faster or equal is never a regression
    }
    let rel = t.pct / 100.0 * baseline_median;
    let noise = t.k * baseline_mad;
    delta > rel.max(noise)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t() -> Threshold {
        Threshold { pct: 5.0, k: 3.0 }
    }

    #[test]
    fn small_change_within_noise_is_not_flagged() {
        // baseline 100ms, MAD 4ms -> noise floor 12ms, rel floor 5ms -> need >12ms.
        assert!(!is_regression(100.0, 4.0, 108.0, &t()));
    }

    #[test]
    fn large_change_beyond_both_floors_is_flagged() {
        assert!(is_regression(100.0, 4.0, 120.0, &t()));
    }

    #[test]
    fn improvement_is_never_a_regression() {
        assert!(!is_regression(100.0, 4.0, 80.0, &t()));
    }
}
