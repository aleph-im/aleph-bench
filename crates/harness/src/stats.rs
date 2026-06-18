//! Robust summary statistics. VM operations have fat right tails, so the
//! headline numbers are median and percentiles, never a bare mean.

#[derive(Debug, Clone, PartialEq)]
pub struct Stats {
    pub median: f64,
    pub p90: f64,
    pub p99: f64,
    pub mad: f64,
    pub min: f64,
}

/// Nearest-rank percentile (1-indexed) on an already-sorted slice.
fn percentile_sorted(sorted: &[f64], p: f64) -> f64 {
    debug_assert!(!sorted.is_empty());
    let n = sorted.len();
    let rank = (p / 100.0 * n as f64).ceil() as usize;
    let idx = rank.clamp(1, n) - 1;
    sorted[idx]
}

fn median_sorted(sorted: &[f64]) -> f64 {
    // Nearest-rank p50 keeps medians on real samples (no interpolation),
    // which matches how the percentiles above are computed.
    percentile_sorted(sorted, 50.0)
}

/// Summarize raw samples. Returns None for an empty slice.
pub fn summarize(samples: &[f64]) -> Option<Stats> {
    if samples.is_empty() {
        return None;
    }
    let mut sorted = samples.to_vec();
    sorted.sort_by(|a, b| a.partial_cmp(b).expect("no NaN durations"));

    let median = median_sorted(&sorted);
    let mut devs: Vec<f64> = sorted.iter().map(|x| (x - median).abs()).collect();
    devs.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let mad = median_sorted(&devs);

    Some(Stats {
        median,
        p90: percentile_sorted(&sorted, 90.0),
        p99: percentile_sorted(&sorted, 99.0),
        mad,
        min: sorted[0],
    })
}

#[cfg(test)]
mod tests {
    use super::summarize;

    #[test]
    fn summarize_simple_sequence() {
        // 1..=10 inclusive.
        let samples: Vec<f64> = (1..=10).map(|x| x as f64).collect();
        let s = summarize(&samples).unwrap();
        // Nearest-rank: ceil(p/100 * n)-th element (1-indexed) on the sorted slice.
        assert_eq!(s.min, 1.0);
        assert_eq!(s.median, 5.0); // ceil(0.50*10)=5 -> 5th element
        assert_eq!(s.p90, 9.0); // ceil(0.90*10)=9 -> 9th element
        assert_eq!(s.p99, 10.0); // ceil(0.99*10)=10 -> 10th element
        // median=5; abs devs sorted -> median of [0,1,1,2,2,3,3,4,4,5] = 2
        assert_eq!(s.mad, 2.0);
    }

    #[test]
    fn summarize_empty_is_none() {
        assert!(summarize(&[]).is_none());
    }

    #[test]
    fn summarize_single_sample() {
        let s = summarize(&[42.0]).unwrap();
        assert_eq!(s.median, 42.0);
        assert_eq!(s.p99, 42.0);
        assert_eq!(s.mad, 0.0);
        assert_eq!(s.min, 42.0);
    }
}
