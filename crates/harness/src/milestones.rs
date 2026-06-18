//! A single scenario run records several named timestamps, so one execution
//! yields several metrics (e.g. create, boot, reachable). Deltas between
//! consecutive marks localize a regression to a phase.

use std::time::Instant;

pub struct Milestones {
    start: Instant,
    marks: Vec<(String, Instant)>,
}

impl Milestones {
    pub fn start() -> Self {
        let now = Instant::now();
        Milestones { start: now, marks: vec![("submit".to_string(), now)] }
    }

    pub fn mark(&mut self, name: &str) {
        self.marks.push((name.to_string(), Instant::now()));
    }

    /// Consecutive deltas in milliseconds, keyed `<from>__<to>`.
    pub fn deltas(&self) -> Vec<(String, f64)> {
        self.marks
            .windows(2)
            .map(|w| {
                let (from, t0) = &w[0];
                let (to, t1) = &w[1];
                (format!("{from}__{to}"), dur_ms(*t0, *t1))
            })
            .collect()
    }

    pub fn total_ms(&self) -> f64 {
        match self.marks.last() {
            Some((_, last)) => dur_ms(self.start, *last),
            None => 0.0,
        }
    }
}

fn dur_ms(a: Instant, b: Instant) -> f64 {
    b.duration_since(a).as_secs_f64() * 1000.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread::sleep;
    use std::time::Duration;

    #[test]
    fn deltas_are_named_and_positive() {
        let mut m = Milestones::start();
        sleep(Duration::from_millis(5));
        m.mark("created");
        sleep(Duration::from_millis(5));
        m.mark("reachable");
        let d = m.deltas();
        assert_eq!(d.len(), 2);
        assert_eq!(d[0].0, "submit__created");
        assert_eq!(d[1].0, "created__reachable");
        assert!(d[0].1 >= 4.0, "delta should be ~5ms, got {}", d[0].1);
        assert!(m.total_ms() >= 9.0);
    }
}
