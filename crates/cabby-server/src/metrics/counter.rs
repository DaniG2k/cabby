//! Monotonic counter with an interval delta (upstream `metrics/counter.go`).

use std::sync::atomic::{AtomicU64, Ordering};

/// A counter. Increments are single relaxed atomic adds; the interval fields
/// are only written by rotation.
#[derive(Debug)]
pub struct Counter {
    name: String,
    desc: String,
    value: AtomicU64,
    last_interval_value: AtomicU64,
    last_interval_delta: AtomicU64,
}

impl Counter {
    pub fn new(name: &str, desc: &str) -> Self {
        Self {
            name: name.to_owned(),
            desc: desc.to_owned(),
            value: AtomicU64::new(0),
            last_interval_value: AtomicU64::new(0),
            last_interval_delta: AtomicU64::new(0),
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn desc(&self) -> &str {
        &self.desc
    }

    pub fn value(&self) -> u64 {
        self.value.load(Ordering::Relaxed)
    }

    /// The delta of the last completed interval (the raw value before the first rotation).
    pub fn interval_value(&self) -> u64 {
        if self.last_interval_value.load(Ordering::Relaxed) == 0 {
            return self.value();
        }
        self.last_interval_delta.load(Ordering::Relaxed)
    }

    /// Adds one; returns the new value.
    #[inline]
    pub fn inc(&self) -> u64 {
        self.add(1)
    }

    /// Adds `n`; returns the new value.
    #[inline]
    pub fn add(&self, n: u64) -> u64 {
        self.value.fetch_add(n, Ordering::Relaxed).wrapping_add(n)
    }

    /// Closes the current interval.
    pub fn update_delta(&self) {
        let now = self.value.load(Ordering::Relaxed);
        let last = self.last_interval_value.load(Ordering::Relaxed);
        self.last_interval_delta.store(now.wrapping_sub(last), Ordering::Relaxed);
        self.last_interval_value.store(now, Ordering::Relaxed);
    }
}

/// A counter with one label whose values are fixed when it is registered:
/// one series per value, all present from the start, and no other series is
/// ever added.
#[derive(Debug)]
pub struct LabeledCounter {
    name: String,
    desc: String,
    label: &'static str,
    series: Box<[(&'static str, Counter)]>,
}

impl LabeledCounter {
    pub fn new(name: &str, desc: &str, label: &'static str, values: &[&'static str]) -> Self {
        Self {
            name: name.to_owned(),
            desc: desc.to_owned(),
            label,
            series: values.iter().map(|v| (*v, Counter::new(name, desc))).collect(),
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn desc(&self) -> &str {
        &self.desc
    }

    /// The label's name.
    pub fn label(&self) -> &'static str {
        self.label
    }

    /// The series, in the order of the values given at registration.
    pub fn series(&self) -> impl Iterator<Item = (&'static str, &Counter)> {
        self.series.iter().map(|(v, c)| (*v, c))
    }

    /// The series of the label value `value`.
    pub fn get(&self, value: &str) -> Option<&Counter> {
        self.series.iter().find(|(v, _)| *v == value).map(|(_, c)| c)
    }

    /// Closes the current interval of every series.
    pub fn update_delta(&self) {
        for (_, c) in self.series.iter() {
            c.update_delta();
        }
    }
}
