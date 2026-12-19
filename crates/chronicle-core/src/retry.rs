use serde::{Deserialize, Serialize};
use std::time::Duration;

/// Deterministic exponential backoff retry policy used by activities, workflows, and the outbox relay.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RetryPolicy {
    pub initial_interval_ms: u64,
    pub backoff_coefficient: f64,
    pub maximum_interval_ms: u64,
    /// `0` means unlimited attempts.
    pub maximum_attempts: u32,
    #[serde(default)]
    pub non_retryable_errors: Vec<String>,
    /// Deterministic jitter ratio in `0.0..=1.0`.
    #[serde(default)]
    pub jitter_ratio: f64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            initial_interval_ms: 100,
            backoff_coefficient: 2.0,
            maximum_interval_ms: 30_000,
            maximum_attempts: 3,
            non_retryable_errors: Vec::new(),
            jitter_ratio: 0.0,
        }
    }
}

impl RetryPolicy {
    pub fn no_retry() -> Self {
        Self {
            initial_interval_ms: 0,
            backoff_coefficient: 1.0,
            maximum_interval_ms: 0,
            maximum_attempts: 1,
            non_retryable_errors: Vec::new(),
            jitter_ratio: 0.0,
        }
    }

    pub fn is_retryable(&self, error_type: &str) -> bool {
        !self
            .non_retryable_errors
            .iter()
            .any(|candidate| candidate == error_type)
    }

    /// Computes the delay before the next attempt after `attempt` (1-indexed) failed.
    /// Returns `None` if `maximum_attempts` has been reached.
    pub fn next_backoff(&self, attempt: u32, deterministic_seed: u64) -> Option<Duration> {
        if self.maximum_attempts > 0 && attempt >= self.maximum_attempts {
            return None;
        }

        let exp = attempt.saturating_sub(1);
        let coeff = if self.backoff_coefficient.is_finite() && self.backoff_coefficient >= 1.0 {
            self.backoff_coefficient
        } else {
            1.0
        };
        let raw_ms = (self.initial_interval_ms as f64) * coeff.powf(exp as f64);
        let max_ms = self.maximum_interval_ms.max(self.initial_interval_ms) as f64;
        let capped_ms = if raw_ms.is_finite() {
            raw_ms.min(max_ms).max(0.0)
        } else {
            max_ms
        };

        let jitter = self.jitter_ratio.clamp(0.0, 1.0);
        let final_ms = if jitter > 0.0 && capped_ms > 0.0 {
            let mixed = splitmix64(deterministic_seed ^ (attempt as u64).wrapping_mul(0x9E37_79B9));
            let unit = (mixed as f64) / (u64::MAX as f64); // 0.0..=1.0
            let factor = 1.0 + (unit * 2.0 - 1.0) * jitter;
            (capped_ms * factor).clamp(0.0, max_ms)
        } else {
            capped_ms
        };

        Some(Duration::from_millis(final_ms.round() as u64))
    }
}

/// Deterministic SplitMix64 mixing function (no external RNG dependency).
pub fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exponential_backoff_caps_and_stops() {
        let policy = RetryPolicy {
            initial_interval_ms: 100,
            backoff_coefficient: 2.0,
            maximum_interval_ms: 350,
            maximum_attempts: 4,
            non_retryable_errors: vec!["Fatal".into()],
            jitter_ratio: 0.0,
        };

        assert_eq!(policy.next_backoff(1, 42), Some(Duration::from_millis(100)));
        assert_eq!(policy.next_backoff(2, 42), Some(Duration::from_millis(200)));
        assert_eq!(policy.next_backoff(3, 42), Some(Duration::from_millis(350)));
        assert_eq!(policy.next_backoff(4, 42), None);
        assert!(!policy.is_retryable("Fatal"));
        assert!(policy.is_retryable("Transient"));
    }

    #[test]
    fn jitter_is_deterministic() {
        let policy = RetryPolicy {
            initial_interval_ms: 1000,
            backoff_coefficient: 2.0,
            maximum_interval_ms: 10_000,
            maximum_attempts: 5,
            non_retryable_errors: Vec::new(),
            jitter_ratio: 0.25,
        };
        let a = policy.next_backoff(1, 99);
        let b = policy.next_backoff(1, 99);
        let c = policy.next_backoff(1, 100);
        assert_eq!(a, b);
        assert_ne!(a, c);
    }
}
