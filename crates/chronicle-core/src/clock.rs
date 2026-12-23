use chrono::{DateTime, TimeDelta, Utc};
use std::fmt;
use std::sync::{Arc, RwLock};
use std::time::Duration;

/// The whole milliseconds in `duration`, at most `u64::MAX`.
pub fn duration_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Abstraction over wall-clock time so tests can advance durable timers and timeouts deterministically.
pub trait Clock: Send + Sync + fmt::Debug {
    fn now(&self) -> DateTime<Utc>;
}

/// Real UTC wall clock.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl SystemClock {
    pub fn new() -> Arc<Self> {
        Arc::new(Self)
    }
}

impl Clock for SystemClock {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }
}

/// Deterministic controllable clock for tests and simulations.
#[derive(Debug, Clone)]
pub struct ManualClock {
    inner: Arc<RwLock<DateTime<Utc>>>,
}

impl ManualClock {
    pub fn new(initial: DateTime<Utc>) -> Self {
        Self {
            inner: Arc::new(RwLock::new(initial)),
        }
    }

    pub fn epoch() -> Self {
        Self::new(DateTime::<Utc>::from_timestamp(1_700_000_000, 0).unwrap_or_else(Utc::now))
    }

    /// Moves the clock forward by `duration`, or to the last date that can be represented.
    pub fn advance(&self, duration: Duration) {
        if let Ok(mut guard) = self.inner.write() {
            let end = TimeDelta::from_std(duration)
                .ok()
                .and_then(|delta| guard.checked_add_signed(delta));
            *guard = end.unwrap_or(DateTime::<Utc>::MAX_UTC);
        }
    }

    pub fn set(&self, time: DateTime<Utc>) {
        if let Ok(mut guard) = self.inner.write() {
            *guard = time;
        }
    }

    pub fn arc(&self) -> Arc<dyn Clock> {
        Arc::new(self.clone())
    }
}

impl Clock for ManualClock {
    fn now(&self) -> DateTime<Utc> {
        self.inner
            .read()
            .map(|guard| *guard)
            .unwrap_or_else(|_| Utc::now())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_manual_clock_stops_at_the_last_date() {
        // Too long for the calendar, and even for a `TimeDelta`.
        for duration in [Duration::from_millis(i64::MAX as u64), Duration::MAX] {
            let clock = ManualClock::epoch();
            clock.advance(duration);
            assert_eq!(clock.now(), DateTime::<Utc>::MAX_UTC, "{duration:?}");
            clock.advance(Duration::from_secs(1));
            assert_eq!(clock.now(), DateTime::<Utc>::MAX_UTC);
        }
    }
}
