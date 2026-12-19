use chrono::{DateTime, TimeDelta, Utc};
use std::fmt;
use std::sync::{Arc, RwLock};
use std::time::Duration;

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

    pub fn advance(&self, duration: Duration) {
        if let Ok(mut guard) = self.inner.write() {
            let delta = TimeDelta::from_std(duration).unwrap_or_else(|_| TimeDelta::seconds(0));
            *guard += delta;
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
