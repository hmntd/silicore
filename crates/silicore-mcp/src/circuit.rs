use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use thiserror::Error;
use tokio::sync::Notify;

use crate::config::{CircuitBreakerConfig, PeripheralState};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CircuitPhase {
    Closed,
    Degraded,
    Open { opened_at: Instant },
    HalfOpen { probe_in_flight: bool },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum CircuitError {
    #[error("ERR_MCP_CIRCUIT_OPEN")]
    CircuitOpen,

    #[error("timed out waiting for HALF_OPEN circuit probe")]
    WaitTimeout,
}

struct BreakerState {
    phase: CircuitPhase,
    failures: VecDeque<Instant>,
}

struct BreakerShared {
    config: CircuitBreakerConfig,
    state: Mutex<BreakerState>,
    notify: Notify,
}

impl BreakerShared {
    fn prune_old_failures(&self, st: &mut BreakerState, now: Instant) {
        let window = Duration::from_millis(self.config.window_ms);
        while let Some(&front) = st.failures.front() {
            if now.saturating_duration_since(front) > window {
                st.failures.pop_front();
            } else {
                break;
            }
        }
    }

    fn record_success(&self) {
        let mut st = self.state.lock().expect("circuit breaker mutex poisoned");
        st.failures.clear();
        st.phase = CircuitPhase::Closed;
        drop(st);
        self.notify.notify_waiters();
    }

    fn record_transport_failure(&self, now: Instant) {
        let mut st = self.state.lock().expect("circuit breaker mutex poisoned");
        self.prune_old_failures(&mut st, now);
        st.failures.push_back(now);

        let threshold = usize::from(self.config.failure_threshold.max(1));
        st.phase = match st.phase {
            CircuitPhase::HalfOpen { .. } => CircuitPhase::Open { opened_at: now },
            _ if st.failures.len() >= threshold => CircuitPhase::Open { opened_at: now },
            _ => CircuitPhase::Degraded,
        };
        drop(st);
        self.notify.notify_waiters();
    }

    fn abandon_probe(&self) {
        let mut st = self.state.lock().expect("circuit breaker mutex poisoned");
        if matches!(
            st.phase,
            CircuitPhase::HalfOpen {
                probe_in_flight: true
            }
        ) {
            st.phase = CircuitPhase::Open {
                opened_at: Instant::now(),
            };
        }
        drop(st);
        self.notify.notify_waiters();
    }
}

/// RAII permit representing admission through a [`SlidingWindowCircuitBreaker`].
///
/// If a `HALF_OPEN` probe permit is dropped without recording success or failure
/// (for example, due to task cancellation or pre-transport timeout), it re-opens
/// the circuit and wakes waiting callers so they can never deadlock.
pub struct CircuitPermit {
    shared: Arc<BreakerShared>,
    is_probe: bool,
    resolved: bool,
}

impl CircuitPermit {
    pub fn is_probe(&self) -> bool {
        self.is_probe
    }

    pub fn record_success(mut self) {
        self.resolved = true;
        self.shared.record_success();
    }

    pub fn record_transport_failure(mut self, now: Instant) {
        self.resolved = true;
        self.shared.record_transport_failure(now);
    }
}

impl Drop for CircuitPermit {
    fn drop(&mut self) {
        if !self.resolved && self.is_probe {
            self.shared.abandon_probe();
        }
    }
}

/// Sliding-window circuit breaker guarding outbound MCP peripheral calls (`RFC-003 §3.1`).
#[derive(Clone)]
pub struct SlidingWindowCircuitBreaker {
    shared: Arc<BreakerShared>,
}

impl SlidingWindowCircuitBreaker {
    pub fn new(config: CircuitBreakerConfig) -> Self {
        Self {
            shared: Arc::new(BreakerShared {
                config,
                state: Mutex::new(BreakerState {
                    phase: CircuitPhase::Closed,
                    failures: VecDeque::new(),
                }),
                notify: Notify::new(),
            }),
        }
    }

    pub fn phase(&self) -> CircuitPhase {
        self.shared
            .state
            .lock()
            .expect("circuit breaker mutex poisoned")
            .phase
    }

    /// Combines underlying transport lifecycle state with live circuit breaker health.
    pub fn effective_peripheral_state(&self, transport_state: PeripheralState) -> PeripheralState {
        if transport_state != PeripheralState::Ready {
            return transport_state;
        }
        match self.phase() {
            CircuitPhase::Closed => PeripheralState::Ready,
            CircuitPhase::Degraded => PeripheralState::Degraded,
            CircuitPhase::Open { .. } => PeripheralState::CircuitOpen,
            CircuitPhase::HalfOpen { .. } => PeripheralState::HalfOpen,
        }
    }

    pub fn record_success(&self) {
        self.shared.record_success();
    }

    pub fn record_transport_failure(&self, now: Instant) {
        self.shared.record_transport_failure(now);
    }

    /// Acquires permission to invoke the peripheral.
    ///
    /// - `Closed` / `Degraded`: immediate permit.
    /// - `Open`: immediate `CircuitOpen` during cooldown; transitions to `HalfOpen` probe after cooldown.
    /// - `HalfOpen` with active probe: defers concurrent callers via `Notify` up to `max_wait`.
    pub async fn acquire_permit(&self, max_wait: Duration) -> Result<CircuitPermit, CircuitError> {
        let cooldown = Duration::from_millis(self.shared.config.cooldown_ms);
        let deadline = Instant::now() + max_wait;

        loop {
            let notified = self.shared.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let wait_for_probe = {
                let mut st = self
                    .shared
                    .state
                    .lock()
                    .expect("circuit breaker mutex poisoned");
                match st.phase {
                    CircuitPhase::Closed | CircuitPhase::Degraded => {
                        return Ok(CircuitPermit {
                            shared: Arc::clone(&self.shared),
                            is_probe: false,
                            resolved: false,
                        });
                    }
                    CircuitPhase::Open { opened_at } => {
                        if opened_at.elapsed() >= cooldown {
                            st.phase = CircuitPhase::HalfOpen {
                                probe_in_flight: true,
                            };
                            return Ok(CircuitPermit {
                                shared: Arc::clone(&self.shared),
                                is_probe: true,
                                resolved: false,
                            });
                        }
                        return Err(CircuitError::CircuitOpen);
                    }
                    CircuitPhase::HalfOpen {
                        probe_in_flight: false,
                    } => {
                        st.phase = CircuitPhase::HalfOpen {
                            probe_in_flight: true,
                        };
                        return Ok(CircuitPermit {
                            shared: Arc::clone(&self.shared),
                            is_probe: true,
                            resolved: false,
                        });
                    }
                    CircuitPhase::HalfOpen {
                        probe_in_flight: true,
                    } => true,
                }
            };

            if wait_for_probe {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(CircuitError::WaitTimeout);
                }
                if tokio::time::timeout(remaining, notified).await.is_err() {
                    return Err(CircuitError::WaitTimeout);
                }
            }
        }
    }
}
