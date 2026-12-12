use std::sync::atomic::{AtomicU64, Ordering};

use crate::error::{ReaperError, Result};

/// Lifecycle state of a `ManagedProcess`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ProcessState {
    /// Initial state prior to spawning.
    Idle,
    /// Single-flight spawn and OS containment attachment in progress.
    Spawning,
    /// Process is alive, stdio pumps are active, and ready for checkout.
    Ready,
    /// Process is exclusively leased to a caller.
    Busy,
    /// `stdin` closed; waiting for graceful exit up to `eof_grace`.
    Draining,
    /// Escalated OS-level tree kill in progress.
    Terminating,
    /// Applying truncated exponential backoff before retrying spawn.
    Restarting(u32),
    /// Circuit breaker open; refusing spawns until cooldown elapses.
    CircuitOpen,
    /// Terminal state: all OS handles/FDs closed and process reaped.
    Dead,
}

impl ProcessState {
    const TAG_IDLE: u64 = 0;
    const TAG_SPAWNING: u64 = 1;
    const TAG_READY: u64 = 2;
    const TAG_BUSY: u64 = 3;
    const TAG_DRAINING: u64 = 4;
    const TAG_TERMINATING: u64 = 5;
    const TAG_RESTARTING: u64 = 6;
    const TAG_CIRCUIT_OPEN: u64 = 7;
    const TAG_DEAD: u64 = 8;

    /// Encodes a `ProcessState` into a lock-free `u64` representation.
    /// High 32 bits hold the discriminant tag; low 32 bits hold the restart attempt count.
    #[must_use]
    pub const fn encode(self) -> u64 {
        match self {
            Self::Idle => Self::TAG_IDLE << 32,
            Self::Spawning => Self::TAG_SPAWNING << 32,
            Self::Ready => Self::TAG_READY << 32,
            Self::Busy => Self::TAG_BUSY << 32,
            Self::Draining => Self::TAG_DRAINING << 32,
            Self::Terminating => Self::TAG_TERMINATING << 32,
            Self::Restarting(attempt) => (Self::TAG_RESTARTING << 32) | (attempt as u64),
            Self::CircuitOpen => Self::TAG_CIRCUIT_OPEN << 32,
            Self::Dead => Self::TAG_DEAD << 32,
        }
    }

    /// Decodes a packed `u64` back into a `ProcessState`.
    #[must_use]
    pub const fn decode(raw: u64) -> Self {
        let tag = raw >> 32;
        let payload = (raw & 0xFFFF_FFFF) as u32;
        match tag {
            Self::TAG_IDLE => Self::Idle,
            Self::TAG_SPAWNING => Self::Spawning,
            Self::TAG_READY => Self::Ready,
            Self::TAG_BUSY => Self::Busy,
            Self::TAG_DRAINING => Self::Draining,
            Self::TAG_TERMINATING => Self::Terminating,
            Self::TAG_RESTARTING => Self::Restarting(payload),
            Self::TAG_CIRCUIT_OPEN => Self::CircuitOpen,
            _ => Self::Dead,
        }
    }

    /// Returns `true` if transitioning directly from `self` to `next` is permitted by the FSM.
    #[must_use]
    pub const fn can_transition_to(self, next: Self) -> bool {
        match (self, next) {
            // Initial spawn
            (Self::Idle, Self::Spawning) => true,
            // Spawn outcomes
            (Self::Spawning, Self::Ready) => true,
            (Self::Spawning, Self::Restarting(_)) => true,
            (Self::Spawning, Self::Terminating) => true,
            (Self::Spawning, Self::Dead) => true,
            // Pool checkout / release cycle
            (Self::Ready, Self::Busy) => true,
            (Self::Busy, Self::Ready) => true,
            // Graceful draining or direct escalation
            (Self::Ready, Self::Draining) => true,
            (Self::Busy, Self::Draining) => true,
            (Self::Ready, Self::Terminating) => true,
            (Self::Busy, Self::Terminating) => true,
            (Self::Draining, Self::Terminating) => true,
            (Self::Draining, Self::Dead) => true,
            // Terminating outcomes
            (Self::Terminating, Self::Dead) => true,
            (Self::Terminating, Self::Restarting(_)) => true,
            // Restart / Circuit breaker outcomes
            (Self::Restarting(_), Self::Spawning) => true,
            (Self::Restarting(_), Self::CircuitOpen) => true,
            (Self::Restarting(_), Self::Terminating) => true,
            (Self::Restarting(_), Self::Dead) => true,
            // Circuit breaker recovery or final teardown
            (Self::CircuitOpen, Self::Spawning) => true,
            (Self::CircuitOpen, Self::Dead) => true,
            _ => false,
        }
    }
}

/// Lock-free atomic state machine enforcing `ProcessState` invariants.
#[derive(Debug)]
pub struct StateMachine {
    state: AtomicU64,
}

impl Default for StateMachine {
    fn default() -> Self {
        Self::new(ProcessState::Idle)
    }
}

impl StateMachine {
    /// Creates a new state machine initialized to `initial`.
    #[must_use]
    pub const fn new(initial: ProcessState) -> Self {
        Self {
            state: AtomicU64::new(initial.encode()),
        }
    }

    /// Loads the current state with `Acquire` ordering.
    #[must_use]
    pub fn current(&self) -> ProcessState {
        ProcessState::decode(self.state.load(Ordering::Acquire))
    }

    /// Atomically transitions from the current state to `next`, returning the previous state
    /// or `ReaperError::InvalidStateTransition` if the transition is disallowed.
    pub fn transition(&self, next: ProcessState) -> Result<ProcessState> {
        let mut current_raw = self.state.load(Ordering::Acquire);
        loop {
            let current = ProcessState::decode(current_raw);
            if !current.can_transition_to(next) {
                return Err(ReaperError::InvalidStateTransition {
                    from: current,
                    to: next,
                });
            }
            match self.state.compare_exchange_weak(
                current_raw,
                next.encode(),
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(current),
                Err(observed) => current_raw = observed,
            }
        }
    }

    /// Atomically transitions only if the current state equals `expected`.
    pub fn compare_and_transition(
        &self,
        expected: ProcessState,
        next: ProcessState,
    ) -> Result<()> {
        if !expected.can_transition_to(next) {
            return Err(ReaperError::InvalidStateTransition {
                from: expected,
                to: next,
            });
        }
        self.state
            .compare_exchange(
                expected.encode(),
                next.encode(),
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map(|_| ())
            .map_err(|observed| ReaperError::InvalidStateTransition {
                from: ProcessState::decode(observed),
                to: next,
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL_STATES: &[ProcessState] = &[
        ProcessState::Idle,
        ProcessState::Spawning,
        ProcessState::Ready,
        ProcessState::Busy,
        ProcessState::Draining,
        ProcessState::Terminating,
        ProcessState::Restarting(1),
        ProcessState::CircuitOpen,
        ProcessState::Dead,
    ];

    #[test]
    fn encode_decode_roundtrip_for_all_states() {
        for &state in ALL_STATES {
            assert_eq!(ProcessState::decode(state.encode()), state);
        }
        assert_eq!(
            ProcessState::decode(ProcessState::Restarting(42).encode()),
            ProcessState::Restarting(42)
        );
    }

    #[test]
    fn happy_path_lifecycle_transitions() {
        let fsm = StateMachine::new(ProcessState::Idle);
        assert_eq!(fsm.transition(ProcessState::Spawning).ok(), Some(ProcessState::Idle));
        assert_eq!(fsm.transition(ProcessState::Ready).ok(), Some(ProcessState::Spawning));
        assert_eq!(fsm.transition(ProcessState::Busy).ok(), Some(ProcessState::Ready));
        assert_eq!(fsm.transition(ProcessState::Ready).ok(), Some(ProcessState::Busy));
        assert_eq!(fsm.transition(ProcessState::Draining).ok(), Some(ProcessState::Ready));
        assert_eq!(
            fsm.transition(ProcessState::Terminating).ok(),
            Some(ProcessState::Draining)
        );
        assert_eq!(
            fsm.transition(ProcessState::Dead).ok(),
            Some(ProcessState::Terminating)
        );
        assert_eq!(fsm.current(), ProcessState::Dead);
    }

    #[test]
    fn restart_and_circuit_breaker_transitions() {
        let fsm = StateMachine::new(ProcessState::Idle);
        assert!(fsm.transition(ProcessState::Spawning).is_ok());
        assert!(fsm.transition(ProcessState::Restarting(1)).is_ok());
        assert!(fsm.transition(ProcessState::Spawning).is_ok());
        assert!(fsm.transition(ProcessState::Restarting(2)).is_ok());
        assert!(fsm.transition(ProcessState::CircuitOpen).is_ok());
        // Recovery from CircuitOpen -> Spawning -> Ready
        assert!(fsm.transition(ProcessState::Spawning).is_ok());
        assert!(fsm.transition(ProcessState::Ready).is_ok());
    }

    #[test]
    fn dead_is_strictly_terminal() {
        for &target in ALL_STATES {
            let fsm = StateMachine::new(ProcessState::Dead);
            let err = fsm.transition(target);
            assert!(
                matches!(
                    err,
                    Err(ReaperError::InvalidStateTransition {
                        from: ProcessState::Dead,
                        to
                    }) if to == target
                ),
                "Dead must never transition to {target:?}"
            );
        }
    }

    #[test]
    fn exhaustive_invalid_transition_matrix() {
        for &from in ALL_STATES {
            for &to in ALL_STATES {
                let fsm = StateMachine::new(from);
                let result = fsm.transition(to);
                if from.can_transition_to(to) {
                    assert!(result.is_ok(), "expected {from:?} -> {to:?} to succeed");
                    assert_eq!(fsm.current(), to);
                } else {
                    assert!(
                        matches!(
                            result,
                            Err(ReaperError::InvalidStateTransition { from: f, to: t })
                                if f == from && t == to
                        ),
                        "expected {from:?} -> {to:?} to fail with InvalidStateTransition"
                    );
                    assert_eq!(fsm.current(), from);
                }
            }
        }
    }

    #[test]
    fn compare_and_transition_rejects_stale_expected_state() {
        let fsm = StateMachine::new(ProcessState::Ready);
        let err = fsm.compare_and_transition(ProcessState::Idle, ProcessState::Spawning);
        assert!(matches!(
            err,
            Err(ReaperError::InvalidStateTransition {
                from: ProcessState::Ready,
                to: ProcessState::Spawning
            })
        ));
        assert_eq!(fsm.current(), ProcessState::Ready);
    }
}
