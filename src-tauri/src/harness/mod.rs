//! Harness foundation: normalised events, the turn supervisor and the adapter
//! contract. Adapters arrive in later slices.
#![allow(dead_code)]

use crate::{
    domain::{HarnessApproval, HarnessProtocol},
    error::{AppError, AppResult},
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

pub mod codex;
pub mod process;
pub mod transport;

/// Normalised events emitted by an external agent adapter. Adapters cap each
/// string field when they construct the event; serde performs no truncation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HarnessEvent {
    TurnStarted {
        turn_id: String,
    },
    TextDelta {
        turn_id: String,
        text: String,
    },
    AssistantMessage {
        turn_id: String,
        text: String,
    },
    Tool {
        turn_id: String,
        native_id: Option<String>,
        kind: String,
        path: Option<String>,
        status: String,
    },
    Approval {
        turn_id: String,
        request: HarnessApproval,
    },
    Question {
        turn_id: String,
        text: String,
    },
    Usage {
        turn_id: String,
        input_tokens: u64,
        output_tokens: u64,
    },
    TurnCompleted {
        turn_id: String,
        status: String,
    },
    Failed {
        turn_id: String,
        code: String,
        message: String,
    },
}

/// The right to run one harness turn. It is returned to the supervisor when
/// the turn ends and is checked by identity, not just by session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnToken {
    session_id: String,
    sequence: u64,
}

const MAX_ACTIVE_TURNS: usize = 4;

/// In-memory turn gate. It owns no process and is synchronous on purpose; the
/// transport layer that arrives in a later slice builds on this contract.
#[derive(Debug, Default)]
pub struct HarnessSupervisor {
    active: HashMap<String, u64>,
    last_sequence: u64,
}

impl HarnessSupervisor {
    /// Reserve the one active turn allowed for a session. Four sessions may be
    /// active at once; the fifth waits with a stable capacity error.
    pub fn reserve_turn(&mut self, session_id: impl Into<String>) -> AppResult<TurnToken> {
        let session_id = session_id.into();
        if self.active.contains_key(&session_id) {
            return Err(AppError::new(
                "harness_turn_active",
                "This task already has an active harness turn.",
            ));
        }
        if self.active.len() >= MAX_ACTIVE_TURNS {
            return Err(AppError::new(
                "harness_capacity",
                "Four harness turns are already active. Wait for one to finish.",
            ));
        }
        self.last_sequence = self.last_sequence.saturating_add(1);
        let sequence = self.last_sequence;
        self.active.insert(session_id.clone(), sequence);
        Ok(TurnToken {
            session_id,
            sequence,
        })
    }

    /// Release a turn. Returns whether this token still owned an active turn,
    /// so a token released twice cannot release a later turn for its session.
    pub fn release_turn(&mut self, token: TurnToken) -> bool {
        if self.active.get(&token.session_id) == Some(&token.sequence) {
            self.active.remove(&token.session_id);
            true
        } else {
            false
        }
    }
}

/// The contract every harness adapter implements. No adapters exist yet.
pub trait HarnessAdapter {
    fn protocol(&self) -> HarnessProtocol;
    fn id(&self) -> &'static str;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn approval() -> HarnessApproval {
        HarnessApproval {
            id: "approval-1".into(),
            wire_id: "wire-1".into(),
            title: "Run the test suite".into(),
            categories: vec!["command".into(), "in_root".into()],
            can_always_allow: false,
        }
    }

    #[test]
    fn every_harness_event_variant_roundtrips_through_json() {
        let events = vec![
            HarnessEvent::TurnStarted {
                turn_id: "turn-1".into(),
            },
            HarnessEvent::TextDelta {
                turn_id: "turn-1".into(),
                text: "Working".into(),
            },
            HarnessEvent::AssistantMessage {
                turn_id: "turn-1".into(),
                text: "Finished".into(),
            },
            HarnessEvent::Tool {
                turn_id: "turn-1".into(),
                native_id: Some("call-1".into()),
                kind: "command".into(),
                path: Some("src/lib.rs".into()),
                status: "completed".into(),
            },
            HarnessEvent::Approval {
                turn_id: "turn-1".into(),
                request: approval(),
            },
            HarnessEvent::Question {
                turn_id: "turn-1".into(),
                text: "Which branch?".into(),
            },
            HarnessEvent::Usage {
                turn_id: "turn-1".into(),
                input_tokens: 12,
                output_tokens: 34,
            },
            HarnessEvent::TurnCompleted {
                turn_id: "turn-1".into(),
                status: "completed".into(),
            },
            HarnessEvent::Failed {
                turn_id: "turn-1".into(),
                code: "adapter_failed".into(),
                message: "The agent disconnected.".into(),
            },
        ];

        for event in events {
            let json = serde_json::to_string(&event).unwrap();
            let restored: HarnessEvent = serde_json::from_str(&json).unwrap();
            assert_eq!(restored, event);
        }
    }

    #[test]
    fn a_session_can_hold_only_one_active_turn() {
        let mut supervisor = HarnessSupervisor::default();
        let _first = supervisor.reserve_turn("session-1").unwrap();

        let error = supervisor.reserve_turn("session-1").unwrap_err();
        assert_eq!(error.code, "harness_turn_active");
    }

    #[test]
    fn release_frees_the_session_and_a_token_cannot_be_released_twice() {
        let mut supervisor = HarnessSupervisor::default();
        let token = supervisor.reserve_turn("session-1").unwrap();

        assert!(supervisor.release_turn(token.clone()));
        assert!(!supervisor.release_turn(token.clone()));

        let next = supervisor.reserve_turn("session-1").unwrap();
        assert!(!supervisor.release_turn(token));
        assert!(supervisor.release_turn(next));
    }

    #[test]
    fn a_fifth_session_gets_a_stable_capacity_error() {
        let mut supervisor = HarnessSupervisor::default();
        let first = supervisor.reserve_turn("session-1").unwrap();
        let _second = supervisor.reserve_turn("session-2").unwrap();
        let _third = supervisor.reserve_turn("session-3").unwrap();
        let _fourth = supervisor.reserve_turn("session-4").unwrap();

        let error = supervisor.reserve_turn("session-5").unwrap_err();
        assert_eq!(error.code, "harness_capacity");

        assert!(supervisor.release_turn(first));
        assert!(supervisor.reserve_turn("session-5").is_ok());
    }
}
