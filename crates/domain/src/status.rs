//! The shipment status and the set of legal moves between statuses.
//!
//! Every legal move is one row of [`TRANSITIONS`]. Nothing else in this crate, and
//! nothing outside it, decides whether a move is legal: call [`transition`] and
//! read the result. `DATA_AND_MESSAGING.md` §1 fixes the four statuses.

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// The status of a shipment.
///
/// `#[non_exhaustive]` is deliberately *not* used: the exhaustive `match` in
/// [`Status::as_db_str`] and [`Status::from_db_str`] must fail to compile when a
/// status is added, so the storage mapping cannot drift from this type. The
/// database `CHECK` constraint in migration 0001 has the same job at the other
/// end; adding a status is therefore a migration, not only an enum edit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Created,
    InTransit,
    Delivered,
    Cancelled,
}

impl Status {
    /// Every status, in the order they appear in the design document.
    pub const ALL: [Status; 4] = [
        Status::Created,
        Status::InTransit,
        Status::Delivered,
        Status::Cancelled,
    ];

    /// The wire and storage spelling. Stable: it is in the database and in the
    /// event payload, so changing it is a contract change, not a refactor.
    pub const fn as_db_str(self) -> &'static str {
        match self {
            Status::Created => "created",
            Status::InTransit => "in_transit",
            Status::Delivered => "delivered",
            Status::Cancelled => "cancelled",
        }
    }

    pub fn from_db_str(value: &str) -> Option<Status> {
        match value {
            "created" => Some(Status::Created),
            "in_transit" => Some(Status::InTransit),
            "delivered" => Some(Status::Delivered),
            "cancelled" => Some(Status::Cancelled),
            _ => None,
        }
    }

    /// Terminal statuses accept no further move. Expressed as a predicate over
    /// the table rather than as a second list, so it cannot disagree with it.
    pub fn is_terminal(self) -> bool {
        !TRANSITIONS
            .iter()
            .any(|row| row.from == self && row.to != self)
    }
}

/// One row of the transition table: a legal move, and why it is legal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Transition {
    pub from: Status,
    pub to: Status,
    pub reason: &'static str,
}

/// The transition table. This is the single source of truth for what a shipment
/// may do next.
///
/// Reading it top to bottom is the whole domain rule:
///
/// | from       | to         | allowed |
/// | ---------- | ---------- | ------- |
/// | created    | in_transit | yes     |
/// | created    | cancelled  | yes     |
/// | in_transit | delivered  | yes     |
/// | in_transit | cancelled  | yes     |
/// | delivered  | anything   | no      |
/// | cancelled  | anything   | no      |
/// | any pair not listed above |          | no |
///
/// `created -> delivered` is absent on purpose: a parcel that was never in
/// transit was not delivered, and allowing it would let a caller skip the
/// tracking timeline the worker and the audit consumer depend on.
pub const TRANSITIONS: &[Transition] = &[
    Transition {
        from: Status::Created,
        to: Status::InTransit,
        reason: "a parcel measured at the first site leaves towards the next",
    },
    Transition {
        from: Status::Created,
        to: Status::Cancelled,
        reason: "a shipment can be cancelled before it moves",
    },
    Transition {
        from: Status::InTransit,
        to: Status::Delivered,
        reason: "a parcel in transit reaches its destination",
    },
    Transition {
        from: Status::InTransit,
        to: Status::Cancelled,
        reason: "a parcel in transit can still be cancelled",
    },
];

/// Why a move was refused.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TransitionError {
    /// No row of [`TRANSITIONS`] covers `from -> to`. This is the illegal
    /// transition the API reports as `409 Conflict`.
    #[error("illegal transition from `{from}` to `{to}`")]
    Illegal {
        from: &'static str,
        to: &'static str,
    },

    /// The requested status is not one this service knows. A caller sending
    /// this is out of step with the contract, so it is a different answer from
    /// an illegal pair of known statuses.
    #[error("unknown status `{0}`")]
    UnknownStatus(String),
}

/// The outcome of an accepted move.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransitionApplied {
    pub from: Status,
    pub to: Status,
}

/// Ask the table whether a move is legal, and return the result.
///
/// This is the only place the table is consulted. Callers must not compare
/// statuses themselves; if a rule needs to change it changes here, once.
pub fn transition(from: Status, to: Status) -> Result<TransitionApplied, TransitionError> {
    TRANSITIONS
        .iter()
        .find(|row| row.from == from && row.to == to)
        .map(|_| TransitionApplied { from, to })
        .ok_or(TransitionError::Illegal {
            from: from.as_db_str(),
            to: to.as_db_str(),
        })
}

/// Parse a status from the wire, then ask the table.
///
/// The gRPC adapter uses this so that "unknown status" and "illegal transition"
/// stay distinguishable all the way to the client.
pub fn transition_by_name(from: Status, to: &str) -> Result<TransitionApplied, TransitionError> {
    let to =
        Status::from_db_str(to).ok_or_else(|| TransitionError::UnknownStatus(to.to_owned()))?;
    transition(from, to)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The complete set of legal moves, written out independently of
    /// [`TRANSITIONS`]. If someone adds a row to the table without deciding it
    /// deliberately, this test fails and they have to come here and say so.
    const EXPECTED_LEGAL: [(Status, Status); 4] = [
        (Status::Created, Status::InTransit),
        (Status::Created, Status::Cancelled),
        (Status::InTransit, Status::Delivered),
        (Status::InTransit, Status::Cancelled),
    ];

    #[test]
    fn table_has_exactly_the_decided_rows() {
        let actual: Vec<(Status, Status)> = TRANSITIONS.iter().map(|r| (r.from, r.to)).collect();
        assert_eq!(actual, EXPECTED_LEGAL.to_vec());
    }

    #[test]
    fn table_has_no_duplicate_rows() {
        let mut seen = Vec::new();
        for row in TRANSITIONS {
            let pair = (row.from, row.to);
            assert!(!seen.contains(&pair), "duplicate transition row {pair:?}");
            seen.push(pair);
        }
    }

    #[test]
    fn table_has_no_self_transition() {
        for row in TRANSITIONS {
            assert_ne!(
                row.from, row.to,
                "a status must not transition to itself: re-applying a status is a no-op, not a move"
            );
        }
    }

    #[test]
    fn every_legal_transition_is_accepted() {
        for (from, to) in EXPECTED_LEGAL {
            assert_eq!(
                transition(from, to),
                Ok(TransitionApplied { from, to }),
                "{from:?} -> {to:?} must be legal"
            );
        }
    }

    #[test]
    fn every_other_pair_is_rejected() {
        // Four statuses give sixteen ordered pairs: four self-moves and four
        // legal moves, so twelve must be refused. Enumerating the complement,
        // rather than listing a few examples, is what makes this cover the
        // whole table.
        let mut refused = 0;
        for from in Status::ALL {
            for to in Status::ALL {
                let expected = EXPECTED_LEGAL.contains(&(from, to));
                let result = transition(from, to);
                assert_eq!(
                    result.is_ok(),
                    expected,
                    "{from:?} -> {to:?} expected legal={expected}, got {result:?}"
                );
                if !expected {
                    refused += 1;
                }
            }
        }
        assert_eq!(refused, 12, "4 self-moves plus 8 illegal moves");
    }

    #[test]
    fn representative_illegal_transitions_are_typed_not_panicked() {
        // A terminal status cannot move. This is the case the REST edge reports
        // as 409, so it must be a value, never a panic.
        for from in [Status::Delivered, Status::Cancelled] {
            for to in Status::ALL {
                assert!(
                    matches!(transition(from, to), Err(TransitionError::Illegal { .. })),
                    "{from:?} -> {to:?} must be refused with a typed error"
                );
            }
        }

        // Skipping the tracking timeline.
        assert_eq!(
            transition(Status::Created, Status::Delivered),
            Err(TransitionError::Illegal {
                from: "created",
                to: "delivered",
            })
        );

        // Going backwards is not a move the table knows.
        assert_eq!(
            transition(Status::InTransit, Status::Created),
            Err(TransitionError::Illegal {
                from: "in_transit",
                to: "created",
            })
        );
        assert_eq!(
            transition(Status::Delivered, Status::InTransit),
            Err(TransitionError::Illegal {
                from: "delivered",
                to: "in_transit",
            })
        );
    }

    #[test]
    fn illegal_error_message_names_both_statuses() {
        let message = TransitionError::Illegal {
            from: Status::Delivered.as_db_str(),
            to: Status::Created.as_db_str(),
        }
        .to_string();
        assert!(message.contains("delivered"), "{message}");
        assert!(message.contains("created"), "{message}");
    }

    #[test]
    fn unknown_status_is_distinct_from_illegal() {
        assert_eq!(
            transition_by_name(Status::Created, "teleported"),
            Err(TransitionError::UnknownStatus("teleported".to_owned()))
        );
        assert_eq!(
            transition_by_name(Status::Created, "in_transit"),
            Ok(TransitionApplied {
                from: Status::Created,
                to: Status::InTransit,
            })
        );
    }

    #[test]
    fn status_wire_spelling_round_trips() {
        for status in Status::ALL {
            assert_eq!(Status::from_db_str(status.as_db_str()), Some(status));
        }
    }

    #[test]
    fn unknown_wire_spelling_is_rejected() {
        for value in ["", "Created", "in transit", "in-transit", "IN_TRANSIT"] {
            assert_eq!(Status::from_db_str(value), None, "{value:?}");
        }
    }

    #[test]
    fn terminal_statuses_match_the_table() {
        assert!(Status::Delivered.is_terminal());
        assert!(Status::Cancelled.is_terminal());
        assert!(!Status::Created.is_terminal());
        assert!(!Status::InTransit.is_terminal());
    }
}
