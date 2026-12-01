//! NAK-driven retransmission (`io.aeron.driver.RetransmitHandler` at 1.53.0), Req 13.2.

/// A scheduled resend of `[term_offset, term_offset + length)` in `term_id`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetransmitAction {
    pub term_id: i32,
    pub term_offset: i32,
    pub length: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ActionState {
    /// Waiting for the retransmit delay.
    Delayed { deadline_ns: i64 },
    /// Resent; duplicate NAKs are ignored until the linger expires.
    Lingering { deadline_ns: i64 },
}

#[derive(Debug, Clone, Copy)]
struct Active {
    action: RetransmitAction,
    state: ActionState,
}

/// Result of [`RetransmitHandler::on_nak`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NakOutcome {
    /// Resend now (zero delay); the action then lingers.
    ResendNow(RetransmitAction),
    /// Scheduled after the retransmit delay.
    Delayed,
    /// Duplicate of an active retransmit (delayed or lingering): ignored.
    Duplicate,
    /// Too many concurrent retransmits.
    Overflow,
    /// Offset or length outside the term.
    Invalid,
}

/// Tracks active retransmits per `(term_id, term_offset)`.
#[derive(Debug)]
pub struct RetransmitHandler {
    active: Vec<Active>,
    max_retransmits: usize,
    delay_ns: i64,
    linger_ns: i64,
}

impl RetransmitHandler {
    pub fn new(delay_ns: i64, linger_ns: i64, max_retransmits: usize) -> Self {
        Self {
            active: Vec::with_capacity(max_retransmits.max(1)),
            max_retransmits: max_retransmits.max(1),
            delay_ns,
            linger_ns,
        }
    }

    /// Number of active (delayed or lingering) retransmits.
    pub fn active_count(&self) -> usize {
        self.active.len()
    }

    /// Handles a NAK (`RetransmitHandler.onNak`).
    pub fn on_nak(
        &mut self,
        term_id: i32,
        term_offset: i32,
        length: i32,
        term_length: usize,
        max_retransmission_length: usize,
        now_ns: i64,
    ) -> NakOutcome {
        if term_offset < 0 || term_offset as usize >= term_length || length <= 0 {
            return NakOutcome::Invalid;
        }
        if self
            .active
            .iter()
            .any(|a| a.action.term_id == term_id && a.action.term_offset == term_offset)
        {
            return NakOutcome::Duplicate;
        }
        if self.active.len() >= self.max_retransmits {
            return NakOutcome::Overflow;
        }
        let length = (length as usize)
            .min(term_length - term_offset as usize)
            .min(max_retransmission_length) as i32;
        let action = RetransmitAction {
            term_id,
            term_offset,
            length,
        };
        if self.delay_ns == 0 {
            self.active.push(Active {
                action,
                state: ActionState::Lingering {
                    deadline_ns: now_ns + self.linger_ns,
                },
            });
            NakOutcome::ResendNow(action)
        } else {
            self.active.push(Active {
                action,
                state: ActionState::Delayed {
                    deadline_ns: now_ns + self.delay_ns,
                },
            });
            NakOutcome::Delayed
        }
    }

    /// Expires timers (`processTimeouts`): delayed actions that are due are appended to `due`
    /// and start lingering; expired lingers are removed.
    pub fn process_timeouts(&mut self, now_ns: i64, due: &mut Vec<RetransmitAction>) {
        let linger_ns = self.linger_ns;
        self.active.retain_mut(|a| match a.state {
            ActionState::Delayed { deadline_ns } if now_ns - deadline_ns >= 0 => {
                due.push(a.action);
                a.state = ActionState::Lingering {
                    deadline_ns: now_ns + linger_ns,
                };
                true
            }
            ActionState::Lingering { deadline_ns } => now_ns - deadline_ns < 0,
            ActionState::Delayed { .. } => true,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn immediate_resend_then_linger_suppresses_duplicates() {
        let mut h = RetransmitHandler::new(0, 10, 2);
        let a = h.on_nak(1, 0, 100, 65536, 4096, 0);
        assert_eq!(
            a,
            NakOutcome::ResendNow(RetransmitAction {
                term_id: 1,
                term_offset: 0,
                length: 100
            })
        );
        assert_eq!(h.on_nak(1, 0, 100, 65536, 4096, 5), NakOutcome::Duplicate);
        let mut due = Vec::new();
        h.process_timeouts(10, &mut due);
        assert!(due.is_empty());
        assert_eq!(h.active_count(), 0);
        assert!(matches!(
            h.on_nak(1, 0, 100, 65536, 4096, 11),
            NakOutcome::ResendNow(_)
        ));
    }

    #[test]
    fn delayed_resend_overflow_and_invalid() {
        let mut h = RetransmitHandler::new(5, 10, 1);
        assert_eq!(
            h.on_nak(1, 64, 1 << 20, 65536, 4096, 0),
            NakOutcome::Delayed
        );
        assert_eq!(h.on_nak(1, 128, 64, 65536, 4096, 0), NakOutcome::Overflow);
        assert_eq!(h.on_nak(1, 70000, 64, 65536, 4096, 0), NakOutcome::Invalid);
        let mut due = Vec::new();
        h.process_timeouts(4, &mut due);
        assert!(due.is_empty());
        h.process_timeouts(5, &mut due);
        assert_eq!(
            due,
            vec![RetransmitAction {
                term_id: 1,
                term_offset: 64,
                length: 4096
            }]
        );
        assert_eq!(h.on_nak(1, 64, 64, 65536, 4096, 6), NakOutcome::Duplicate);
    }
}
