//! Sender flow control (`io.aeron.driver.FlowControl` at 1.53.0), Req 12.1-12.4, 12.6.

use std::net::SocketAddr;

use aeron_protocol::logbuffer::compute_position;

use crate::wire::StatusMessageView;

/// Computes the sender limit from status messages.
pub trait FlowControl: Send + std::fmt::Debug {
    /// Updates the sender limit for a status message from `receiver`.
    #[allow(clippy::too_many_arguments)]
    fn on_status_message(
        &mut self,
        sm: &StatusMessageView<'_>,
        receiver: SocketAddr,
        sender_limit: i64,
        initial_term_id: i32,
        position_bits_to_shift: u32,
        now_ns: i64,
    ) -> i64;

    /// Periodic check while idle (receiver timeouts); returns the sender limit.
    fn on_idle(
        &mut self,
        now_ns: i64,
        sender_limit: i64,
        sender_position: i64,
        is_end_of_stream: bool,
    ) -> i64;

    /// `true` when enough receivers are connected for the publication to count as connected.
    fn has_required_receivers(&self) -> bool {
        true
    }
}

/// Position + window of a status message.
pub fn status_message_limit(
    sm: &StatusMessageView<'_>,
    initial_term_id: i32,
    position_bits_to_shift: u32,
) -> i64 {
    compute_position(
        sm.consumption_term_id(),
        sm.consumption_term_offset(),
        position_bits_to_shift,
        initial_term_id,
    ) + sm.receiver_window() as i64
}

/// Unicast flow control (`UnicastFlowControl`): the limit only grows.
#[derive(Debug, Default, Clone)]
pub struct UnicastFlowControl;

impl FlowControl for UnicastFlowControl {
    fn on_status_message(
        &mut self,
        sm: &StatusMessageView<'_>,
        _receiver: SocketAddr,
        sender_limit: i64,
        initial_term_id: i32,
        position_bits_to_shift: u32,
        _now_ns: i64,
    ) -> i64 {
        sender_limit.max(status_message_limit(
            sm,
            initial_term_id,
            position_bits_to_shift,
        ))
    }

    fn on_idle(&mut self, _now_ns: i64, sender_limit: i64, _: i64, _: bool) -> i64 {
        sender_limit
    }
}
