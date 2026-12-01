//! Driver system counters (Req 4.5): ids, labels and type id as upstream
//! `io.aeron.driver.status.SystemCounterDescriptor` at 1.53.0.

use aeron_agrona::{AtomicCounter, CountersError, CountersManager, EpochClock};
use aeron_protocol::command::CONTROL_PROTOCOL_SEMANTIC_VERSION;
use aeron_protocol::counter_types::DRIVER_SYSTEM_COUNTER_TYPE_ID;

/// Upstream reference version reported in version-bearing labels.
pub const REFERENCE_VERSION: &str = "1.53.0";
/// Identifies this implementation in place of the upstream git commit.
pub const IMPLEMENTATION_COMMIT: &str = concat!("aeron-rust-", env!("CARGO_PKG_VERSION"));

/// A system counter: its fixed id (also the counter id) and label.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SystemCounterDescriptor {
    pub id: i32,
    pub name: &'static str,
    pub label: &'static str,
}

macro_rules! descriptors {
    ($($name:ident = $id:literal, $label:literal;)*) => {
        $(
            #[allow(missing_docs)]
            pub const $name: SystemCounterDescriptor =
                SystemCounterDescriptor { id: $id, name: stringify!($name), label: $label };
        )*
        /// All system counters in id order.
        pub const ALL: &[SystemCounterDescriptor] = &[$($name),*];
    };
}

descriptors! {
    BYTES_SENT = 0, "Bytes sent";
    BYTES_RECEIVED = 1, "Bytes received";
    RECEIVER_PROXY_FAILS = 2, "Failed offers to ReceiverProxy";
    SENDER_PROXY_FAILS = 3, "Failed offers to SenderProxy";
    CONDUCTOR_PROXY_FAILS = 4, "Failed offers to DriverConductorProxy";
    NAK_MESSAGES_SENT = 5, "NAKs sent";
    NAK_MESSAGES_RECEIVED = 6, "NAKs received";
    STATUS_MESSAGES_SENT = 7, "Status Messages sent";
    STATUS_MESSAGES_RECEIVED = 8, "Status Messages received";
    HEARTBEATS_SENT = 9, "Heartbeats sent";
    HEARTBEATS_RECEIVED = 10, "Heartbeats received";
    RETRANSMITS_SENT = 11, "Retransmits sent";
    FLOW_CONTROL_UNDER_RUNS = 12, "Flow control under runs";
    FLOW_CONTROL_OVER_RUNS = 13, "Flow control over runs";
    INVALID_PACKETS = 14, "Invalid packets";
    ERRORS = 15, "Errors";
    SHORT_SENDS = 16, "Short sends";
    FREE_FAILS = 17, "Failed attempts to free log buffers";
    SENDER_FLOW_CONTROL_LIMITS = 18, "Sender flow control limits, i.e. back-pressure events";
    UNBLOCKED_PUBLICATIONS = 19, "Unblocked Publications";
    UNBLOCKED_COMMANDS = 20, "Unblocked Control Commands";
    POSSIBLE_TTL_ASYMMETRY = 21, "Possible TTL Asymmetry";
    CONTROLLABLE_IDLE_STRATEGY = 22, "ControllableIdleStrategy status";
    LOSS_GAP_FILLS = 23, "Loss gap fills";
    CLIENT_TIMEOUTS = 24, "Client liveness timeouts";
    RESOLUTION_CHANGES = 25, "Resolution changes";
    CONDUCTOR_MAX_CYCLE_TIME = 26, "Conductor max cycle time doing its work in ns";
    CONDUCTOR_CYCLE_TIME_THRESHOLD_EXCEEDED = 27, "Conductor work cycle exceeded threshold count";
    SENDER_MAX_CYCLE_TIME = 28, "Sender max cycle time doing its work in ns";
    SENDER_CYCLE_TIME_THRESHOLD_EXCEEDED = 29, "Sender work cycle exceeded threshold count";
    RECEIVER_MAX_CYCLE_TIME = 30, "Receiver max cycle time doing its work in ns";
    RECEIVER_CYCLE_TIME_THRESHOLD_EXCEEDED = 31, "Receiver work cycle exceeded threshold count";
    NAME_RESOLVER_MAX_TIME = 32, "NameResolver max time in ns";
    NAME_RESOLVER_TIME_THRESHOLD_EXCEEDED = 33, "NameResolver exceeded threshold count";
    AERON_VERSION = 34, "Aeron software";
    BYTES_CURRENTLY_MAPPED = 35, "Bytes currently mapped";
    RETRANSMITTED_BYTES = 36, "Retransmitted bytes";
    RETRANSMIT_OVERFLOW = 37, "Retransmit Pool Overflow count";
    ERROR_FRAMES_RECEIVED = 38, "Error Frames received";
    ERROR_FRAMES_SENT = 39, "Error Frames sent";
    PUBLICATIONS_REVOKED = 40, "Publications Revoked";
    PUBLICATION_IMAGES_REVOKED = 41, "Publication Images Revoked";
    IMAGES_REJECTED = 42, "Images rejected";
    CONTROL_PROTOCOL_VERSION = 43, "Control protocol version";
    STATUS_MESSAGES_REJECTED = 44, "Status Messages rejected";
    NATIVE_RESOURCE_AGENT_PROXY_FAILS = 45, "Failed offers to NativeResourceAgentProxy";
}

impl SystemCounterDescriptor {
    /// Label as written to the counters file. The `ERRORS` and `AERON_VERSION` labels carry
    /// a version suffix, as upstream.
    pub fn full_label(&self) -> String {
        if self.id == ERRORS.id || self.id == AERON_VERSION.id {
            format!(
                "{}: version={REFERENCE_VERSION} commit={IMPLEMENTATION_COMMIT}",
                self.label
            )
        } else {
            self.label.to_string()
        }
    }
}

/// The allocated system counters, indexed by descriptor id.
#[derive(Debug, Clone)]
pub struct SystemCounters<'a> {
    counters: Vec<AtomicCounter<'a>>,
}

impl<'a> SystemCounters<'a> {
    /// Allocates every system counter. They must be the first counters allocated so that
    /// counter ids equal descriptor ids, as upstream asserts.
    pub fn allocate<C: EpochClock>(
        manager: &mut CountersManager<'a, C>,
    ) -> Result<Self, CountersError> {
        let mut counters = Vec::with_capacity(ALL.len());
        for descriptor in ALL {
            let id = manager.allocate_with_key(
                DRIVER_SYSTEM_COUNTER_TYPE_ID,
                &descriptor.id.to_le_bytes(),
                &descriptor.full_label(),
            )?;
            if id != descriptor.id {
                return Err(CountersError::InvalidCounterId {
                    counter_id: id,
                    max_counter_id: descriptor.id,
                });
            }
            counters.push(aeron_agrona::AtomicCounter::new(
                manager.reader().values_buffer(),
                id,
            )?);
        }
        let system = Self { counters };
        system
            .get(CONTROL_PROTOCOL_VERSION)
            .set_ordered(CONTROL_PROTOCOL_SEMANTIC_VERSION as i64);
        Ok(system)
    }

    /// Counter for a descriptor.
    pub fn get(&self, descriptor: SystemCounterDescriptor) -> AtomicCounter<'a> {
        self.counters[descriptor.id as usize]
    }
}
