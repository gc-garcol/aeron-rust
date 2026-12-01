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

/// Max multicast flow control (`MaxMulticastFlowControl`): paced by the fastest receiver.
#[derive(Debug, Default, Clone)]
pub struct MaxMulticastFlowControl;

impl FlowControl for MaxMulticastFlowControl {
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

/// A receiver tracked by min/tagged flow control.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TrackedReceiver {
    pub receiver_id: i64,
    pub last_position_plus_window: i64,
    pub time_of_last_status_message_ns: i64,
}

/// Min multicast flow control (`MinMulticastFlowControl`), and tagged flow control
/// (`TaggedMulticastFlowControl`) when a group tag is set: paced by the slowest tracked
/// receiver once `group_min_size` receivers are present; receivers that stop sending status
/// messages for `receiver_timeout_ns` are dropped (Req 12.3, 12.4).
#[derive(Debug, Clone)]
pub struct MinMulticastFlowControl {
    receivers: Vec<TrackedReceiver>,
    group_tag: Option<i64>,
    group_min_size: usize,
    receiver_timeout_ns: i64,
}

impl MinMulticastFlowControl {
    /// Min flow control over all receivers.
    pub fn min(group_min_size: usize, receiver_timeout_ns: i64) -> Self {
        Self {
            receivers: Vec::new(),
            group_tag: None,
            group_min_size,
            receiver_timeout_ns,
        }
    }

    /// Tagged flow control: only receivers whose SM carries `group_tag` are tracked.
    pub fn tagged(group_tag: i64, group_min_size: usize, receiver_timeout_ns: i64) -> Self {
        Self {
            group_tag: Some(group_tag),
            ..Self::min(group_min_size, receiver_timeout_ns)
        }
    }

    /// Currently tracked receivers.
    pub fn receivers(&self) -> &[TrackedReceiver] {
        &self.receivers
    }

    fn limit(&self, sender_limit: i64) -> i64 {
        if self.receivers.is_empty() || self.receivers.len() < self.group_min_size {
            sender_limit
        } else {
            self.receivers
                .iter()
                .map(|r| r.last_position_plus_window)
                .min()
                .unwrap_or(sender_limit)
        }
    }
}

impl FlowControl for MinMulticastFlowControl {
    fn on_status_message(
        &mut self,
        sm: &StatusMessageView<'_>,
        _receiver: SocketAddr,
        sender_limit: i64,
        initial_term_id: i32,
        position_bits_to_shift: u32,
        now_ns: i64,
    ) -> i64 {
        let matches_tag = match self.group_tag {
            None => true,
            Some(tag) => sm.group_tag() == Some(tag),
        };
        if matches_tag {
            let position_plus_window =
                status_message_limit(sm, initial_term_id, position_bits_to_shift);
            let receiver_id = sm.receiver_id();
            match self
                .receivers
                .iter_mut()
                .find(|r| r.receiver_id == receiver_id)
            {
                Some(r) => {
                    r.last_position_plus_window = position_plus_window;
                    r.time_of_last_status_message_ns = now_ns;
                }
                None => self.receivers.push(TrackedReceiver {
                    receiver_id,
                    last_position_plus_window: position_plus_window,
                    time_of_last_status_message_ns: now_ns,
                }),
            }
        }
        self.limit(sender_limit)
    }

    fn on_idle(&mut self, now_ns: i64, sender_limit: i64, _: i64, _: bool) -> i64 {
        let timeout = self.receiver_timeout_ns;
        self.receivers
            .retain(|r| now_ns - r.time_of_last_status_message_ns <= timeout);
        self.limit(sender_limit)
    }

    fn has_required_receivers(&self) -> bool {
        self.receivers.len() >= self.group_min_size
    }
}

/// Parsed `fc` parameter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FlowControlSpec {
    Unicast,
    Max,
    Min {
        group_min_size: Option<usize>,
        receiver_timeout_ns: Option<i64>,
    },
    Tagged {
        group_tag: Option<i64>,
        group_min_size: Option<usize>,
        receiver_timeout_ns: Option<i64>,
    },
}

impl FlowControlSpec {
    /// Parses `max`, `min[,g:/N][,t:T]` or `tagged[,g:TAG[/N]][,t:T]`.
    pub fn parse(value: &str) -> Result<Self, String> {
        let mut parts = value.split(',');
        let name = parts.next().unwrap_or("").trim();
        let mut group_tag = None;
        let mut group_min_size = None;
        let mut receiver_timeout_ns = None;
        for option in parts {
            let option = option.trim();
            if let Some(t) = option.strip_prefix("t:") {
                receiver_timeout_ns =
                    Some(crate::config::parse_duration_ns("fc", t).map_err(|e| e.to_string())?);
            } else if let Some(g) = option.strip_prefix("g:") {
                let (tag, size) = match g.split_once('/') {
                    Some((tag, size)) => (tag, Some(size)),
                    None => (g, None),
                };
                if !tag.is_empty() {
                    group_tag = Some(
                        tag.parse::<i64>()
                            .map_err(|_| format!("invalid group tag in fc={value}"))?,
                    );
                }
                if let Some(size) = size {
                    group_min_size = Some(
                        size.parse::<usize>()
                            .map_err(|_| format!("invalid group min size in fc={value}"))?,
                    );
                }
            } else {
                return Err(format!(
                    "unknown flow control option '{option}' in fc={value}"
                ));
            }
        }
        match name {
            "max" => Ok(Self::Max),
            "min" => {
                if group_tag.is_some() {
                    return Err(format!(
                        "group tag not allowed for min flow control: fc={value}"
                    ));
                }
                Ok(Self::Min {
                    group_min_size,
                    receiver_timeout_ns,
                })
            }
            "tagged" => Ok(Self::Tagged {
                group_tag,
                group_min_size,
                receiver_timeout_ns,
            }),
            other => Err(format!(
                "unknown flow control strategy '{other}': fc={value}"
            )),
        }
    }

    /// Maps a configured strategy class name (`aeron.*.flow.control.strategy`).
    pub fn from_class_name(name: &str) -> Result<Self, String> {
        match name.rsplit('.').next().unwrap_or(name) {
            "UnicastFlowControl" => Ok(Self::Unicast),
            "MaxMulticastFlowControl" => Ok(Self::Max),
            "MinMulticastFlowControl" => Ok(Self::Min {
                group_min_size: None,
                receiver_timeout_ns: None,
            }),
            "TaggedMulticastFlowControl" => Ok(Self::Tagged {
                group_tag: None,
                group_min_size: None,
                receiver_timeout_ns: None,
            }),
            other => Err(format!("unknown flow control strategy class {other}")),
        }
    }

    /// Builds the strategy, filling unset options from the driver configuration.
    pub fn build(&self, config: &crate::config::DriverConfig) -> Box<dyn FlowControl> {
        let min_size =
            |s: &Option<usize>| s.unwrap_or(config.flow_control_group_min_size.max(0) as usize);
        let timeout = |t: &Option<i64>| t.unwrap_or(config.flow_control_receiver_timeout_ns);
        match self {
            Self::Unicast => Box::new(UnicastFlowControl),
            Self::Max => Box::new(MaxMulticastFlowControl),
            Self::Min {
                group_min_size,
                receiver_timeout_ns,
            } => Box::new(MinMulticastFlowControl::min(
                min_size(group_min_size),
                timeout(receiver_timeout_ns),
            )),
            Self::Tagged {
                group_tag,
                group_min_size,
                receiver_timeout_ns,
            } => Box::new(MinMulticastFlowControl::tagged(
                group_tag.unwrap_or(config.flow_control_group_tag),
                min_size(group_min_size),
                timeout(receiver_timeout_ns),
            )),
        }
    }
}

/// Selects the flow control for a publication channel (Req 12.1): the `fc` parameter when
/// present, otherwise the configured unicast or multicast default.
pub fn for_channel(
    channel: &crate::udp_channel::UdpChannel,
    config: &crate::config::DriverConfig,
) -> Result<Box<dyn FlowControl>, String> {
    let spec = match channel.uri().get(aeron_protocol::uri::param::FLOW_CONTROL) {
        Some(fc) => FlowControlSpec::parse(fc)?,
        None if channel.is_multicast() || channel.is_multi_destination() => {
            FlowControlSpec::from_class_name(&config.multicast_flow_control_strategy)?
        }
        None => FlowControlSpec::from_class_name(&config.unicast_flow_control_strategy)?,
    };
    Ok(spec.build(config))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::{write_status_message, SM_WITH_GROUP_TAG_LENGTH};

    const INITIAL_TERM_ID: i32 = 7;
    const BITS: u32 = 16; // 64 KiB terms

    fn sm(receiver_id: i64, offset: i32, window: i32, tag: Option<i64>) -> Vec<u8> {
        let mut b = [0u8; SM_WITH_GROUP_TAG_LENGTH];
        let n = write_status_message(
            &mut b,
            0,
            1,
            2,
            INITIAL_TERM_ID,
            offset,
            window,
            receiver_id,
            tag,
        );
        b[..n].to_vec()
    }

    fn addr() -> SocketAddr {
        "127.0.0.1:1".parse().unwrap()
    }

    fn on_sm(fc: &mut dyn FlowControl, bytes: &[u8], limit: i64, now: i64) -> i64 {
        fc.on_status_message(
            &StatusMessageView(bytes),
            addr(),
            limit,
            INITIAL_TERM_ID,
            BITS,
            now,
        )
    }

    #[test]
    fn unicast_and_max_never_decrease() {
        let mut fc = UnicastFlowControl;
        assert_eq!(on_sm(&mut fc, &sm(1, 1024, 4096, None), 0, 0), 5120);
        assert_eq!(on_sm(&mut fc, &sm(1, 0, 1024, None), 5120, 0), 5120);
        let mut fc = MaxMulticastFlowControl;
        assert_eq!(on_sm(&mut fc, &sm(1, 0, 1024, None), 0, 0), 1024);
        assert_eq!(on_sm(&mut fc, &sm(2, 4096, 1024, None), 1024, 0), 5120);
    }

    #[test]
    fn min_waits_for_group_and_follows_slowest() {
        let mut fc = MinMulticastFlowControl::min(2, 1_000);
        assert_eq!(on_sm(&mut fc, &sm(1, 4096, 1024, None), 0, 0), 0);
        assert!(!fc.has_required_receivers());
        assert_eq!(on_sm(&mut fc, &sm(2, 1024, 1024, None), 0, 0), 2048);
        assert!(fc.has_required_receivers());
        assert_eq!(on_sm(&mut fc, &sm(2, 8192, 1024, None), 2048, 10), 5120);
        // Receiver 1 times out (Req 12.4): below the group size the limit holds.
        assert_eq!(on_sm(&mut fc, &sm(2, 9216, 1024, None), 5120, 1_500), 5120);
        assert_eq!(fc.on_idle(1_500, 5120, 0, false), 5120);
        assert_eq!(fc.receivers().len(), 1);
        let mut single = MinMulticastFlowControl::min(0, 1_000);
        on_sm(&mut single, &sm(1, 0, 1024, None), 0, 0);
        on_sm(&mut single, &sm(2, 4096, 1024, None), 0, 0);
        assert_eq!(single.on_idle(500, 0, 0, false), 1024);
        on_sm(&mut single, &sm(2, 4096, 1024, None), 0, 900);
        assert_eq!(single.on_idle(1_200, 1024, 0, false), 5120);
    }

    #[test]
    fn tagged_only_tracks_matching_receivers() {
        let mut fc = MinMulticastFlowControl::tagged(99, 1, 1_000);
        assert_eq!(on_sm(&mut fc, &sm(1, 0, 1024, None), 0, 0), 0);
        assert_eq!(on_sm(&mut fc, &sm(2, 0, 1024, Some(5)), 0, 0), 0);
        assert_eq!(on_sm(&mut fc, &sm(3, 2048, 1024, Some(99)), 0, 0), 3072);
        assert_eq!(fc.receivers().len(), 1);
    }

    #[test]
    fn parses_fc_values() {
        assert_eq!(FlowControlSpec::parse("max"), Ok(FlowControlSpec::Max));
        assert_eq!(
            FlowControlSpec::parse("min,g:/3,t:2s"),
            Ok(FlowControlSpec::Min {
                group_min_size: Some(3),
                receiver_timeout_ns: Some(2_000_000_000)
            })
        );
        assert_eq!(
            FlowControlSpec::parse("tagged,g:123/2"),
            Ok(FlowControlSpec::Tagged {
                group_tag: Some(123),
                group_min_size: Some(2),
                receiver_timeout_ns: None
            })
        );
        assert!(FlowControlSpec::parse("fast").is_err());
        assert!(FlowControlSpec::parse("min,x:1").is_err());
        assert!(FlowControlSpec::parse("min,g:5").is_err());

        let config = crate::config::DriverConfig::default();
        let channel = |c: &str| crate::udp_channel::UdpChannel::parse(c).unwrap();
        let mut fc = for_channel(
            &channel("aeron:udp?endpoint=224.0.1.1:40456|fc=min,g:/2"),
            &config,
        )
        .unwrap();
        on_sm(fc.as_mut(), &sm(1, 0, 1024, None), 0, 0);
        assert!(!fc.has_required_receivers());
        assert!(
            for_channel(&channel("aeron:udp?endpoint=127.0.0.1:40456"), &config)
                .unwrap()
                .has_required_receivers()
        );
        assert!(for_channel(
            &channel("aeron:udp?endpoint=127.0.0.1:40456|fc=bogus"),
            &config
        )
        .is_err());
    }
}
