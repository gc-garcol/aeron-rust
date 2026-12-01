//! UDP channel parsing and socket transports (`io.aeron.driver.media.UdpChannel` and
//! `UdpChannelTransport` at 1.53.0), Req 10.3.
//!
//! Address roles follow upstream:
//! - unicast: the sender binds `interface` (or the wildcard) and sends to `endpoint`; the
//!   receiver binds `endpoint` and answers control frames to the source address;
//! - multicast: the data group is `endpoint` (odd last octet) and the control group is the
//!   next address; the sender joins the control group and sends to the data group, the
//!   receiver joins the data group and sends control frames to the control group;
//! - explicit control (MDC): the sender binds `control`, receivers bind `endpoint` (or the
//!   wildcard) and send status messages to `control`.

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs, UdpSocket};

use socket2::{Domain, Protocol, SockAddr, Socket, Type};

use aeron_protocol::uri::{control_mode, param};
use aeron_protocol::ChannelUri;

use crate::config::{parse_size, DriverConfig};

/// Errors parsing or opening a UDP channel.
#[derive(Debug, thiserror::Error)]
pub enum UdpChannelError {
    /// The channel is not a valid UDP channel.
    #[error("invalid UDP channel: {0}")]
    Invalid(String),
    /// A socket operation failed.
    #[error("{context}: {source}")]
    Io {
        context: String,
        #[source]
        source: io::Error,
    },
}

fn invalid(message: impl Into<String>) -> UdpChannelError {
    UdpChannelError::Invalid(message.into())
}

/// `control-mode` of a channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlMode {
    /// No control mode given.
    None,
    /// Dynamic MDC: receivers register themselves with status messages (Req 10.4).
    Dynamic,
    /// Manual MDC: destinations are added with commands (Req 10.5).
    Manual,
    /// Response channel.
    Response,
}

/// An `interface` parameter: `address[:port][/prefixLength]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InterfaceSearchAddress {
    pub address: IpAddr,
    pub port: u16,
    pub prefix_length: u8,
}

impl InterfaceSearchAddress {
    /// Parses `address[:port][/prefixLength]` (IPv6 addresses in brackets when a port is given).
    pub fn parse(value: &str) -> Result<Self, UdpChannelError> {
        let (addr_part, prefix) = match value.split_once('/') {
            Some((a, p)) => (
                a,
                Some(
                    p.parse::<u8>()
                        .map_err(|_| invalid(format!("invalid interface prefix: {value}")))?,
                ),
            ),
            None => (value, None),
        };
        let (address, port) = if let Ok(sa) = addr_part.parse::<SocketAddr>() {
            (sa.ip(), sa.port())
        } else if let Ok(ip) = addr_part
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<IpAddr>()
        {
            (ip, 0)
        } else {
            let resolved = resolve(addr_part, 0)?;
            (resolved.ip(), 0)
        };
        let max_prefix = if address.is_ipv4() { 32 } else { 128 };
        let prefix_length = prefix.unwrap_or(max_prefix);
        if prefix_length > max_prefix {
            return Err(invalid(format!("invalid interface prefix: {value}")));
        }
        Ok(Self {
            address,
            port,
            prefix_length,
        })
    }

    /// `true` for a wildcard address (`0.0.0.0` / `::`).
    pub fn is_wildcard(&self) -> bool {
        self.address.is_unspecified()
    }
}

/// Resolves `host:port` (or `[v6]:port`), preferring IPv4 like the JVM default.
pub fn resolve_endpoint(value: &str) -> Result<SocketAddr, UdpChannelError> {
    if let Ok(sa) = value.parse::<SocketAddr>() {
        return Ok(sa);
    }
    let (host, port) = value
        .rsplit_once(':')
        .ok_or_else(|| invalid(format!("endpoint must be host:port: {value}")))?;
    let port: u16 = port
        .parse()
        .map_err(|_| invalid(format!("invalid port in endpoint: {value}")))?;
    resolve(host.trim_start_matches('[').trim_end_matches(']'), port)
}

fn resolve(host: &str, port: u16) -> Result<SocketAddr, UdpChannelError> {
    let addrs: Vec<SocketAddr> = (host, port)
        .to_socket_addrs()
        .map_err(|e| invalid(format!("unresolved host {host}: {e}")))?
        .collect();
    addrs
        .iter()
        .find(|a| a.is_ipv4())
        .or_else(|| addrs.first())
        .copied()
        .ok_or_else(|| invalid(format!("unresolved host {host}")))
}

fn wildcard(like: &SocketAddr, port: u16) -> SocketAddr {
    match like {
        SocketAddr::V4(_) => SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port),
        SocketAddr::V6(_) => SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), port),
    }
}

/// Next address of a multicast data group, i.e. its control group.
fn control_group_of(data: &SocketAddr) -> SocketAddr {
    match data.ip() {
        IpAddr::V4(v4) => {
            let mut octets = v4.octets();
            octets[3] = octets[3].wrapping_add(1);
            SocketAddr::new(IpAddr::V4(Ipv4Addr::from(octets)), data.port())
        }
        IpAddr::V6(v6) => {
            let mut octets = v6.octets();
            octets[15] = octets[15].wrapping_add(1);
            SocketAddr::new(IpAddr::V6(Ipv6Addr::from(octets)), data.port())
        }
    }
}

fn last_octet(ip: &IpAddr) -> u8 {
    match ip {
        IpAddr::V4(v4) => v4.octets()[3],
        IpAddr::V6(v6) => v6.octets()[15],
    }
}

/// Parsed UDP channel.
#[derive(Debug, Clone)]
pub struct UdpChannel {
    uri: ChannelUri,
    original: String,
    canonical_form: String,
    remote_data: Option<SocketAddr>,
    local_data: SocketAddr,
    remote_control: Option<SocketAddr>,
    local_control: SocketAddr,
    interface: Option<InterfaceSearchAddress>,
    multicast: bool,
    has_explicit_control: bool,
    control_mode: ControlMode,
    ttl: Option<u32>,
    socket_sndbuf: Option<usize>,
    socket_rcvbuf: Option<usize>,
}

impl UdpChannel {
    /// Parses a UDP channel URI.
    pub fn parse(channel: &str) -> Result<Self, UdpChannelError> {
        let uri = ChannelUri::parse(channel).map_err(|e| invalid(format!("{e}")))?;
        Self::from_uri(uri, channel)
    }

    /// Builds a channel from an already parsed URI.
    pub fn from_uri(uri: ChannelUri, original: &str) -> Result<Self, UdpChannelError> {
        if !uri.is_udp() {
            return Err(invalid(format!("UDP channel required: {original}")));
        }
        let control_mode = match uri.get(param::CONTROL_MODE) {
            None => ControlMode::None,
            Some(control_mode::DYNAMIC) => ControlMode::Dynamic,
            Some(control_mode::MANUAL) => ControlMode::Manual,
            Some(control_mode::RESPONSE) => ControlMode::Response,
            Some(other) => return Err(invalid(format!("unknown control-mode={other}"))),
        };
        let endpoint = uri.get(param::ENDPOINT).map(resolve_endpoint).transpose()?;
        let control = uri.get(param::CONTROL).map(resolve_endpoint).transpose()?;
        let interface = uri
            .get(param::INTERFACE)
            .map(InterfaceSearchAddress::parse)
            .transpose()?;
        if endpoint.is_none() && control.is_none() && control_mode != ControlMode::Manual {
            return Err(invalid(format!(
                "Aeron URIs for UDP must specify an endpoint or control address: {original}"
            )));
        }
        if control_mode == ControlMode::Dynamic && control.is_none() {
            return Err(invalid(format!(
                "explicit control expected with dynamic control mode: {original}"
            )));
        }
        let ttl = uri
            .get(param::TTL)
            .map(|v| {
                v.trim()
                    .parse::<u32>()
                    .ok()
                    .filter(|t| *t <= 255)
                    .ok_or_else(|| invalid(format!("invalid ttl={v}")))
            })
            .transpose()?;
        let buffer = |key: &str| -> Result<Option<usize>, UdpChannelError> {
            uri.get(key)
                .map(|v| {
                    parse_size(key, v)
                        .map(|n| n as usize)
                        .map_err(|e| invalid(e.to_string()))
                })
                .transpose()
        };
        let socket_sndbuf = buffer(param::SOCKET_SNDBUF)?;
        let socket_rcvbuf = buffer(param::SOCKET_RCVBUF)?;

        let multicast = endpoint.is_some_and(|e| e.ip().is_multicast());
        let interface_addr = |like: &SocketAddr| -> SocketAddr {
            match interface {
                Some(i) if !i.is_wildcard() || i.port != 0 => SocketAddr::new(i.address, i.port),
                _ => wildcard(like, 0),
            }
        };

        let (remote_data, local_data, remote_control, local_control) = if multicast {
            let data = endpoint.expect("multicast implies endpoint");
            if last_octet(&data.ip()) & 1 == 0 {
                return Err(invalid(format!(
                    "multicast data address must be odd: {original}"
                )));
            }
            let control_group = control_group_of(&data);
            (
                Some(data),
                wildcard(&data, data.port()),
                Some(control_group),
                wildcard(&data, data.port()),
            )
        } else if let Some(control) = control {
            let local_data = match endpoint {
                Some(e) => e,
                None => interface_addr(&control),
            };
            (endpoint, local_data, Some(control), control)
        } else {
            let local = match endpoint {
                Some(e) => interface_addr(&e),
                None => SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0),
            };
            (endpoint, endpoint.unwrap_or(local), endpoint, local)
        };

        let canonical_form = format!(
            "UDP-{}-{}",
            local_control,
            remote_data
                .map(|a| a.to_string())
                .unwrap_or_else(|| local_data.to_string())
        );

        Ok(Self {
            uri,
            original: original.to_string(),
            canonical_form,
            remote_data,
            local_data,
            remote_control,
            local_control,
            interface,
            multicast,
            has_explicit_control: control.is_some(),
            control_mode,
            ttl,
            socket_sndbuf,
            socket_rcvbuf,
        })
    }

    /// The parsed URI.
    pub fn uri(&self) -> &ChannelUri {
        &self.uri
    }

    /// The channel string as given.
    pub fn original(&self) -> &str {
        &self.original
    }

    /// Key identifying channels that share a transport.
    pub fn canonical_form(&self) -> &str {
        &self.canonical_form
    }

    /// `endpoint` (data destination for publications).
    pub fn remote_data(&self) -> Option<SocketAddr> {
        self.remote_data
    }

    /// Address a receiver binds to.
    pub fn local_data(&self) -> SocketAddr {
        self.local_data
    }

    /// Where receivers send control frames when not answering the source address.
    pub fn remote_control(&self) -> Option<SocketAddr> {
        self.remote_control
    }

    /// Address a sender binds to.
    pub fn local_control(&self) -> SocketAddr {
        self.local_control
    }

    /// `interface` parameter.
    pub fn interface(&self) -> Option<InterfaceSearchAddress> {
        self.interface
    }

    /// `true` when `endpoint` is a multicast group.
    pub fn is_multicast(&self) -> bool {
        self.multicast
    }

    /// `true` when `control` is given.
    pub fn has_explicit_control(&self) -> bool {
        self.has_explicit_control
    }

    /// `control-mode`.
    pub fn control_mode(&self) -> ControlMode {
        self.control_mode
    }

    /// `true` for dynamic MDC publications (`control` with `control-mode=dynamic`).
    pub fn is_dynamic_control_mode(&self) -> bool {
        self.control_mode == ControlMode::Dynamic
    }

    /// `true` for manual MDC publications.
    pub fn is_manual_control_mode(&self) -> bool {
        self.control_mode == ControlMode::Manual
    }

    /// `true` for multi-destination publications.
    pub fn is_multi_destination(&self) -> bool {
        self.is_dynamic_control_mode() || self.is_manual_control_mode()
    }

    /// Multicast `ttl`.
    pub fn ttl(&self) -> Option<u32> {
        self.ttl
    }

    /// `so-sndbuf`.
    pub fn socket_sndbuf(&self) -> Option<usize> {
        self.socket_sndbuf
    }

    /// `so-rcvbuf`.
    pub fn socket_rcvbuf(&self) -> Option<usize> {
        self.socket_rcvbuf
    }

    /// Text describing the source of datagrams, as reported in images (`ip:port`).
    pub fn source_identity(addr: &SocketAddr) -> String {
        addr.to_string()
    }
}

/// Socket defaults from the driver configuration.
#[derive(Debug, Clone, Copy)]
pub struct SocketDefaults {
    pub sndbuf: usize,
    pub rcvbuf: usize,
    pub multicast_ttl: u32,
}

impl SocketDefaults {
    pub fn from_config(config: &DriverConfig) -> Self {
        Self {
            sndbuf: config.socket_sndbuf_length,
            rcvbuf: config.socket_rcvbuf_length,
            multicast_ttl: config.socket_multicast_ttl.max(0) as u32,
        }
    }
}

/// Finds the local address of the interface matching `search` (exact address, or the first
/// interface address inside `address/prefix`).
pub fn resolve_interface(search: &InterfaceSearchAddress) -> Result<IpAddr, UdpChannelError> {
    let max_prefix = if search.address.is_ipv4() { 32 } else { 128 };
    if search.is_wildcard() || search.prefix_length == max_prefix {
        return Ok(search.address);
    }
    let addresses = local_interface_addresses().map_err(|source| UdpChannelError::Io {
        context: "failed to list network interfaces".into(),
        source,
    })?;
    addresses
        .into_iter()
        .find(|a| in_subnet(a, &search.address, search.prefix_length))
        .ok_or_else(|| {
            invalid(format!(
                "no interface matches {}/{}",
                search.address, search.prefix_length
            ))
        })
}

fn in_subnet(candidate: &IpAddr, network: &IpAddr, prefix: u8) -> bool {
    match (candidate, network) {
        (IpAddr::V4(c), IpAddr::V4(n)) => {
            let mask = if prefix == 0 {
                0
            } else {
                u32::MAX << (32 - prefix as u32)
            };
            u32::from(*c) & mask == u32::from(*n) & mask
        }
        (IpAddr::V6(c), IpAddr::V6(n)) => {
            let mask = if prefix == 0 {
                0
            } else {
                u128::MAX << (128 - prefix as u32)
            };
            u128::from(*c) & mask == u128::from(*n) & mask
        }
        _ => false,
    }
}

/// Addresses of all local network interfaces (`getifaddrs`).
#[cfg(unix)]
pub fn local_interface_addresses() -> io::Result<Vec<IpAddr>> {
    let mut head: *mut libc::ifaddrs = std::ptr::null_mut();
    // SAFETY: `head` is a valid out-pointer; on success the list is freed below.
    if unsafe { libc::getifaddrs(&mut head) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let mut out = Vec::new();
    let mut cursor = head;
    while !cursor.is_null() {
        // SAFETY: `cursor` is a non-null node of the list returned by `getifaddrs`.
        let entry = unsafe { &*cursor };
        if !entry.ifa_addr.is_null() {
            // SAFETY: `ifa_addr` is non-null and points to a sockaddr whose family is read
            // before casting to the matching concrete type.
            let family = unsafe { (*entry.ifa_addr).sa_family } as i32;
            if family == libc::AF_INET {
                // SAFETY: family is AF_INET so the address is a `sockaddr_in`.
                let sin = unsafe { &*(entry.ifa_addr as *const libc::sockaddr_in) };
                out.push(IpAddr::V4(Ipv4Addr::from(u32::from_be(
                    sin.sin_addr.s_addr,
                ))));
            } else if family == libc::AF_INET6 {
                // SAFETY: family is AF_INET6 so the address is a `sockaddr_in6`.
                let sin6 = unsafe { &*(entry.ifa_addr as *const libc::sockaddr_in6) };
                out.push(IpAddr::V6(Ipv6Addr::from(sin6.sin6_addr.s6_addr)));
            }
        }
        cursor = entry.ifa_next;
    }
    // SAFETY: `head` was returned by a successful `getifaddrs` and is freed exactly once.
    unsafe { libc::freeifaddrs(head) };
    Ok(out)
}

/// Addresses of all local network interfaces (unsupported platform: none).
#[cfg(not(unix))]
pub fn local_interface_addresses() -> io::Result<Vec<IpAddr>> {
    Ok(Vec::new())
}

/// A non-blocking UDP socket opened for a channel.
#[derive(Debug)]
pub struct UdpTransport {
    socket: UdpSocket,
    local_addr: SocketAddr,
    multicast_group: Option<SocketAddr>,
}

fn io_err(context: impl Into<String>) -> impl FnOnce(io::Error) -> UdpChannelError {
    let context = context.into();
    move |source| UdpChannelError::Io { context, source }
}

impl UdpTransport {
    /// Opens the sender side of `channel` (`SendChannelEndpoint.openChannel`).
    pub fn open_send(
        channel: &UdpChannel,
        defaults: &SocketDefaults,
    ) -> Result<Self, UdpChannelError> {
        if channel.is_multicast() {
            let group = channel
                .remote_control()
                .expect("multicast has control group");
            Self::open_multicast(channel, defaults, group)
        } else {
            Self::open_bound(channel, defaults, channel.local_control())
        }
    }

    /// Opens the receiver side of `channel` (`ReceiveChannelEndpoint.openChannel`).
    pub fn open_receive(
        channel: &UdpChannel,
        defaults: &SocketDefaults,
    ) -> Result<Self, UdpChannelError> {
        if channel.is_multicast() {
            let group = channel.remote_data().expect("multicast has data group");
            Self::open_multicast(channel, defaults, group)
        } else {
            Self::open_bound(channel, defaults, channel.local_data())
        }
    }

    /// Opens an unconnected socket bound to `bind` (for tests and destinations).
    pub fn bind(bind: SocketAddr) -> Result<Self, UdpChannelError> {
        let socket = new_socket(&bind)?;
        socket
            .bind(&SockAddr::from(bind))
            .map_err(io_err(format!("failed to bind {bind}")))?;
        Self::finish(socket, None)
    }

    fn open_bound(
        channel: &UdpChannel,
        defaults: &SocketDefaults,
        bind: SocketAddr,
    ) -> Result<Self, UdpChannelError> {
        let socket = new_socket(&bind)?;
        apply_buffers(&socket, channel, defaults)?;
        socket
            .bind(&SockAddr::from(bind))
            .map_err(io_err(format!("failed to bind {bind}")))?;
        Self::finish(socket, None)
    }

    fn open_multicast(
        channel: &UdpChannel,
        defaults: &SocketDefaults,
        group: SocketAddr,
    ) -> Result<Self, UdpChannelError> {
        let socket = new_socket(&group)?;
        socket
            .set_reuse_address(true)
            .map_err(io_err("SO_REUSEADDR"))?;
        #[cfg(all(unix, not(target_os = "solaris"), not(target_os = "illumos")))]
        socket
            .set_reuse_port(true)
            .map_err(io_err("SO_REUSEPORT"))?;
        apply_buffers(&socket, channel, defaults)?;
        let bind = wildcard(&group, group.port());
        socket
            .bind(&SockAddr::from(bind))
            .map_err(io_err(format!("failed to bind {bind}")))?;
        let interface = channel
            .interface()
            .map(|i| resolve_interface(&i))
            .transpose()?;
        let ttl = channel.ttl().unwrap_or(defaults.multicast_ttl);
        match group.ip() {
            IpAddr::V4(group_v4) => {
                let iface = match interface {
                    Some(IpAddr::V4(v4)) => v4,
                    Some(IpAddr::V6(_)) => {
                        return Err(invalid("IPv6 interface for IPv4 multicast group"))
                    }
                    None => Ipv4Addr::UNSPECIFIED,
                };
                socket
                    .join_multicast_v4(&group_v4, &iface)
                    .map_err(io_err(format!("failed to join {group_v4} on {iface}")))?;
                socket
                    .set_multicast_if_v4(&iface)
                    .map_err(io_err("IP_MULTICAST_IF"))?;
                if ttl > 0 {
                    socket
                        .set_multicast_ttl_v4(ttl)
                        .map_err(io_err("IP_MULTICAST_TTL"))?;
                }
                socket
                    .set_multicast_loop_v4(true)
                    .map_err(io_err("IP_MULTICAST_LOOP"))?;
            }
            IpAddr::V6(group_v6) => {
                socket
                    .join_multicast_v6(&group_v6, 0)
                    .map_err(io_err(format!("failed to join {group_v6}")))?;
                if ttl > 0 {
                    socket
                        .set_multicast_hops_v6(ttl)
                        .map_err(io_err("IPV6_MULTICAST_HOPS"))?;
                }
                socket
                    .set_multicast_loop_v6(true)
                    .map_err(io_err("IPV6_MULTICAST_LOOP"))?;
            }
        }
        Self::finish(socket, Some(group))
    }

    fn finish(
        socket: Socket,
        multicast_group: Option<SocketAddr>,
    ) -> Result<Self, UdpChannelError> {
        socket
            .set_nonblocking(true)
            .map_err(io_err("failed to set non-blocking"))?;
        let socket: UdpSocket = socket.into();
        let local_addr = socket.local_addr().map_err(io_err("local address"))?;
        Ok(Self {
            socket,
            local_addr,
            multicast_group,
        })
    }

    /// Bound local address.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Joined multicast group, if any.
    pub fn multicast_group(&self) -> Option<SocketAddr> {
        self.multicast_group
    }

    /// Sends one datagram. Returns the bytes sent (0 if the socket would block).
    pub fn send_to(&self, buffer: &[u8], to: SocketAddr) -> io::Result<usize> {
        match self.socket.send_to(buffer, to) {
            Ok(n) => Ok(n),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => Ok(0),
            Err(e) => Err(e),
        }
    }

    /// Receives one datagram if available.
    pub fn recv_from(&self, buffer: &mut [u8]) -> io::Result<Option<(usize, SocketAddr)>> {
        match self.socket.recv_from(buffer) {
            Ok((n, from)) => Ok(Some((n, from))),
            Err(e)
                if e.kind() == io::ErrorKind::WouldBlock
                    || e.kind() == io::ErrorKind::ConnectionRefused
                    || e.kind() == io::ErrorKind::ConnectionReset =>
            {
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    /// Effective `SO_SNDBUF`.
    pub fn socket_sndbuf(&self) -> usize {
        socket2::SockRef::from(&self.socket)
            .send_buffer_size()
            .unwrap_or(0)
    }

    /// Effective `SO_RCVBUF`.
    pub fn socket_rcvbuf(&self) -> usize {
        socket2::SockRef::from(&self.socket)
            .recv_buffer_size()
            .unwrap_or(0)
    }
}

fn new_socket(like: &SocketAddr) -> Result<Socket, UdpChannelError> {
    let domain = if like.is_ipv4() {
        Domain::IPV4
    } else {
        Domain::IPV6
    };
    Socket::new(domain, Type::DGRAM, Some(Protocol::UDP))
        .map_err(io_err("failed to create UDP socket"))
}

fn apply_buffers(
    socket: &Socket,
    channel: &UdpChannel,
    defaults: &SocketDefaults,
) -> Result<(), UdpChannelError> {
    let sndbuf = channel.socket_sndbuf().unwrap_or(defaults.sndbuf);
    if sndbuf > 0 {
        socket
            .set_send_buffer_size(sndbuf)
            .map_err(io_err(format!("failed to set SO_SNDBUF={sndbuf}")))?;
    }
    let rcvbuf = channel.socket_rcvbuf().unwrap_or(defaults.rcvbuf);
    if rcvbuf > 0 {
        socket
            .set_recv_buffer_size(rcvbuf)
            .map_err(io_err(format!("failed to set SO_RCVBUF={rcvbuf}")))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn defaults() -> SocketDefaults {
        SocketDefaults {
            sndbuf: 0,
            rcvbuf: 128 * 1024,
            multicast_ttl: 0,
        }
    }

    #[test]
    fn parses_unicast() {
        let c = UdpChannel::parse("aeron:udp?endpoint=127.0.0.1:40123").unwrap();
        assert!(!c.is_multicast());
        assert_eq!(c.remote_data(), Some("127.0.0.1:40123".parse().unwrap()));
        assert_eq!(c.local_data(), "127.0.0.1:40123".parse().unwrap());
        assert_eq!(c.local_control(), "0.0.0.0:0".parse().unwrap());
        let c = UdpChannel::parse("aeron:udp?endpoint=localhost:40123|interface=127.0.0.1:40200")
            .unwrap();
        assert_eq!(c.remote_data(), Some("127.0.0.1:40123".parse().unwrap()));
        assert_eq!(c.local_control(), "127.0.0.1:40200".parse().unwrap());
    }

    #[test]
    fn parses_multicast_and_rejects_even_data_address() {
        let c = UdpChannel::parse("aeron:udp?endpoint=224.0.1.1:40456|ttl=4").unwrap();
        assert!(c.is_multicast());
        assert_eq!(c.remote_control(), Some("224.0.1.2:40456".parse().unwrap()));
        assert_eq!(c.ttl(), Some(4));
        assert!(UdpChannel::parse("aeron:udp?endpoint=224.0.1.2:40456").is_err());
    }

    #[test]
    fn parses_mdc_and_errors() {
        let c =
            UdpChannel::parse("aeron:udp?control=127.0.0.1:40456|control-mode=dynamic").unwrap();
        assert!(c.is_dynamic_control_mode());
        assert_eq!(c.local_control(), "127.0.0.1:40456".parse().unwrap());
        assert!(UdpChannel::parse("aeron:udp?control-mode=manual")
            .unwrap()
            .is_manual_control_mode());
        assert!(UdpChannel::parse("aeron:udp?ttl=1").is_err());
        assert!(UdpChannel::parse("aeron:udp?control-mode=dynamic|endpoint=127.0.0.1:1").is_err());
        assert!(UdpChannel::parse("aeron:udp?endpoint=127.0.0.1").is_err());
        assert!(UdpChannel::parse("aeron:udp?endpoint=127.0.0.1:1|ttl=300").is_err());
        assert!(UdpChannel::parse("aeron:ipc").is_err());
    }

    #[test]
    fn interface_subnet_resolution() {
        let search = InterfaceSearchAddress::parse("127.0.0.0/8").unwrap();
        assert_eq!(search.prefix_length, 8);
        assert_eq!(
            resolve_interface(&search).unwrap(),
            IpAddr::V4(Ipv4Addr::LOCALHOST)
        );
        assert!(in_subnet(
            &"10.1.2.3".parse().unwrap(),
            &"10.1.0.0".parse().unwrap(),
            16
        ));
        assert!(!in_subnet(
            &"10.2.2.3".parse().unwrap(),
            &"10.1.0.0".parse().unwrap(),
            16
        ));
    }

    #[test]
    fn unicast_send_and_receive_with_socket_buffers() {
        let rx_channel =
            UdpChannel::parse("aeron:udp?endpoint=127.0.0.1:0|so-rcvbuf=256k").unwrap();
        let rx = UdpTransport::open_receive(&rx_channel, &defaults()).unwrap();
        assert!(rx.socket_rcvbuf() >= 128 * 1024);
        let to = rx.local_addr();
        let tx_channel =
            UdpChannel::parse(&format!("aeron:udp?endpoint={to}|so-sndbuf=64k")).unwrap();
        let tx = UdpTransport::open_send(&tx_channel, &defaults()).unwrap();
        assert!(tx.socket_sndbuf() >= 64 * 1024);
        assert_eq!(tx.send_to(b"hello", to).unwrap(), 5);
        let mut buf = [0u8; 64];
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            if let Some((n, from)) = rx.recv_from(&mut buf).unwrap() {
                assert_eq!(&buf[..n], b"hello");
                assert_eq!(from.port(), tx.local_addr().port());
                break;
            }
            assert!(std::time::Instant::now() < deadline);
        }
        assert!(rx.recv_from(&mut buf).unwrap().is_none());
    }

    #[test]
    fn multicast_join_with_ttl_on_loopback() {
        let port = UdpTransport::bind("127.0.0.1:0".parse().unwrap())
            .unwrap()
            .local_addr()
            .port();
        let channel = UdpChannel::parse(&format!(
            "aeron:udp?endpoint=239.255.90.1:{port}|interface=127.0.0.1|ttl=1"
        ))
        .unwrap();
        let rx = UdpTransport::open_receive(&channel, &defaults()).unwrap();
        let tx = UdpTransport::open_send(&channel, &defaults()).unwrap();
        assert_eq!(rx.multicast_group(), channel.remote_data());
        assert_eq!(tx.multicast_group(), channel.remote_control());
        // Data sent to the data group by the sender reaches the receiver.
        let group = channel.remote_data().unwrap();
        let mut buf = [0u8; 16];
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            tx.send_to(b"mc", group).unwrap();
            if let Some((n, _)) = rx.recv_from(&mut buf).unwrap() {
                assert_eq!(&buf[..n], b"mc");
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "multicast not received"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }
}
