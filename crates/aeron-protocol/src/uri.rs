//! Channel URI parser and printer (Req 6), following upstream `io.aeron.ChannelUri`.
//!
//! Syntax: `[aeron-spy:]aeron:<media>[?key=value[|key=value]...]` with media `udp` or `ipc`.
//! Keys may not contain `=` or `|`; values end at the next `|`.

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

/// Scheme prefix of every channel URI.
pub const AERON_SCHEME: &str = "aeron";
/// Spy prefix qualifier (without the trailing `:`).
pub const SPY_PREFIX: &str = "aeron-spy";
/// UDP media.
pub const UDP_MEDIA: &str = "udp";
/// IPC media.
pub const IPC_MEDIA: &str = "ipc";

/// Channel URI parameter names (`io.aeron.CommonContext.*_PARAM_NAME`).
pub mod param {
    pub const ENDPOINT: &str = "endpoint";
    pub const INTERFACE: &str = "interface";
    pub const CONTROL: &str = "control";
    pub const CONTROL_MODE: &str = "control-mode";
    pub const TTL: &str = "ttl";
    pub const MTU_LENGTH: &str = "mtu";
    pub const TERM_LENGTH: &str = "term-length";
    pub const INITIAL_TERM_ID: &str = "init-term-id";
    pub const TERM_ID: &str = "term-id";
    pub const TERM_OFFSET: &str = "term-offset";
    pub const SESSION_ID: &str = "session-id";
    pub const LINGER: &str = "linger";
    pub const RELIABLE: &str = "reliable";
    pub const TAGS: &str = "tags";
    pub const ALIAS: &str = "alias";
    pub const SPARSE: &str = "sparse";
    pub const EOS: &str = "eos";
    pub const TETHER: &str = "tether";
    pub const GROUP: &str = "group";
    pub const REJOIN: &str = "rejoin";
    pub const FLOW_CONTROL: &str = "fc";
    pub const GROUP_TAG: &str = "gtag";
    pub const CONGESTION_CONTROL: &str = "cc";
    pub const SOCKET_SNDBUF: &str = "so-sndbuf";
    pub const SOCKET_RCVBUF: &str = "so-rcvbuf";
    pub const RECEIVER_WINDOW: &str = "rcv-wnd";
    pub const MEDIA_RCV_TIMESTAMP_OFFSET: &str = "media-rcv-ts-offset";
    pub const CHANNEL_RCV_TIMESTAMP_OFFSET: &str = "channel-rcv-ts-offset";
    pub const CHANNEL_SND_TIMESTAMP_OFFSET: &str = "channel-snd-ts-offset";
    pub const RESPONSE_CORRELATION_ID: &str = "response-correlation-id";
    pub const NAK_DELAY: &str = "nak-delay";
    pub const UNTETHERED_WINDOW_LIMIT_TIMEOUT: &str = "untethered-window-limit-timeout";
    pub const UNTETHERED_LINGER_TIMEOUT: &str = "untethered-linger-timeout";
    pub const UNTETHERED_RESTING_TIMEOUT: &str = "untethered-resting-timeout";
    pub const MAX_RESEND: &str = "max-resend";
    pub const STREAM_ID: &str = "stream-id";
    pub const PUBLICATION_WINDOW: &str = "pub-wnd";
    pub const SPIES_SIMULATE_CONNECTION: &str = "ssc";
    pub const ATS: &str = "ats";
    pub const RESPONSE_ENDPOINT: &str = "response-endpoint";
    pub const ELICIT_SETUP_FROM_SOURCE: &str = "elicit-setup-from-source";

    /// All parameter names known to this port.
    pub const ALL: &[&str] = &[
        ENDPOINT,
        INTERFACE,
        CONTROL,
        CONTROL_MODE,
        TTL,
        MTU_LENGTH,
        TERM_LENGTH,
        INITIAL_TERM_ID,
        TERM_ID,
        TERM_OFFSET,
        SESSION_ID,
        LINGER,
        RELIABLE,
        TAGS,
        ALIAS,
        SPARSE,
        EOS,
        TETHER,
        GROUP,
        REJOIN,
        FLOW_CONTROL,
        GROUP_TAG,
        CONGESTION_CONTROL,
        SOCKET_SNDBUF,
        SOCKET_RCVBUF,
        RECEIVER_WINDOW,
        MEDIA_RCV_TIMESTAMP_OFFSET,
        CHANNEL_RCV_TIMESTAMP_OFFSET,
        CHANNEL_SND_TIMESTAMP_OFFSET,
        RESPONSE_CORRELATION_ID,
        NAK_DELAY,
        UNTETHERED_WINDOW_LIMIT_TIMEOUT,
        UNTETHERED_LINGER_TIMEOUT,
        UNTETHERED_RESTING_TIMEOUT,
        MAX_RESEND,
        STREAM_ID,
        PUBLICATION_WINDOW,
        SPIES_SIMULATE_CONNECTION,
        ATS,
        RESPONSE_ENDPOINT,
        ELICIT_SETUP_FROM_SOURCE,
    ];

    /// `true` if `name` is a parameter known to this port.
    pub fn is_known(name: &str) -> bool {
        ALL.contains(&name)
    }
}

/// `control-mode` values.
pub mod control_mode {
    pub const MANUAL: &str = "manual";
    pub const DYNAMIC: &str = "dynamic";
    pub const RESPONSE: &str = "response";
}

/// Transport media of a channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Media {
    /// `udp`: unicast, multicast or multi-destination-cast.
    Udp,
    /// `ipc`: shared memory.
    Ipc,
}

impl Media {
    /// URI text of the media.
    pub fn as_str(&self) -> &'static str {
        match self {
            Media::Udp => UDP_MEDIA,
            Media::Ipc => IPC_MEDIA,
        }
    }
}

impl fmt::Display for Media {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Error returned for an invalid channel URI (Req 6.3).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid channel URI at index {position}: {cause}")]
pub struct UriError {
    /// Byte offset in the input at which the error was detected.
    pub position: usize,
    /// Description of the problem.
    pub cause: String,
}

impl UriError {
    fn new(position: usize, cause: impl Into<String>) -> Self {
        Self {
            position,
            cause: cause.into(),
        }
    }
}

/// A parsed channel URI.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ChannelUri {
    /// Optional prefix, e.g. `aeron-spy`.
    pub prefix: Option<String>,
    /// Media.
    pub media: Media,
    /// Parameters, kept sorted so printing is canonical.
    pub params: BTreeMap<String, String>,
}

#[derive(Clone, Copy)]
enum State {
    Media,
    Key,
    Value,
}

impl ChannelUri {
    /// Creates a URI with no parameters.
    pub fn new(media: Media) -> Self {
        Self {
            prefix: None,
            media,
            params: BTreeMap::new(),
        }
    }

    /// Parses a channel URI string.
    pub fn parse(input: &str) -> Result<Self, UriError> {
        let mut index = 0;
        let mut prefix = None;
        let spy = concat!("aeron-spy", ":");
        if input.starts_with(spy) {
            prefix = Some(SPY_PREFIX.to_string());
            index = spy.len();
        }
        let scheme = concat!("aeron", ":");
        if !input[index..].starts_with(scheme) {
            return Err(UriError::new(
                index,
                format!("Aeron URIs must start with 'aeron:', found: '{input}'"),
            ));
        }
        index += scheme.len();

        let mut state = State::Media;
        let mut builder = String::new();
        let mut media_text = String::new();
        let mut media_end = index;
        let mut key = String::new();
        let mut params = BTreeMap::new();

        for (offset, c) in input[index..].char_indices() {
            let i = index + offset;
            match state {
                State::Media => match c {
                    '?' => {
                        media_text = std::mem::take(&mut builder);
                        media_end = i;
                        state = State::Key;
                    }
                    ':' | '|' | '=' => {
                        return Err(UriError::new(
                            i,
                            format!("encountered '{c}' within media definition"),
                        ));
                    }
                    _ => builder.push(c),
                },
                State::Key => match c {
                    '=' => {
                        if builder.is_empty() {
                            return Err(UriError::new(i, "empty key not allowed"));
                        }
                        key = std::mem::take(&mut builder);
                        state = State::Value;
                    }
                    '|' => return Err(UriError::new(i, "invalid end of key")),
                    _ => builder.push(c),
                },
                State::Value => match c {
                    '|' => {
                        params.insert(std::mem::take(&mut key), std::mem::take(&mut builder));
                        state = State::Key;
                    }
                    _ => builder.push(c),
                },
            }
        }

        match state {
            State::Media => {
                media_text = builder;
                media_end = input.len();
            }
            State::Value => {
                params.insert(key, builder);
            }
            State::Key => return Err(UriError::new(input.len(), "no more input found")),
        }

        let media = match media_text.as_str() {
            UDP_MEDIA => Media::Udp,
            IPC_MEDIA => Media::Ipc,
            other => {
                return Err(UriError::new(
                    media_end - other.len(),
                    format!("unknown media: '{other}'"),
                ))
            }
        };

        Ok(Self {
            prefix,
            media,
            params,
        })
    }

    /// `true` for `aeron-spy:` URIs.
    pub fn is_spy(&self) -> bool {
        self.prefix.as_deref() == Some(SPY_PREFIX)
    }

    /// `true` for UDP media.
    pub fn is_udp(&self) -> bool {
        self.media == Media::Udp
    }

    /// `true` for IPC media.
    pub fn is_ipc(&self) -> bool {
        self.media == Media::Ipc
    }

    /// Value of a parameter.
    pub fn get(&self, key: &str) -> Option<&str> {
        self.params.get(key).map(String::as_str)
    }

    /// Sets a parameter, returning the previous value.
    pub fn put(&mut self, key: impl Into<String>, value: impl Into<String>) -> Option<String> {
        self.params.insert(key.into(), value.into())
    }

    /// Removes a parameter, returning its value.
    pub fn remove(&mut self, key: &str) -> Option<String> {
        self.params.remove(key)
    }

    /// `true` if the parameter is present.
    pub fn contains_key(&self, key: &str) -> bool {
        self.params.contains_key(key)
    }

    /// Values of the `tags` parameter (comma separated).
    pub fn tags(&self) -> Vec<&str> {
        self.get(param::TAGS)
            .map(|t| t.split(',').filter(|s| !s.is_empty()).collect())
            .unwrap_or_default()
    }

    /// Parses a parameter with [`FromStr`]; `Ok(None)` when absent.
    pub fn parse_param<T: FromStr>(&self, key: &str) -> Result<Option<T>, T::Err> {
        self.get(key).map(str::parse).transpose()
    }
}

impl fmt::Display for ChannelUri {
    /// Canonical form: `[prefix:]aeron:<media>[?k=v|k=v]` with keys in sorted order.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(prefix) = &self.prefix {
            write!(f, "{prefix}:")?;
        }
        write!(f, "{AERON_SCHEME}:{}", self.media)?;
        for (i, (k, v)) in self.params.iter().enumerate() {
            f.write_str(if i == 0 { "?" } else { "|" })?;
            write!(f, "{k}={v}")?;
        }
        Ok(())
    }
}

impl FromStr for ChannelUri {
    type Err = UriError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

/// Channel URI printer (Req 6.4).
#[derive(Debug, Default, Clone, Copy)]
pub struct ChannelUriPrinter;

impl ChannelUriPrinter {
    /// Formats `uri` in canonical form.
    pub fn print(uri: &ChannelUri) -> String {
        uri.to_string()
    }
}

/// Channel URI parser (Req 6.1).
#[derive(Debug, Default, Clone, Copy)]
pub struct ChannelUriParser;

impl ChannelUriParser {
    /// Parses `input`.
    pub fn parse(input: &str) -> Result<ChannelUri, UriError> {
        ChannelUri::parse(input)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_udp_with_params() {
        let uri =
            ChannelUri::parse("aeron:udp?endpoint=localhost:40123|interface=192.168.1.0/24|ttl=16")
                .unwrap();
        assert_eq!(uri.prefix, None);
        assert_eq!(uri.media, Media::Udp);
        assert_eq!(uri.get(param::ENDPOINT), Some("localhost:40123"));
        assert_eq!(uri.get(param::INTERFACE), Some("192.168.1.0/24"));
        assert_eq!(uri.parse_param::<i32>(param::TTL), Ok(Some(16)));
        assert_eq!(
            uri.to_string(),
            "aeron:udp?endpoint=localhost:40123|interface=192.168.1.0/24|ttl=16"
        );
    }

    #[test]
    fn parses_ipc_and_spy() {
        let uri = ChannelUri::parse("aeron:ipc").unwrap();
        assert!(uri.is_ipc() && uri.params.is_empty());
        assert_eq!(uri.to_string(), "aeron:ipc");

        let spy =
            ChannelUri::parse("aeron-spy:aeron:udp?endpoint=224.0.1.1:40456|tags=1,2").unwrap();
        assert!(spy.is_spy() && spy.is_udp());
        assert_eq!(spy.tags(), vec!["1", "2"]);
        assert_eq!(
            spy.to_string(),
            "aeron-spy:aeron:udp?endpoint=224.0.1.1:40456|tags=1,2"
        );
    }

    #[test]
    fn accepts_all_required_parameters() {
        let required = [
            "endpoint",
            "interface",
            "control",
            "control-mode",
            "ttl",
            "mtu",
            "term-length",
            "init-term-id",
            "term-id",
            "term-offset",
            "session-id",
            "linger",
            "reliable",
            "tags",
            "alias",
            "sparse",
            "eos",
            "tether",
            "group",
            "rejoin",
            "fc",
            "cc",
            "so-sndbuf",
            "so-rcvbuf",
            "rcv-wnd",
        ];
        for name in required {
            assert!(param::is_known(name), "{name}");
            let uri = ChannelUri::parse(&format!("aeron:udp?{name}=x")).unwrap();
            assert_eq!(uri.get(name), Some("x"));
        }
    }

    #[test]
    fn empty_value_and_equals_in_value_are_allowed() {
        let uri = ChannelUri::parse("aeron:udp?alias=|fc=tagged,g:1,t:5s").unwrap();
        assert_eq!(uri.get("alias"), Some(""));
        assert_eq!(uri.get("fc"), Some("tagged,g:1,t:5s"));
        let uri = ChannelUri::parse("aeron:udp?k=a=b").unwrap();
        assert_eq!(uri.get("k"), Some("a=b"));
    }
}
