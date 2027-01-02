//! Rust version of the Aeron cookbook's [Multi-Destination-Cast sample]: one publication reaches
//! any number of subscribers over UDP unicast. The publisher's media driver sends a copy to each.
//!
//! - [`PublisherConfig`] and [`SubscriberConfig`]: the channels. Subscribers add themselves
//!   (dynamic), or the publisher adds them (manual).
//! - [`publisher`]: sends a number every two seconds.
//! - [`subscriber`]: receives the numbers sent from the time it is connected.
//!
//! [Multi-Destination-Cast sample]: https://aeron.io/docs/aeron/multi-destination-cast/

use std::path::Path;
use std::time::Duration;

use aeron_client::{Aeron, Context};
use aeron_driver::config::prop;
use aeron_driver::{DriverConfig, MediaDriver, Properties};

pub mod publisher;
pub mod subscriber;

pub const STREAM_ID: i32 = 100;
/// Port of the publisher that subscribers contact.
pub const CONTROL_PORT: u16 = 13000;

/// How long an idle loop sleeps.
pub const IDLE: Duration = Duration::from_millis(1);

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Who decides where the publisher sends to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Destinations {
    /// Each subscriber, by contacting this `host:port` of the publisher.
    Dynamic { control: String },
    /// The publisher, with the `host:port` of each subscriber.
    Manual(Vec<String>),
}

#[derive(Debug, Clone)]
pub struct PublisherConfig {
    pub destinations: Destinations,
    /// Flow control, such as `min,g:/2`. Empty for the default of the driver, `max`.
    pub flow_control: String,
}

impl PublisherConfig {
    /// Channel of the publication.
    pub fn channel(&self) -> String {
        let mut channel = match &self.destinations {
            Destinations::Dynamic { control } => {
                format!("aeron:udp?control-mode=dynamic|control={control}")
            }
            Destinations::Manual(_) => "aeron:udp?control-mode=manual".into(),
        };
        if !self.flow_control.is_empty() {
            channel += &format!("|fc={}", self.flow_control);
        }
        channel
    }
}

#[derive(Debug, Clone)]
pub struct SubscriberConfig {
    /// `host:port` of this subscriber, where the publisher sends to. Port 0 takes any free one,
    /// unless the publisher has to know it ([`Destinations::Manual`]).
    pub endpoint: String,
    /// `host:port` of the publisher for [`Destinations::Dynamic`], `None` for
    /// [`Destinations::Manual`].
    pub control: Option<String>,
    /// Group for the publisher's `tagged` flow control.
    pub group_tag: Option<i64>,
}

impl SubscriberConfig {
    /// Channel of the subscription.
    pub fn channel(&self) -> String {
        let mut channel = format!("aeron:udp?endpoint={}", self.endpoint);
        if let Some(control) = &self.control {
            channel += &format!("|control={control}|control-mode=dynamic");
        }
        if let Some(tag) = self.group_tag {
            channel += &format!("|gtag={tag}");
        }
        channel
    }
}

/// Starts a media driver in `dir`, and a client of it.
pub fn launch_driver(dir: &Path) -> Result<(MediaDriver, Aeron)> {
    let mut props = Properties::new();
    props
        .set(prop::AERON_DIR, dir.to_str().ok_or("directory name")?)
        .set(prop::DIR_DELETE_ON_START, "true")
        .set(prop::DIR_DELETE_ON_SHUTDOWN, "true")
        .set(prop::THREADING_MODE, "SHARED")
        .set(prop::SHARED_IDLE_STRATEGY, "sleep-ns")
        .set(prop::TERM_BUFFER_LENGTH, "1m");
    let driver = MediaDriver::launch(DriverConfig::from_properties(&props)?)?;
    let aeron = Aeron::connect(Context::new(dir))?;
    Ok((driver, aeron))
}

/// The environment variable, or the default if it is not set.
pub fn env_or<T: std::str::FromStr>(name: &str, default: T) -> Result<T> {
    match std::env::var(name) {
        Ok(value) => value
            .parse()
            .map_err(|_| format!("bad {name}: {value}").into()),
        Err(_) => Ok(default),
    }
}
