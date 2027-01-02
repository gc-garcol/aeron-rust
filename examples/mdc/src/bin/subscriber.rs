//! Receives what the publisher sends: `subscriber [name]`. Each subscriber on a machine needs its
//! own name. Environment: `MDCHOST`, `CONTROLPORT`, `THISHOST`, `ENDPOINTPORT`, `GTAG`, `DATA`.

use std::path::Path;
use std::sync::atomic::AtomicBool;

use mdc_example::{env_or, launch_driver, subscriber, Result, SubscriberConfig, CONTROL_PORT};

fn main() -> Result<()> {
    let name = std::env::args().nth(1).unwrap_or_else(|| "1".into());
    let data = env_or("DATA", "target/mdc".to_string())?;
    let host = env_or("MDCHOST", "localhost".to_string())?;
    let port = env_or("CONTROLPORT", CONTROL_PORT)?;
    let this_host = env_or("THISHOST", "localhost".to_string())?;
    // With a port of its own, the subscriber waits for a publisher that knows it.
    let endpoint_port = env_or("ENDPOINTPORT", 0u16)?;
    let config = SubscriberConfig {
        endpoint: format!("{this_host}:{endpoint_port}"),
        control: (endpoint_port == 0).then(|| format!("{host}:{port}")),
        group_tag: match env_or("GTAG", String::new())?.as_str() {
            "" => None,
            tag => Some(tag.parse()?),
        },
    };
    let (_driver, aeron) = launch_driver(&Path::new(&data).join(format!("subscriber-{name}")))?;
    subscriber::run(&aeron, &config, &AtomicBool::new(true), |number| {
        println!("subscriber {name}: received {number}");
    })
}
