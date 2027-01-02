//! Sends a number every two seconds. Environment: `MDCHOST`, `CONTROLPORT`, `DESTINATIONS`, `FC`,
//! `DATA`.

use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use mdc_example::{
    env_or, launch_driver, publisher, Destinations, PublisherConfig, Result, CONTROL_PORT,
};

fn main() -> Result<()> {
    let data = env_or("DATA", "target/mdc".to_string())?;
    let host = env_or("MDCHOST", "localhost".to_string())?;
    let port = env_or("CONTROLPORT", CONTROL_PORT)?;
    let endpoints = env_or("DESTINATIONS", String::new())?;
    let config = PublisherConfig {
        destinations: if endpoints.is_empty() {
            Destinations::Dynamic {
                control: format!("{host}:{port}"),
            }
        } else {
            Destinations::Manual(endpoints.split(',').map(String::from).collect())
        },
        flow_control: env_or("FC", String::new())?,
    };
    let (_driver, aeron) = launch_driver(&Path::new(&data).join("publisher"))?;
    publisher::run(
        &aeron,
        &config,
        Duration::from_secs(2),
        &AtomicBool::new(true),
        |number| println!("publisher: appended {number}"),
    )
}
