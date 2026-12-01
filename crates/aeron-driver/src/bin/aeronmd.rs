//! Standalone Rust media driver (`aeronmd`).
//!
//! Configuration comes from upstream-named environment variables (`AERON_DIR`,
//! `AERON_THREADING_MODE`, ...), optional `.properties` files given as arguments and
//! `-Dkey=value` arguments, in increasing order of precedence. The driver runs until a
//! terminate-driver request is accepted (see `aeron.driver.termination.validator`) or the
//! process is killed.

use std::time::Duration;

use aeron_driver::{DriverConfig, MediaDriver, Properties};

fn main() {
    let mut props = Properties::from_env();
    for arg in std::env::args().skip(1) {
        if let Some(kv) = arg.strip_prefix("-D") {
            if let Some((k, v)) = kv.split_once('=') {
                props.set(k, v);
            }
        } else if let Err(e) = props.load_file(&arg) {
            eprintln!("aeronmd: {e}");
            std::process::exit(2);
        }
    }
    let config = match DriverConfig::from_properties(&props) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("aeronmd: {e}");
            std::process::exit(2);
        }
    };
    let dir = config.aeron_dir.clone();
    let mode = config.threading_mode;
    let driver = match MediaDriver::launch(config) {
        Ok(d) => d,
        Err(e) => {
            eprintln!("aeronmd: failed to start: {e}");
            std::process::exit(1);
        }
    };
    println!(
        "aeronmd: started aeron.dir={} threading.mode={mode:?}",
        dir.display()
    );
    while !driver.is_conductor_closed() {
        if driver.invoker().is_some() {
            if driver.invoke() == 0 {
                std::thread::yield_now();
            }
        } else {
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    println!("aeronmd: terminated");
}
