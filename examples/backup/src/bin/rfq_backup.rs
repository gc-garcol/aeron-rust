//! Copies the log and snapshots of the local RFQ cluster to `target/rfq-example/backup`.
//!
//! ```sh
//! # with the three rfq_node members running, from the repository root:
//! cargo run --manifest-path examples/backup/Cargo.toml --bin rfq_backup
//! ```
//!
//! It continues where it stopped when started again, and goes on with another member when the one
//! it copies from stops.

use std::time::{Duration, Instant};

use aeron_cluster::node::ClusterBackup;
use backup_example::console::Console;
use backup_example::{backup_config, describe};

fn main() {
    let mut backup = ClusterBackup::launch(backup_config());
    println!("rfq backup started; command: exit");
    let console = Console::default();
    let mut errors = 0;
    let mut next_status = Instant::now();
    loop {
        if Instant::now() >= next_status {
            let s = backup.status();
            println!("backup: {}", describe(&s));
            if s.errors.len() > errors {
                println!("  last error: {}", s.errors[s.errors.len() - 1]);
            }
            errors = s.errors.len();
            next_status = Instant::now() + Duration::from_secs(2);
        }
        match console.next(Duration::from_millis(100)).as_deref() {
            Some("exit") => break,
            None | Some("") => {}
            Some(other) => println!("unknown command '{other}'; command: exit"),
        }
    }
    backup.close();
    println!("backup stopped: {}", describe(&backup.status()));
}
