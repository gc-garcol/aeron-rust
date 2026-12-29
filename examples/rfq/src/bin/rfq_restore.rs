//! Builds a member of the local RFQ cluster from the backup made by `rfq_backup`.
//!
//! ```sh
//! # with rfq_backup stopped, from the repository root:
//! cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_restore -- 1
//! ```
//!
//! For a member that lost its files, restore that one while the other two run, then start it. For
//! a new cluster, restore all three before starting any.

use aeron_cluster::node::restore_member;
use rfq_example::backup::backup_dir;
use rfq_example::local_cluster::{member_dir, parse_member_id};

fn main() {
    let arg = std::env::args().nth(1);
    let Ok(member_id) = parse_member_id(arg.as_deref()) else {
        eprintln!("usage: rfq_restore <member id 0..=2>");
        std::process::exit(2);
    };
    let dir = member_dir(member_id);
    match restore_member(&backup_dir(), &dir) {
        Ok(r) => println!(
            "member {member_id} restored to {}: {} bytes, term {}, snapshot at {}\n\
             start it with: cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_node -- {member_id}",
            dir.display(),
            r.length,
            r.leadership_term_id,
            r.snapshot_position.map_or("-".into(), |p| p.to_string()),
        ),
        Err(e) => {
            eprintln!("member {member_id} not restored: {e}");
            std::process::exit(1);
        }
    }
}
