//! Builds a member of the auction cluster from the backup: `auction_restore <0-2>`.
//!
//! For a member that lost its files, restore that one while the other two run, then start it. For
//! a new cluster, restore all three before starting any. Stop `auction_backup` first.

use aeron_cluster::node::restore_member;
use auction_example::addresses::member_id;
use auction_example::process::data_dir;

fn main() {
    let Some(member) = member_id(std::env::args().nth(1)) else {
        eprintln!("usage: auction_restore <0-2>");
        std::process::exit(2);
    };
    let dir = data_dir(&format!("member-{member}"));
    match restore_member(&data_dir("backup"), &dir) {
        Ok(r) => println!(
            "member {member} restored to {}: {} bytes, term {}, snapshot at {}",
            dir.display(),
            r.length,
            r.leadership_term_id,
            r.snapshot_position.map_or("-".into(), |p| p.to_string()),
        ),
        Err(e) => {
            eprintln!("member {member} not restored: {e}");
            std::process::exit(1);
        }
    }
}
