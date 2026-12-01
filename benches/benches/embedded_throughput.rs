//! `EmbeddedThroughput` equivalent (Req 27.1, 27.3): `cargo bench -p aeron-benches --bench embedded_throughput`.

use aeron_benches::{check_throughput, host_name, run_throughput, write_result, Baseline};

fn main() {
    let quick = !std::env::args().any(|a| a == "--bench");
    let messages = if quick { 1_000_000 } else { 50_000_000 };
    // Best of three runs, as throughput is sensitive to scheduling noise.
    let runs = if quick { 1 } else { 3 };
    let rate = (0..runs)
        .map(|_| run_throughput(messages))
        .fold(0.0f64, f64::max);
    println!("EmbeddedThroughput {messages} x 32 B: {rate:.3e} msgs/s");
    write_result(
        "embedded_throughput",
        &format!(
            "host = \"{}\"\nmessages = {messages}\nthroughput_msgs_per_sec = {rate:.0}\n",
            host_name()
        ),
    );
    if quick {
        return;
    }
    match Baseline::load_for_host() {
        None => println!(
            "no C baseline for host {}: performance gate skipped",
            host_name()
        ),
        Some(baseline) => match check_throughput(rate, &baseline) {
            Ok(ratio) => println!("throughput is {:.0}% of the C baseline: ok", ratio * 100.0),
            Err(e) => {
                eprintln!("performance gate failed: {e}");
                std::process::exit(1);
            }
        },
    }
}
