//! `EmbeddedPingPong` equivalent (Req 27.1, 27.2): `cargo bench -p aeron-benches --bench embedded_ping_pong`.

use aeron_benches::{check_latency, host_name, run_ping_pong, write_result, Baseline};

fn main() {
    // `cargo test` runs benches in test mode with `--bench` absent; keep that fast.
    let quick = !std::env::args().any(|a| a == "--bench");
    let (warmup, messages) = if quick {
        (1_000, 10_000)
    } else {
        (100_000, 1_000_000)
    };
    let latency = run_ping_pong(warmup, messages);
    println!(
        "EmbeddedPingPong {messages} x 32 B: p50={}ns p90={}ns p99={}ns p99.9={}ns max={}ns",
        latency.p50_ns, latency.p90_ns, latency.p99_ns, latency.p999_ns, latency.max_ns
    );
    write_result(
        "embedded_ping_pong",
        &format!(
            "host = \"{}\"\nmessages = {messages}\np50_ns = {}\np90_ns = {}\np99_ns = {}\np999_ns = {}\nmax_ns = {}\n",
            host_name(),
            latency.p50_ns,
            latency.p90_ns,
            latency.p99_ns,
            latency.p999_ns,
            latency.max_ns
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
        Some(baseline) => match check_latency(&latency, &baseline) {
            Ok(ratio) => println!("p99 is {:.0}% of the C baseline: ok", ratio * 100.0),
            Err(e) => {
                eprintln!("performance gate failed: {e}");
                std::process::exit(1);
            }
        },
    }
}
