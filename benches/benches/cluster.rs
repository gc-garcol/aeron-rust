//! Cluster latency and throughput: `cargo bench -p aeron-benches --bench cluster -- [options]`.
//!
//! ```text
//! ping-pong          one command at a time (default)
//! throughput         up to --window commands unanswered (default 256)
//! rate               --rate commands per second, latency from the time each was due
//! --commands N       measured commands (p99.99999 needs 10000000)
//! --warmup N         commands before that, not measured
//! --payload BYTES    command length (default 32)
//! ```

use aeron_benches::cluster::{BenchCluster, MAX_PAYLOAD_LENGTH};
use aeron_benches::drive::{Load, Report, Run, MIN_PAYLOAD_LENGTH, PERCENTILES};
use aeron_benches::{host_name, write_result};

const USAGE: &str = "usage: [ping-pong | throughput [--window N] | rate --rate N] \
                     [--commands N] [--warmup N] [--payload BYTES]";

fn parse(args: impl Iterator<Item = String>) -> Result<(String, Run), String> {
    let mut mode = "ping-pong".to_string();
    let (mut commands, mut warmup, mut payload_length) = (None, None, 32);
    let (mut window, mut rate) = (None, None);
    // `cargo test --benches` runs this without `--bench`; keep that fast.
    let mut quick = true;
    let mut args = args;
    while let Some(arg) = args.next() {
        let mut number = || -> Result<usize, String> {
            let value = args.next().ok_or(format!("{arg} needs a value"))?;
            match value.replace('_', "").parse() {
                Ok(n) if n > 0 => Ok(n),
                _ => Err(format!("{arg}: not a positive number: {value}")),
            }
        };
        match arg.as_str() {
            "--bench" => quick = false,
            "ping-pong" | "throughput" | "rate" => mode = arg,
            "--commands" => commands = Some(number()?),
            "--warmup" => warmup = Some(number()?),
            "--payload" => payload_length = number()?,
            "--window" => window = Some(number()?),
            "--rate" => rate = Some(number()?),
            _ => return Err(format!("unknown argument {arg}")),
        }
    }
    if !(MIN_PAYLOAD_LENGTH..=MAX_PAYLOAD_LENGTH).contains(&payload_length) {
        return Err(format!(
            "--payload must be {MIN_PAYLOAD_LENGTH} to {MAX_PAYLOAD_LENGTH}"
        ));
    }
    let load = match (mode.as_str(), window, rate) {
        ("ping-pong", None, None) => Load::Window(1),
        ("throughput", window, None) => Load::Window(window.unwrap_or(256)),
        ("rate", None, Some(rate)) => Load::Rate(rate as f64),
        ("rate", None, None) => return Err("rate needs --rate".into()),
        _ => return Err(format!("option does not apply to {mode}")),
    };
    let default = match (quick, load) {
        (true, _) => 200,
        (false, Load::Window(1)) => 10_000,
        (false, _) => 100_000,
    };
    let commands = commands.unwrap_or(default);
    let run = Run {
        load,
        warmup: warmup.unwrap_or(commands.div_ceil(10).min(100_000)),
        commands,
        payload_length,
    };
    Ok((mode, run))
}

fn print(mode: &str, run: &Run, report: &Report) {
    let load = match run.load {
        Load::Window(n) => format!("window {n}"),
        Load::Rate(r) => format!("{r:.0} commands/s offered"),
    };
    println!(
        "Cluster {mode}: {} commands x {} B, {load}, 3 members on {} ({} CPUs)",
        run.commands,
        run.payload_length,
        host_name(),
        std::thread::available_parallelism().map_or(0, usize::from),
    );
    println!("  throughput  {:>12.0} commands/s", report.commands_per_sec);
    // Payload only, one way: headers, replication and the echo are not counted.
    let megabytes_per_sec = report.commands_per_sec * run.payload_length as f64 / 1e6;
    println!("  data        {megabytes_per_sec:>12.1} MB/s");
    let latency = &report.latency;
    let (mean, std_dev) = (latency.mean(), latency.std_dev());
    let min = latency.min().unwrap_or(0);
    println!("  mean        {:>12.1} us", mean / 1e3);
    println!("  std dev     {:>12.1} us", std_dev / 1e3);
    println!("  std dev/mean{:>12.2}", std_dev / mean);
    println!("  min         {:>12.1} us", min as f64 / 1e3);
    let mut toml = format!(
        "host = \"{}\"\ncommands = {}\npayload_length = {}\nload = \"{load}\"\n\
         commands_per_sec = {:.0}\nmean_ns = {mean:.0}\nstd_dev_ns = {std_dev:.0}\n\
         min_ns = {min}\n",
        host_name(),
        run.commands,
        run.payload_length,
        report.commands_per_sec,
    );
    for (label, numerator, denominator) in PERCENTILES {
        match report.latency.percentile(numerator, denominator) {
            Some(ns) => {
                println!("  {label:<11} {:>12.1} us", ns as f64 / 1e3);
                toml += &format!("{}_ns = {ns}\n", label.replace('.', "_"));
            }
            None => println!("  {label:<11}          n/a (needs {denominator} commands)"),
        }
    }
    write_result(&format!("cluster_{}", mode.replace('-', "_")), &toml);
}

fn main() {
    let (mode, run) = parse(std::env::args().skip(1)).unwrap_or_else(|e| {
        eprintln!("{e}\n{USAGE}");
        std::process::exit(2);
    });
    let result = BenchCluster::launch().and_then(|cluster| cluster.run(run));
    match result {
        Ok(report) => print(&mode, &run, &report),
        Err(e) => {
            eprintln!("cluster {mode} failed: {e}");
            std::process::exit(1);
        }
    }
}
