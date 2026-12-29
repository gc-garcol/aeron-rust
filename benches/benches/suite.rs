//! The whole benchmark, for results to publish: `cargo bench -p aeron-benches --bench suite -- [options]`.
//!
//! ```text
//! --label NAME       names the results (default: the CPU architecture)
//! --only LAYER       ipc, udp or cluster (default: all)
//! --runs N           runs of every scenario (default 5)
//! --seconds N        measured time of a run (default 10)
//! --out DIR          where to write (default: benches/results/<label>)
//! ```
//!
//! Every process of a scenario is its own. The scenarios are run one after the other, then all
//! again, so a slow spell of the host does not hit all runs of one scenario. `DIR` gets:
//!
//! - `report.md`: tables with the median of the runs and their range;
//! - `runs.csv`: every run;
//! - `histograms.csv`: the latencies of each scenario, all runs together, in buckets of 1%;
//! - `environment.txt`: host, toolchain and commit.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

use aeron_benches::cluster::{ClusterProcesses, Profile};
use aeron_benches::drive::{Load, Report, Run, PERCENTILES};
use aeron_benches::process::run_child;
use aeron_benches::transport::{EchoLink, Media, SinkLink};
use aeron_benches::workspace_root;

const USAGE: &str =
    "usage: [--label NAME] [--only ipc|udp|cluster] [--runs N] [--seconds N] [--out DIR]";
/// Commands on their way at once when the throughput of the cluster is measured.
const CLUSTER_WINDOW: usize = 256;
/// A run that answers less than this share of the offered load did not sustain it.
const SUSTAINED: f64 = 0.99;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Target {
    Transport(Media),
    Cluster(Profile),
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    PingPong,
    Rate(u32),
    /// The most messages per second: one way for a transport, echoed for the cluster.
    Throughput,
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Scenario {
    target: Target,
    payload_length: usize,
    kind: Kind,
}

impl Scenario {
    fn target_name(&self) -> String {
        match self.target {
            Target::Transport(media) => media.name().into(),
            Target::Cluster(profile) => format!("cluster-{}", profile.name()),
        }
    }

    fn kind_name(&self) -> String {
        match self.kind {
            Kind::PingPong => "ping-pong".into(),
            Kind::Rate(rate) => format!("rate-{rate}"),
            Kind::Throughput => "throughput".into(),
        }
    }

    fn name(&self) -> String {
        let (target, kind) = (self.target_name(), self.kind_name());
        format!("{target}/{}B/{kind}", self.payload_length)
    }
}

/// What one run measured.
struct Outcome {
    per_second: f64,
    report: Option<Report>,
    member_cpus: Option<f64>,
}

struct Options {
    label: String,
    only: Option<String>,
    runs: usize,
    seconds: f64,
    out: PathBuf,
    quick: bool,
}

fn parse(mut args: impl Iterator<Item = String>) -> Result<Options, String> {
    let mut o = Options {
        label: std::env::consts::ARCH.into(),
        only: None,
        runs: 5,
        seconds: 10.0,
        out: PathBuf::new(),
        // `cargo test --benches` runs this without `--bench`; keep that fast.
        quick: true,
    };
    while let Some(arg) = args.next() {
        if arg == "--bench" {
            o.quick = false;
            continue;
        }
        let value = args.next().ok_or(format!("{arg} needs a value"))?;
        let positive = || match value.parse::<usize>() {
            Ok(n) if n > 0 => Ok(n),
            _ => Err(format!("{arg}: not a positive number: {value}")),
        };
        match arg.as_str() {
            "--label" => o.label = value,
            "--only" if ["ipc", "udp", "cluster"].contains(&value.as_str()) => o.only = Some(value),
            "--runs" => o.runs = positive()?,
            "--seconds" => o.seconds = positive()? as f64,
            "--out" => o.out = value.into(),
            _ => return Err(format!("bad argument {arg} {value}")),
        }
    }
    if o.quick {
        (o.runs, o.seconds) = (1, 0.2);
        o.out = std::env::temp_dir().join(format!("aeron-bench-suite-{}", std::process::id()));
    } else if o.out.as_os_str().is_empty() {
        o.out = workspace_root().join("benches/results").join(&o.label);
    }
    Ok(o)
}

fn scenarios(o: &Options) -> Vec<Scenario> {
    let mut all = Vec::new();
    let mut add = |target, payload_length, kinds: &[Kind]| {
        all.extend(kinds.iter().map(|&kind| Scenario {
            target,
            payload_length,
            kind,
        }));
    };
    use Kind::{PingPong, Rate, Throughput};
    if o.quick {
        let quick = [PingPong, Rate(500), Throughput];
        add(Target::Transport(Media::Ipc), 32, &quick);
        add(Target::Transport(Media::Udp), 32, &quick);
        add(Target::Cluster(Profile::LowLatency), 32, &quick);
        return all;
    }
    for media in [Media::Ipc, Media::Udp] {
        for payload in [32, 288, 1344] {
            let kinds = [PingPong, Rate(100_000), Throughput];
            add(Target::Transport(media), payload, &kinds);
        }
    }
    for profile in Profile::ALL {
        let rates = [1_000, 10_000, 50_000, 100_000, 150_000].map(Rate);
        let kinds = [&[PingPong][..], &rates, &[Throughput]].concat();
        add(Target::Cluster(profile), 32, &kinds);
        add(Target::Cluster(profile), 1024, &[Rate(10_000), Throughput]);
    }
    all.retain(|s| {
        o.only
            .as_ref()
            .is_none_or(|only| s.target_name().starts_with(only))
    });
    all
}

/// Runs `kind` for about `seconds`, after a tenth of that as warmup.
fn measure<T>(
    seconds: f64,
    payload_length: usize,
    kind: Kind,
    window: usize,
    mut run: impl FnMut(Run) -> Result<(Report, T), String>,
) -> Result<(Report, T), String> {
    let load = match kind {
        Kind::PingPong => Load::Window(1),
        Kind::Throughput => Load::Window(window),
        Kind::Rate(rate) => Load::Rate(f64::from(rate)),
    };
    let mut with = |commands: f64| {
        let commands = (commands as usize).max(100);
        run(Run {
            load,
            warmup: commands / 10,
            commands,
            payload_length,
        })
    };
    let per_second = match kind {
        Kind::Rate(rate) => f64::from(rate),
        // How many messages take that long is known after a short run.
        _ => with(200.0 * window as f64)?.0.commands_per_sec,
    };
    with(per_second * seconds)
}

/// The cluster that the last scenario used: a new one is started for another profile.
type LiveCluster = Option<(Profile, ClusterProcesses)>;

fn run(s: &Scenario, seconds: f64, live: &mut LiveCluster) -> Result<Outcome, String> {
    let (payload, kind) = (s.payload_length, s.kind);
    match (s.target, kind) {
        (Target::Transport(media), Kind::Throughput) => {
            let mut link = SinkLink::open(media)?;
            link.run(payload, Duration::from_secs_f64(seconds / 10.0))?;
            Ok(Outcome {
                per_second: link.run(payload, Duration::from_secs_f64(seconds))?,
                report: None,
                member_cpus: None,
            })
        }
        (Target::Transport(media), _) => {
            let mut link = EchoLink::open(media)?;
            let (report, ()) =
                measure(seconds, payload, kind, 1, |r| link.run(r).map(|r| (r, ())))?;
            Ok(Outcome {
                per_second: report.commands_per_sec,
                report: Some(report),
                member_cpus: None,
            })
        }
        (Target::Cluster(profile), _) => {
            if live.as_ref().is_none_or(|(p, _)| *p != profile) {
                *live = None;
                *live = Some((profile, ClusterProcesses::launch(profile)?));
            }
            let cluster = &live.as_ref().expect("just started").1;
            let window = if kind == Kind::Throughput {
                CLUSTER_WINDOW
            } else {
                1
            };
            let (report, member_cpus) =
                measure(seconds, payload, kind, window, |r| cluster.run(r))?;
            Ok(Outcome {
                per_second: report.commands_per_sec,
                report: Some(report),
                member_cpus,
            })
        }
    }
}

/// Everything measured for one scenario.
#[derive(Default)]
struct Results {
    per_second: Vec<f64>,
    cpus: Vec<f64>,
    /// Per run, the latency at each of [`PERCENTILES`].
    latency: Vec<Vec<Option<u64>>>,
    /// Upper bound of a bucket in nanoseconds, and its count.
    histogram: BTreeMap<u64, u64>,
    errors: Vec<String>,
}

/// Upper bound of the 1% wide bucket of a latency.
fn bucket(ns: u64) -> u64 {
    let exponent = (ns.max(1) as f64).ln() / 1.01f64.ln();
    1.01f64.powi(exponent.ceil() as i32).ceil() as u64
}

fn median_and_range(mut values: Vec<f64>) -> Option<(f64, f64, f64)> {
    values.sort_by(f64::total_cmp);
    let median = *values.get(values.len().checked_sub(1)? / 2)?;
    Some((median, values[0], values[values.len() - 1]))
}

/// Nanoseconds as microseconds with three significant digits.
fn micros(ns: f64) -> String {
    let us = ns / 1e3;
    let decimals = if us < 10.0 {
        2
    } else if us < 100.0 {
        1
    } else {
        0
    };
    grouped(us, decimals)
}

/// `1234567.8` as `1,234,568`.
fn grouped(value: f64, decimals: usize) -> String {
    let text = format!("{value:.decimals$}");
    let (whole, fraction) = text.split_at(text.find('.').unwrap_or(text.len()));
    let mut out = String::new();
    for (i, c) in whole.chars().enumerate() {
        if i > 0 && (whole.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out + fraction
}

fn cell(values: Vec<f64>, format: impl Fn(f64) -> String) -> String {
    match median_and_range(values) {
        None => "-".into(),
        Some((m, low, high)) if low == high => format(m),
        Some((m, low, high)) => format!("{} ({}-{})", format(m), format(low), format(high)),
    }
}

fn report(o: &Options, environment: &str, results: &[(Scenario, Results)]) -> String {
    let mut md = format!(
        "# Benchmark results: {}\n\nMedian of {} runs of {} s each, and in brackets their range. \
         Latencies are round trips in microseconds.\n\n```text\n{environment}```\n",
        o.label, o.runs, o.seconds
    );
    let mut last = String::new();
    for (s, r) in results {
        if s.target_name() != last {
            last = s.target_name();
            let _ = write!(
                md,
                "\n## {last}\n\n| Payload | Load | Messages/s | p50 | p99 | p99.9 | p99.99 | Max | Member CPUs |\n\
                 |--:|---|--:|--:|--:|--:|--:|--:|--:|\n"
            );
        }
        let mut row = format!("| {} B | {} ", s.payload_length, s.kind_name());
        let _ = write!(row, "| {} ", cell(r.per_second.clone(), |v| grouped(v, 0)));
        for wanted in ["p50", "p99", "p99.9", "p99.99", "max"] {
            let at = PERCENTILES.iter().position(|p| p.0 == wanted).expect("one");
            let values = r.latency.iter().filter_map(|l| l[at]);
            let _ = write!(
                row,
                "| {} ",
                cell(values.map(|v| v as f64).collect(), micros)
            );
        }
        let _ = writeln!(
            md,
            "{row}| {} |",
            cell(r.cpus.clone(), |v| format!("{v:.1}"))
        );
        if let Kind::Rate(rate) = s.kind {
            let short = r.per_second.iter();
            let short = short.filter(|&&v| v < f64::from(rate) * SUSTAINED).count();
            if short > 0 {
                let _ = writeln!(
                    md,
                    "| | *not sustained in {short} of {} runs* | | | | | | | |",
                    r.per_second.len()
                );
            }
        }
        if !r.errors.is_empty() {
            let _ = writeln!(
                md,
                "| | *{} of {} runs failed: {}* | | | | | | | |",
                r.errors.len(),
                o.runs,
                r.errors[0].replace('|', "/")
            );
        }
    }
    md
}

fn output(program: &str, args: &[&str]) -> Option<String> {
    let mut command = Command::new(program);
    let output = command.args(args).current_dir(workspace_root()).output();
    let output = output.ok().filter(|o| o.status.success())?;
    Some(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

fn environment() -> String {
    let cpu = std::fs::read_to_string("/proc/cpuinfo")
        .ok()
        .and_then(|t| {
            let line = t.lines().find(|l| l.starts_with("model name"))?;
            Some(line.split_once(':')?.1.trim().to_string())
        })
        .or_else(|| output("sysctl", &["-n", "machdep.cpu.brand_string"]));
    let unknown = || "unknown".to_string();
    let changed = output("git", &["status", "--porcelain"]).is_some_and(|s| !s.is_empty());
    format!(
        "cpu:     {} ({} CPUs)\nos:      {}\nrust:    {}\ncommit:  {}{}\ndate:    {}\n",
        cpu.unwrap_or_else(unknown),
        std::thread::available_parallelism().map_or(0, usize::from),
        output("uname", &["-srm"]).unwrap_or_else(unknown),
        output("rustc", &["-V"]).unwrap_or_else(unknown),
        output("git", &["rev-parse", "--short", "HEAD"]).unwrap_or_else(unknown),
        if changed { " with changes" } else { "" },
        output("date", &["-u", "+%Y-%m-%d"]).unwrap_or_else(unknown),
    )
}

fn main() {
    if run_child() {
        return;
    }
    let o = parse(std::env::args().skip(1)).unwrap_or_else(|e| {
        eprintln!("{e}\n{USAGE}");
        std::process::exit(2);
    });
    let environment = environment();
    let mut results: Vec<(Scenario, Results)> = scenarios(&o)
        .into_iter()
        .map(|s| (s, Results::default()))
        .collect();
    let labels: Vec<String> = PERCENTILES.iter().map(|p| format!("{}_ns", p.0)).collect();
    let mut runs = format!(
        "scenario,run,messages_per_second,samples,mean_ns,std_dev_ns,{},member_cpus,error\n",
        labels.join(",")
    );
    for round in 1..=o.runs {
        let mut live = None;
        for (s, r) in &mut results {
            let name = s.name();
            match run(s, o.seconds, &mut live) {
                Err(e) => {
                    println!("{round} {name}: failed: {e}");
                    let _ = writeln!(runs, "{name},{round},,,,{},,{e:?}", ",".repeat(9));
                    r.errors.push(e);
                    // The next scenario gets a new cluster.
                    live = None;
                }
                Ok(outcome) => {
                    let mut line = format!("{name},{round},{:.0},", outcome.per_second);
                    let mut shown = format!("{} msg/s", grouped(outcome.per_second, 0));
                    r.per_second.push(outcome.per_second);
                    r.cpus.extend(outcome.member_cpus);
                    if let Some(report) = &outcome.report {
                        let l = &report.latency;
                        let at: Vec<Option<u64>> =
                            PERCENTILES.iter().map(|p| l.percentile(p.1, p.2)).collect();
                        let _ = write!(line, "{},{:.0},{:.0}", l.count(), l.mean(), l.std_dev());
                        for v in &at {
                            let _ = write!(line, ",{}", v.map_or(String::new(), |v| v.to_string()));
                        }
                        for (i, label) in [(0, "p50"), (2, "p99")] {
                            if let Some(v) = at[i] {
                                let _ = write!(shown, ", {label} {} us", micros(v as f64));
                            }
                        }
                        for &ns in l.samples() {
                            *r.histogram.entry(bucket(ns)).or_default() += 1;
                        }
                        r.latency.push(at);
                    } else {
                        line += &",".repeat(2 + PERCENTILES.len());
                    }
                    let cpus = outcome
                        .member_cpus
                        .map_or(String::new(), |c| format!("{c:.2}"));
                    let _ = writeln!(runs, "{line},{cpus},");
                    println!("{round} {name}: {shown}");
                }
            }
        }
    }
    let mut histograms = String::from("scenario,up_to_ns,count\n");
    for (s, r) in &results {
        for (up_to, count) in &r.histogram {
            let _ = writeln!(histograms, "{},{up_to},{count}", s.name());
        }
    }
    let report = report(&o, &environment, &results);
    let files = [
        ("report.md", &report),
        ("runs.csv", &runs),
        ("histograms.csv", &histograms),
        ("environment.txt", &environment),
    ];
    let written = std::fs::create_dir_all(&o.out).and_then(|()| {
        files
            .iter()
            .try_for_each(|(name, text)| std::fs::write(o.out.join(name), text))
    });
    if let Err(e) = written {
        eprintln!("{}: {e}", o.out.display());
        std::process::exit(1);
    }
    let failed = results.iter().any(|(_, r)| !r.errors.is_empty());
    if o.quick {
        let _ = std::fs::remove_dir_all(&o.out);
    } else {
        println!("\n{report}\nwritten to {}", o.out.display());
    }
    if failed {
        std::process::exit(1);
    }
}
