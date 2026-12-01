//! Locating, downloading and building the upstream Aeron implementation at the reference
//! version (Req 28.2). Artifacts are cached under `target/upstream/`:
//! - `aeron-all-<version>.jar` from Maven Central (Java driver, client, samples);
//! - `src/aeron-<version>/` from the GitHub release tag and `c-build/` with the C media
//!   driver (`aeronmd`) and C samples, built with CMake.

use std::io;
use std::path::{Path, PathBuf};
use std::process::Command;

/// Workspace root (parent of the `interop` crate).
pub fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("workspace root")
        .to_path_buf()
}

/// Reference version from `reference-version.toml`.
pub fn reference_version() -> String {
    let text = std::fs::read_to_string(workspace_root().join("reference-version.toml"))
        .expect("reference-version.toml");
    text.lines()
        .find_map(|l| {
            l.trim()
                .strip_prefix("version = \"")
                .and_then(|v| v.strip_suffix('"'))
        })
        .expect("version in reference-version.toml")
        .to_string()
}

/// Cache directory for upstream artifacts.
pub fn upstream_dir() -> PathBuf {
    workspace_root().join("target").join("upstream")
}

fn run(cmd: &mut Command, what: &str, log: Option<&Path>) -> io::Result<()> {
    let output = cmd.output()?;
    if let Some(log) = log {
        let mut text = output.stdout.clone();
        text.extend_from_slice(&output.stderr);
        std::fs::write(log, text)?;
    }
    if !output.status.success() {
        return Err(io::Error::other(format!(
            "{what} failed ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        )));
    }
    Ok(())
}

fn download(url: &str, to: &Path) -> io::Result<()> {
    if let Some(parent) = to.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let partial = to.with_extension("partial");
    let mut last = None;
    for _ in 0..3 {
        match run(
            Command::new("curl")
                .args(["-sSfL", "--retry", "3", "-o"])
                .arg(&partial)
                .arg(url),
            &format!("download {url}"),
            None,
        ) {
            Ok(()) => {
                std::fs::rename(&partial, to)?;
                return Ok(());
            }
            Err(e) => last = Some(e),
        }
        std::thread::sleep(std::time::Duration::from_secs(2));
    }
    Err(last.expect("at least one attempt"))
}

/// The `aeron-all` jar (Java driver, client, archive, cluster and samples).
pub fn java_jar() -> io::Result<PathBuf> {
    let version = reference_version();
    let jar = upstream_dir().join(format!("aeron-all-{version}.jar"));
    if !jar.is_file() {
        download(
            &format!(
                "https://repo1.maven.org/maven2/io/aeron/aeron-all/{version}/aeron-all-{version}.jar"
            ),
            &jar,
        )?;
    }
    Ok(jar)
}

/// Extracted upstream source tree.
pub fn source_dir() -> io::Result<PathBuf> {
    let version = reference_version();
    let src = upstream_dir().join("src");
    let tree = src.join(format!("aeron-{version}"));
    if tree.join("CMakeLists.txt").is_file() {
        return Ok(tree);
    }
    let tarball = src.join(format!("aeron-{version}.tar.gz"));
    if !tarball.is_file() {
        download(
            &format!("https://github.com/aeron-io/aeron/archive/refs/tags/{version}.tar.gz"),
            &tarball,
        )?;
    }
    run(
        Command::new("tar")
            .arg("xzf")
            .arg(&tarball)
            .arg("-C")
            .arg(&src),
        "extract upstream source",
        None,
    )?;
    Ok(tree)
}

/// Directory of the C build.
pub fn c_build_dir() -> PathBuf {
    upstream_dir().join("c-build")
}

/// Path of a C binary (`aeronmd`, `AeronStat`, `basic_publisher`, ...), building the C
/// tree if needed.
pub fn c_binary(name: &str) -> io::Result<PathBuf> {
    let binary = c_build_dir().join("binaries").join(name);
    if binary.is_file() {
        return Ok(binary);
    }
    let src = source_dir()?;
    let build = c_build_dir();
    std::fs::create_dir_all(&build)?;
    let log = upstream_dir().join("c-build.log");
    run(
        Command::new("cmake")
            .arg("-S")
            .arg(&src)
            .arg("-B")
            .arg(&build)
            .args([
                "-DCMAKE_BUILD_TYPE=Release",
                "-DBUILD_AERON_DRIVER=ON",
                "-DBUILD_AERON_ARCHIVE_API=OFF",
                "-DAERON_TESTS=OFF",
                "-DAERON_UNIT_TESTS=OFF",
                "-DAERON_SYSTEM_TESTS=OFF",
                "-DAERON_BUILD_SAMPLES=ON",
                "-DAERON_BUILD_DOCUMENTATION=OFF",
                "-DAERON_INSTALL_TARGETS=OFF",
            ]),
        "cmake configure",
        Some(&log),
    )?;
    let jobs = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .to_string();
    run(
        Command::new("cmake")
            .arg("--build")
            .arg(&build)
            .args(["--target", name, "-j", &jobs]),
        &format!("cmake build {name}"),
        Some(&log),
    )?;
    if binary.is_file() {
        Ok(binary)
    } else {
        Err(io::Error::other(format!(
            "{name} not found after build in {}",
            build.display()
        )))
    }
}

/// The C media driver.
pub fn c_driver() -> io::Result<PathBuf> {
    c_binary("aeronmd")
}
