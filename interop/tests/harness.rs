//! Interop harness self-checks: upstream artifacts download/build, processes start, CnC
//! files appear and logs are captured (Req 28.2). Run with `--ignored`.

use std::time::Duration;

use aeron_interop::process::{scratch_dir, wait_for_cnc};
use aeron_interop::{upstream, JavaMain, UpstreamProcess};

#[test]
#[ignore = "interop: downloads upstream Aeron"]
fn java_driver_starts_with_captured_log() {
    let dir = scratch_dir("harness", "java");
    let mut driver = UpstreamProcess::java_driver("harness", "java-driver", &dir, &[]).unwrap();
    wait_for_cnc(&dir, Duration::from_secs(5)).unwrap();
    driver.stop(Duration::from_secs(5));
    assert!(driver.log_path().exists());
}

#[test]
#[ignore = "interop: builds the upstream C driver"]
fn c_driver_starts_with_captured_log() {
    let dir = scratch_dir("harness", "c");
    let mut driver = UpstreamProcess::c_driver("harness", "c-driver", &dir, &[]).unwrap();
    wait_for_cnc(&dir, Duration::from_secs(5)).unwrap();
    driver.stop(Duration::from_secs(5));
    assert!(driver.log_path().exists());
}

#[test]
#[ignore = "interop: downloads upstream Aeron"]
fn java_helper_programs_compile_and_run() {
    let dir = scratch_dir("harness", "helpers");
    let _driver = UpstreamProcess::java_driver("harness", "helpers-driver", &dir, &[]).unwrap();
    let props = [("aeron.dir", dir.display().to_string())];
    let channel = "aeron:ipc".to_string();
    let mut sub = UpstreamProcess::java(
        "harness",
        "helpers-sub",
        &JavaMain::helper("InteropSubscriber.java"),
        &props,
        &[channel.clone(), "10".into(), "1000".into(), "30".into()],
    )
    .unwrap();
    let mut publisher = UpstreamProcess::java(
        "harness",
        "helpers-pub",
        &JavaMain::helper("InteropPublisher.java"),
        &props,
        &[channel, "10".into(), "1000".into(), "64".into()],
    )
    .unwrap();
    sub.expect_success(Duration::from_secs(60));
    publisher.expect_success(Duration::from_secs(60));
    assert!(sub.log().contains("RECEIVED 1000 OK"), "{}", sub.log());
    assert_eq!(upstream::reference_version(), "1.53.0");
}
