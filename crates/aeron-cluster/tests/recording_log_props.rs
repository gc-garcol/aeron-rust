//! Recording log entry round trip (Property 22, Req 24.6).

use std::sync::atomic::{AtomicUsize, Ordering};

use aeron_cluster::recording_log::{
    RecordingLog, ENTRY_TYPE_SNAPSHOT, ENTRY_TYPE_STANDBY_SNAPSHOT, ENTRY_TYPE_TERM,
    RECORDING_LOG_FILE_NAME,
};
use proptest::prelude::*;

static CASE: AtomicUsize = AtomicUsize::new(0);

/// One entry to append: terms use ascending ids and one recording id; snapshots and
/// standby snapshots carry arbitrary values within their term.
#[derive(Debug, Clone)]
enum Op {
    Snapshot {
        recording_id: i64,
        log_position: i64,
        timestamp: i64,
        service_id: i32,
    },
    Standby {
        recording_id: i64,
        log_position: i64,
        timestamp: i64,
        service_id: i32,
        endpoint: String,
    },
    Term {
        timestamp: i64,
        length: i64,
    },
    Invalidate(usize),
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        (0i64..i64::MAX, 0i64..1 << 40, any::<i64>(), -1i32..8).prop_map(
            |(recording_id, log_position, timestamp, service_id)| Op::Snapshot {
                recording_id,
                log_position,
                timestamp,
                service_id
            }
        ),
        (
            0i64..i64::MAX,
            0i64..1 << 40,
            any::<i64>(),
            -1i32..8,
            "[a-z0-9.:-]{1,200}"
        )
            .prop_map(
                |(recording_id, log_position, timestamp, service_id, endpoint)| Op::Standby {
                    recording_id,
                    log_position,
                    timestamp,
                    service_id,
                    endpoint
                }
            ),
        (any::<i64>(), 0i64..1 << 30)
            .prop_map(|(timestamp, length)| Op::Term { timestamp, length }),
        (0usize..64).prop_map(Op::Invalidate),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(200))]

    // Feature: aeron-rust-port, Property 22: For all valid Recording_Log entries e, writing e and then reading it back produces an entry equal to e.
    #[test]
    fn recording_log_round_trip(log_recording_id in 0i64..i64::MAX, ops in prop::collection::vec(op(), 1..40)) {
        let dir = std::env::temp_dir().join(format!(
            "aeron-rlog-props-{}-{}",
            std::process::id(),
            CASE.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let mut log = RecordingLog::open(&dir, true).unwrap();
        let (mut term, mut base) = (0i64, 0i64);
        log.append_term(log_recording_id, term, base, 0).unwrap();
        for op in ops {
            match op {
                Op::Snapshot { recording_id, log_position, timestamp, service_id } => {
                    log.append_snapshot(recording_id, term, base, base + log_position, timestamp, service_id).unwrap();
                }
                Op::Standby { recording_id, log_position, timestamp, service_id, endpoint } => {
                    log.append_standby_snapshot(recording_id, term, base, base + log_position, timestamp, service_id, &endpoint).unwrap();
                }
                Op::Term { timestamp, length } => {
                    term += 1;
                    base += length;
                    log.append_term(log_recording_id, term, base, timestamp).unwrap();
                }
                Op::Invalidate(i) => {
                    let len = log.entries().len();
                    log.invalidate_entry(i % len).unwrap();
                }
            }
        }
        let written = log.entries().to_vec();
        drop(log);

        let read = RecordingLog::open(&dir, false).unwrap();
        prop_assert_eq!(read.entries(), &written[..]);
        for (r, w) in read.entries().iter().zip(&written) {
            prop_assert_eq!(&r.archive_endpoint, &w.archive_endpoint);
            prop_assert_eq!(r.file_position(), w.file_position());
            prop_assert!(matches!(
                r.entry_type,
                ENTRY_TYPE_TERM | ENTRY_TYPE_SNAPSHOT | ENTRY_TYPE_STANDBY_SNAPSHOT
            ));
        }
        // Every record is 64-byte aligned on disk.
        let length = std::fs::metadata(dir.join(RECORDING_LOG_FILE_NAME)).unwrap().len();
        prop_assert_eq!(length % 64, 0);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
