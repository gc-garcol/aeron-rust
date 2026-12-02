//! Connect handshake, archive id and error mapping of `AeronArchive` (Req 20.2, 20.4).

mod common;

use aeron_archive_client::{
    error_code, AeronArchive, ArchiveClientContext, ArchiveClientError, SourceLocation,
};
use common::Env;

#[test]
fn connects_and_maps_error_responses() {
    let env = Env::new("connect");
    let archive = env.archive();
    let aeron = env.client();
    let mut client = AeronArchive::connect(&aeron, ArchiveClientContext::default()).unwrap();
    assert!(client.control_session_id() > 0);
    assert_eq!(client.archive_id(), archive.archive_id());

    // Unknown recordings surface as Response errors carrying the archive error code.
    match client.get_stop_position(42) {
        Err(ArchiveClientError::Response { code, .. }) => {
            assert_eq!(code, error_code::UNKNOWN_RECORDING)
        }
        other => panic!("{other:?}"),
    }
    match client.truncate_recording(42, 0) {
        Err(ArchiveClientError::Response { code, .. }) => {
            assert_eq!(code, error_code::UNKNOWN_RECORDING)
        }
        other => panic!("{other:?}"),
    }
    // An empty catalog lists nothing and returns promptly.
    assert_eq!(client.list_recordings(0, 10, |_| {}).unwrap(), 0);

    let subscription_id = client
        .start_recording("aeron:ipc?alias=connect", 77, SourceLocation::Local, false)
        .unwrap();
    assert!(client
        .start_recording("aeron:ipc?alias=connect", 77, SourceLocation::Local, false)
        .is_err());
    client.stop_recording_subscription(subscription_id).unwrap();

    // Two clients get distinct control sessions.
    let ctx = ArchiveClientContext {
        control_response_stream_id: 21,
        ..Default::default()
    };
    let second = AeronArchive::connect(&aeron, ctx).unwrap();
    assert_ne!(second.control_session_id(), client.control_session_id());

    client.close();
    assert!(matches!(
        client.get_stop_position(0),
        Err(ArchiveClientError::Closed)
    ));
}
