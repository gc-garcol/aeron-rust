//! Archive control sessions: connect, authentication, archive id, close (Req 20.1, 20.5).

mod common;

use std::sync::Arc;

use aeron_archive::context::{Authenticator, SessionProxy};
use aeron_archive::control::AUTHENTICATION_REJECTED;
use aeron_archive::mark_file;
use aeron_sbe::archive::{
    ArchiveIdRequest, ChallengeResponse, CloseSessionRequest, ControlResponseCode,
    KeepAliveRequest, ListRecordingRequest, MaxRecordedPositionRequest, Message,
};
use common::{Env, RawClient, CLIENT_VERSION};

#[test]
fn connect_archive_id_keepalive_and_close() {
    let env = Env::new("control-basic");
    let archive = env.archive();
    let aeron = env.client();
    let mut client = RawClient::open(&aeron, 20);
    client.connect();
    assert!(client.control_session_id > 0);

    let response = client.call(|s, c| {
        Message::ArchiveIdRequest(ArchiveIdRequest {
            control_session_id: s,
            correlation_id: c,
        })
    });
    assert_eq!(response.code, ControlResponseCode::Ok);
    assert_eq!(response.relevant_id, archive.archive_id());
    assert_eq!(response.control_session_id, client.control_session_id);
    assert_eq!(
        response.version,
        aeron_archive::context::PROTOCOL_SEMANTIC_VERSION
    );

    client.request(|s, c| {
        Message::KeepAliveRequest(KeepAliveRequest {
            control_session_id: s,
            correlation_id: c,
        })
    });
    // Requests for unknown sessions are ignored; for known ones they are answered.
    let unknown = client.call(|s, c| {
        Message::ListRecordingRequest(ListRecordingRequest {
            control_session_id: s,
            correlation_id: c,
            recording_id: 12345,
        })
    });
    assert_eq!(unknown.control_session_id, client.control_session_id);

    // The mark file is ready (version 3.1.0) and names the archive id.
    let mark = std::fs::read(env.archive_dir.join(mark_file::FILENAME)).unwrap();
    assert_eq!(
        i32::from_le_bytes(mark[8..12].try_into().unwrap()),
        aeron_archive::catalog::SEMANTIC_VERSION
    );
    assert_eq!(
        i64::from_le_bytes(mark[8 + 56..8 + 64].try_into().unwrap()),
        archive.archive_id()
    );

    client.request(|s, _| {
        Message::CloseSessionRequest(CloseSessionRequest {
            control_session_id: s,
        })
    });
    // The session is gone: further requests get no response.
    let correlation_id = client.request(|s, c| {
        Message::MaxRecordedPositionRequest(MaxRecordedPositionRequest {
            control_session_id: s,
            correlation_id: c,
            recording_id: 0,
        })
    });
    std::thread::sleep(std::time::Duration::from_millis(300));
    let mut got = false;
    client.response.poll(
        |b, _| {
            if let Ok(Message::ControlResponse(r)) = Message::decode(b) {
                got |= r.correlation_id == correlation_id;
            }
        },
        100,
    );
    assert!(!got);
}

#[test]
fn incompatible_client_version_is_rejected() {
    let env = Env::new("control-version");
    let _archive = env.archive();
    let aeron = env.client();
    let mut client = RawClient::open(&aeron, 21);
    match client.connect_with(2 << 16, &[]) {
        Message::ControlResponse(r) => {
            assert_eq!(r.code, ControlResponseCode::Error);
            assert!(
                r.error_message.contains("invalid client version 2.0.0"),
                "{}",
                r.error_message
            );
        }
        other => panic!("{other:?}"),
    }
}

/// Challenges with "who?", accepts "me" and rejects anything else.
#[derive(Default)]
struct ChallengeAuthenticator {
    responses: std::collections::HashMap<i64, Vec<u8>>,
}

impl Authenticator for ChallengeAuthenticator {
    fn on_connect_request(&mut self, _: i64, _: &[u8], _: i64) {}

    fn on_challenge_response(&mut self, session_id: i64, credentials: &[u8], _: i64) {
        self.responses.insert(session_id, credentials.to_vec());
    }

    fn on_connected_session(&mut self, session: &mut dyn SessionProxy, _: i64) {
        session.challenge(b"who?");
    }

    fn on_challenged_session(&mut self, session: &mut dyn SessionProxy, _: i64) {
        match self.responses.get(&session.session_id()).map(Vec::as_slice) {
            Some(b"me") => {
                session.authenticate(b"me");
            }
            Some(_) => session.reject(),
            None => {}
        }
    }
}

#[test]
fn challenge_response_authentication() {
    let env = Env::new("control-auth");
    let mut ctx = env.archive_context();
    ctx.authenticator_supplier = Arc::new(|| Box::new(ChallengeAuthenticator::default()));
    let _archive = aeron_archive::Archive::launch(ctx).unwrap();
    let aeron = env.client();

    for (stream, answer, accepted) in [(22, &b"me"[..], true), (23, &b"you"[..], false)] {
        let mut client = RawClient::open(&aeron, stream);
        let challenge = match client.connect_with(CLIENT_VERSION, b"creds") {
            Message::Challenge(c) => c,
            other => panic!("{other:?}"),
        };
        assert_eq!(challenge.encoded_challenge, b"who?");
        client.control_session_id = challenge.control_session_id;
        let connect_correlation_id = challenge.correlation_id;
        client.send(&Message::ChallengeResponse(ChallengeResponse {
            control_session_id: challenge.control_session_id,
            correlation_id: connect_correlation_id,
            encoded_credentials: answer.to_vec(),
        }));
        let response = client.response(connect_correlation_id);
        if accepted {
            assert_eq!(response.code, ControlResponseCode::Ok);
            assert_eq!(response.control_session_id, challenge.control_session_id);
        } else {
            assert_eq!(response.code, ControlResponseCode::Error);
            assert_eq!(response.relevant_id, AUTHENTICATION_REJECTED);
        }
    }
}
