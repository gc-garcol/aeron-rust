//! Schema mismatch and version compatibility (Req 16.3, 16.4).

use aeron_sbe::{archive, cluster, MessageHeader, SbeError};

fn response() -> archive::ControlResponse {
    archive::ControlResponse {
        control_session_id: 1,
        correlation_id: 2,
        relevant_id: 3,
        code: archive::ControlResponseCode::Ok,
        version: 99,
        error_message: "detail".into(),
    }
}

#[test]
fn schema_mismatch_is_reported() {
    let mut bytes = response().to_bytes().unwrap();
    bytes[4..6].copy_from_slice(&cluster::SCHEMA_ID.to_le_bytes());
    assert_eq!(
        archive::ControlResponse::decode(&bytes),
        Err(SbeError::SchemaMismatch {
            expected: archive::SCHEMA_ID,
            actual: cluster::SCHEMA_ID
        })
    );
    assert!(matches!(
        archive::Message::decode(&bytes),
        Err(SbeError::SchemaMismatch { .. })
    ));
}

#[test]
fn template_mismatch_unknown_template_and_truncation() {
    let bytes = response().to_bytes().unwrap();
    assert!(matches!(
        archive::RecordingDescriptor::decode(&bytes),
        Err(SbeError::TemplateMismatch { .. })
    ));
    let mut unknown = bytes.clone();
    unknown[2..4].copy_from_slice(&999u16.to_le_bytes());
    assert_eq!(
        archive::Message::decode(&unknown),
        Err(SbeError::UnknownTemplate(999))
    );
    for cut in [3, 8, 20, bytes.len() - 1] {
        assert!(
            matches!(
                archive::ControlResponse::decode(&bytes[..cut]),
                Err(SbeError::Truncated { .. })
            ),
            "cut at {cut}"
        );
    }
}

/// A newer encoder appended an 8-byte field to the root block and a trailing var data field:
/// the decoder reads the known fields, skips the extension by block length, and ignores
/// the extra var data.
#[test]
fn newer_version_with_larger_block_is_decoded_forward_compatibly() {
    let message = response();
    let original = message.to_bytes().unwrap();
    let block = archive::ControlResponse::BLOCK_LENGTH as usize;
    let header_len = MessageHeader::ENCODED_LENGTH;
    let mut extended = Vec::new();
    MessageHeader {
        block_length: (block + 8) as u16,
        template_id: archive::ControlResponse::TEMPLATE_ID,
        schema_id: archive::SCHEMA_ID,
        version: archive::SCHEMA_VERSION + 5,
    }
    .encode(&mut extended);
    extended.extend_from_slice(&original[header_len..header_len + block]);
    extended.extend_from_slice(&0x1122_3344_5566_7788u64.to_le_bytes());
    extended.extend_from_slice(&original[header_len + block..]);
    extended.extend_from_slice(&4u32.to_le_bytes());
    extended.extend_from_slice(b"newx");
    assert_eq!(
        archive::ControlResponse::decode(&extended).unwrap(),
        message
    );
}

/// An older encoder (acting version below a field's sinceVersion, shorter block) leaves
/// later fields null and later var data empty.
#[test]
fn older_version_reads_newer_fields_as_null() {
    // AuthConnectRequest.clientInfo is sinceVersion 12.
    let request = archive::AuthConnectRequest {
        correlation_id: 5,
        response_stream_id: 6,
        version: 7,
        response_channel: "aeron:ipc".into(),
        encoded_credentials: vec![9],
        client_info: "ignored by old decoders".into(),
    };
    let bytes = request.to_bytes().unwrap();
    let mut old = bytes.clone();
    old[6..8].copy_from_slice(&11u16.to_le_bytes());
    let decoded = archive::AuthConnectRequest::decode(&old).unwrap();
    assert_eq!(decoded.client_info, "");
    assert_eq!(decoded.response_channel, "aeron:ipc");
    assert_eq!(decoded.encoded_credentials, vec![9]);

    // ControlResponse.version (sinceVersion 4, optional null 0): an encoder at version 3
    // with a block ending before the field.
    let message = response();
    let full = message.to_bytes().unwrap();
    let block = 28; // fields before `version`
    let mut v3 = Vec::new();
    MessageHeader {
        block_length: block as u16,
        template_id: archive::ControlResponse::TEMPLATE_ID,
        schema_id: archive::SCHEMA_ID,
        version: 3,
    }
    .encode(&mut v3);
    v3.extend_from_slice(&full[8..8 + block]);
    v3.extend_from_slice(&full[8 + archive::ControlResponse::BLOCK_LENGTH as usize..]);
    let decoded = archive::ControlResponse::decode(&v3).unwrap();
    assert_eq!(decoded.version, archive::VERSION_T_NULL);
    assert_eq!(decoded.code, archive::ControlResponseCode::Ok);
    assert_eq!(decoded.error_message, "detail");
}

#[test]
fn unknown_enum_values_are_preserved() {
    let mut message = response();
    message.code = archive::ControlResponseCode::from_raw(1234);
    assert_eq!(message.code, archive::ControlResponseCode::Other(1234));
    let decoded = archive::ControlResponse::decode(&message.to_bytes().unwrap()).unwrap();
    assert_eq!(decoded.code.raw(), 1234);
}
