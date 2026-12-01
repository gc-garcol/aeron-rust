//! A corrupt catalog refuses to open with a descriptive error (Req 18.5).

use std::path::{Path, PathBuf};

use aeron_archive::catalog::{
    Catalog, CatalogError, Crc32, RecordingDescriptorEntry, CATALOG_FILE_NAME, DEFAULT_CAPACITY,
};

fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!(
        "aeron-catalog-invalid-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn create(d: &Path) {
    let mut c = Catalog::open(d, DEFAULT_CAPACITY, Some(Box::new(Crc32)), 0).unwrap();
    for i in 0..2 {
        c.add_new_recording(RecordingDescriptorEntry {
            stream_id: i,
            stripped_channel: "aeron:ipc".into(),
            original_channel: "aeron:ipc".into(),
            source_identity: "aeron:ipc".into(),
            ..Default::default()
        })
        .unwrap();
    }
}

fn corrupt(d: &Path, offset: usize, bytes: &[u8]) {
    let path = d.join(CATALOG_FILE_NAME);
    let mut data = std::fs::read(&path).unwrap();
    data[offset..offset + bytes.len()].copy_from_slice(bytes);
    std::fs::write(path, data).unwrap();
}

fn open_error(d: &Path) -> String {
    match Catalog::open(d, DEFAULT_CAPACITY, Some(Box::new(Crc32)), 0) {
        Ok(_) => panic!("corrupt catalog opened"),
        Err(e) => e.to_string(),
    }
}

#[test]
fn incompatible_version_is_refused() {
    let d = dir("version");
    create(&d);
    corrupt(&d, 0, &((2i32 << 16) | 5).to_le_bytes());
    let message = open_error(&d);
    assert!(
        message.contains("incompatible catalog file version 2.0.5"),
        "{message}"
    );
    let _ = std::fs::remove_dir_all(d);
}

#[test]
fn bad_header_length_alignment_and_next_id_are_refused() {
    let d = dir("header");
    create(&d);
    corrupt(&d, 4, &64i32.to_le_bytes());
    assert!(open_error(&d).contains("header length 64"));
    corrupt(&d, 4, &32i32.to_le_bytes());
    corrupt(&d, 16, &48i32.to_le_bytes());
    assert!(open_error(&d).contains("alignment 48"));
    corrupt(&d, 16, &64i32.to_le_bytes());
    corrupt(&d, 8, &1i64.to_le_bytes());
    assert!(open_error(&d).contains("invalid nextRecordingId"));
    corrupt(&d, 8, &2i64.to_le_bytes());
    assert!(Catalog::open(&d, DEFAULT_CAPACITY, Some(Box::new(Crc32)), 0).is_ok());
    let _ = std::fs::remove_dir_all(d);
}

#[test]
fn checksum_mismatch_is_refused() {
    let d = dir("checksum");
    create(&d);
    // Flip a byte inside the first descriptor's stream id (frame at 32, body at 64).
    corrupt(&d, 64 + 76, &[0x5a]);
    let message = open_error(&d);
    assert!(
        message.contains("invalid checksum for recordingId=0"),
        "{message}"
    );
    // Without a configured checksum the catalog opens (upstream behaviour).
    assert!(Catalog::open(&d, DEFAULT_CAPACITY, None, 0).is_ok());
    let _ = std::fs::remove_dir_all(d);
}

#[test]
fn truncated_file_and_overrunning_frame_are_refused() {
    let d = dir("truncated");
    create(&d);
    corrupt(&d, 32, &i32::MAX.to_le_bytes());
    assert!(matches!(
        Catalog::open(&d, DEFAULT_CAPACITY, None, 0),
        Err(CatalogError::InvalidEntry { .. })
    ));
    std::fs::write(d.join(CATALOG_FILE_NAME), [0u8; 10]).unwrap();
    assert!(open_error(&d).contains("file length 10"));
    let _ = std::fs::remove_dir_all(d);
}
