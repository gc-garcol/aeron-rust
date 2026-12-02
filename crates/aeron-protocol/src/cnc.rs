//! Command-and-Control (CnC) file layout (Req 8.1), following `io.aeron.CncFileDescriptor`
//! at 1.53.0.
//!
//! ```text
//! +-----------------------------+  0
//! | metadata (128 bytes)        |
//! +-----------------------------+  128
//! | to-driver ring buffer       |
//! +-----------------------------+
//! | to-clients broadcast buffer |
//! +-----------------------------+
//! | counters metadata           |
//! +-----------------------------+
//! | counters values             |
//! +-----------------------------+
//! | error log                   |
//! +-----------------------------+
//! ```

use std::io;
use std::path::Path;

use aeron_agrona::{AtomicBuffer, BufferError, MappedBuffer};

/// File name of the CnC file inside `aeron.dir`.
pub const CNC_FILE: &str = "cnc.dat";

/// Composes a semantic version as `major << 16 | minor << 8 | patch`.
pub const fn semantic_version_compose(major: u8, minor: u8, patch: u8) -> i32 {
    ((major as i32) << 16) | ((minor as i32) << 8) | patch as i32
}

/// Major component of a semantic version.
pub const fn semantic_version_major(version: i32) -> u8 {
    ((version >> 16) & 0xFF) as u8
}

/// Minor component of a semantic version.
pub const fn semantic_version_minor(version: i32) -> u8 {
    ((version >> 8) & 0xFF) as u8
}

/// Patch component of a semantic version.
pub const fn semantic_version_patch(version: i32) -> u8 {
    (version & 0xFF) as u8
}

/// Formats a semantic version as `major.minor.patch`.
pub fn semantic_version_string(version: i32) -> String {
    format!(
        "{}.{}.{}",
        semantic_version_major(version),
        semantic_version_minor(version),
        semantic_version_patch(version)
    )
}

/// CnC version supported by this port (0.2.0 = 512, as upstream 1.53.0).
pub const CNC_VERSION: i32 = semantic_version_compose(0, 2, 0);

pub const CNC_VERSION_FIELD_OFFSET: usize = 0;
pub const TO_DRIVER_BUFFER_LENGTH_FIELD_OFFSET: usize = 4;
pub const TO_CLIENTS_BUFFER_LENGTH_FIELD_OFFSET: usize = 8;
pub const COUNTERS_METADATA_BUFFER_LENGTH_FIELD_OFFSET: usize = 12;
pub const COUNTERS_VALUES_BUFFER_LENGTH_FIELD_OFFSET: usize = 16;
pub const ERROR_LOG_BUFFER_LENGTH_FIELD_OFFSET: usize = 20;
pub const CLIENT_LIVENESS_TIMEOUT_FIELD_OFFSET: usize = 24;
pub const START_TIMESTAMP_FIELD_OFFSET: usize = 32;
pub const PID_FIELD_OFFSET: usize = 40;
pub const FILE_PAGE_SIZE_FIELD_OFFSET: usize = 48;
pub const END_OF_METADATA_OFFSET: usize = 128;
/// Length of the metadata header.
pub const META_DATA_LENGTH: usize = 128;

/// Errors from CnC file handling.
#[derive(Debug, thiserror::Error)]
pub enum CncError {
    /// The CnC file was written with an incompatible major version (Req 8.4).
    #[error("CnC version not compatible: app={app} file={file}")]
    VersionMismatch { app: String, file: String },
    /// The CnC file is not yet initialised (version 0).
    #[error("CnC file is not initialised")]
    NotInitialised,
    /// The file is shorter than its declared regions.
    #[error("CnC file length {actual} shorter than required {required}")]
    TooShort { actual: usize, required: usize },
    /// Buffer access failure.
    #[error(transparent)]
    Buffer(#[from] BufferError),
    /// File I/O failure.
    #[error(transparent)]
    Io(#[from] io::Error),
}

/// Checks that a CnC version read from a file is compatible with [`CNC_VERSION`].
pub fn check_version(cnc_version: i32) -> Result<(), CncError> {
    if semantic_version_major(CNC_VERSION) != semantic_version_major(cnc_version) {
        return Err(CncError::VersionMismatch {
            app: semantic_version_string(CNC_VERSION),
            file: semantic_version_string(cnc_version),
        });
    }
    Ok(())
}

/// Total CnC file length for the given region lengths, aligned to `alignment`.
pub fn compute_cnc_file_length(total_length_of_buffers: usize, alignment: usize) -> usize {
    aeron_agrona::align(META_DATA_LENGTH + total_length_of_buffers, alignment)
}

/// Region lengths stored in the CnC header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CncLayout {
    pub to_driver_buffer_length: usize,
    pub to_clients_buffer_length: usize,
    pub counters_metadata_buffer_length: usize,
    pub counters_values_buffer_length: usize,
    pub error_log_buffer_length: usize,
}

impl CncLayout {
    /// Sum of all region lengths.
    pub fn total_length(&self) -> usize {
        self.to_driver_buffer_length
            + self.to_clients_buffer_length
            + self.counters_metadata_buffer_length
            + self.counters_values_buffer_length
            + self.error_log_buffer_length
    }

    /// Offset of the to-driver ring buffer.
    pub fn to_driver_offset(&self) -> usize {
        META_DATA_LENGTH
    }

    /// Offset of the to-clients broadcast buffer.
    pub fn to_clients_offset(&self) -> usize {
        self.to_driver_offset() + self.to_driver_buffer_length
    }

    /// Offset of the counters metadata region.
    pub fn counters_metadata_offset(&self) -> usize {
        self.to_clients_offset() + self.to_clients_buffer_length
    }

    /// Offset of the counters values region.
    pub fn counters_values_offset(&self) -> usize {
        self.counters_metadata_offset() + self.counters_metadata_buffer_length
    }

    /// Offset of the error log region.
    pub fn error_log_offset(&self) -> usize {
        self.counters_values_offset() + self.counters_values_buffer_length
    }
}

/// Typed view over a CnC file's header and regions.
#[derive(Debug, Clone, Copy)]
pub struct CncView<'a> {
    buffer: AtomicBuffer<'a>,
}

impl<'a> CncView<'a> {
    /// Wraps a CnC mapping.
    pub fn new(buffer: AtomicBuffer<'a>) -> Result<Self, CncError> {
        if buffer.capacity() < META_DATA_LENGTH {
            return Err(CncError::TooShort {
                actual: buffer.capacity(),
                required: META_DATA_LENGTH,
            });
        }
        Ok(Self { buffer })
    }

    /// Whole mapping.
    pub fn buffer(&self) -> AtomicBuffer<'a> {
        self.buffer
    }

    /// Volatile read of the CnC version (0 until the driver signals readiness).
    pub fn cnc_version(&self) -> i32 {
        self.buffer
            .get_i32_volatile(CNC_VERSION_FIELD_OFFSET)
            .expect("cnc header")
    }

    /// Signals the file is ready by publishing the version (written last by the driver).
    pub fn signal_cnc_ready(&self, version: i32) {
        self.buffer
            .put_i32_ordered(CNC_VERSION_FIELD_OFFSET, version)
            .expect("cnc header")
    }

    /// Region lengths from the header.
    pub fn layout(&self) -> CncLayout {
        let b = &self.buffer;
        let get = |o| b.get_i32(o).expect("cnc header").max(0) as usize;
        CncLayout {
            to_driver_buffer_length: get(TO_DRIVER_BUFFER_LENGTH_FIELD_OFFSET),
            to_clients_buffer_length: get(TO_CLIENTS_BUFFER_LENGTH_FIELD_OFFSET),
            counters_metadata_buffer_length: get(COUNTERS_METADATA_BUFFER_LENGTH_FIELD_OFFSET),
            counters_values_buffer_length: get(COUNTERS_VALUES_BUFFER_LENGTH_FIELD_OFFSET),
            error_log_buffer_length: get(ERROR_LOG_BUFFER_LENGTH_FIELD_OFFSET),
        }
    }

    /// Writes the header fields except the version (see [`CncView::signal_cnc_ready`]).
    pub fn fill_metadata(
        &self,
        layout: &CncLayout,
        client_liveness_timeout_ns: i64,
        start_timestamp_ms: i64,
        pid: i64,
        file_page_size: i32,
    ) -> Result<(), CncError> {
        let b = &self.buffer;
        b.put_i32(
            TO_DRIVER_BUFFER_LENGTH_FIELD_OFFSET,
            layout.to_driver_buffer_length as i32,
        )?;
        b.put_i32(
            TO_CLIENTS_BUFFER_LENGTH_FIELD_OFFSET,
            layout.to_clients_buffer_length as i32,
        )?;
        b.put_i32(
            COUNTERS_METADATA_BUFFER_LENGTH_FIELD_OFFSET,
            layout.counters_metadata_buffer_length as i32,
        )?;
        b.put_i32(
            COUNTERS_VALUES_BUFFER_LENGTH_FIELD_OFFSET,
            layout.counters_values_buffer_length as i32,
        )?;
        b.put_i32(
            ERROR_LOG_BUFFER_LENGTH_FIELD_OFFSET,
            layout.error_log_buffer_length as i32,
        )?;
        b.put_i64(
            CLIENT_LIVENESS_TIMEOUT_FIELD_OFFSET,
            client_liveness_timeout_ns,
        )?;
        b.put_i64(START_TIMESTAMP_FIELD_OFFSET, start_timestamp_ms)?;
        b.put_i64(PID_FIELD_OFFSET, pid)?;
        b.put_i32(FILE_PAGE_SIZE_FIELD_OFFSET, file_page_size)?;
        Ok(())
    }

    /// Client liveness timeout (ns).
    pub fn client_liveness_timeout_ns(&self) -> i64 {
        self.buffer
            .get_i64(CLIENT_LIVENESS_TIMEOUT_FIELD_OFFSET)
            .expect("cnc header")
    }

    /// Driver start timestamp (ms since epoch).
    pub fn start_timestamp_ms(&self) -> i64 {
        self.buffer
            .get_i64(START_TIMESTAMP_FIELD_OFFSET)
            .expect("cnc header")
    }

    /// Driver process id.
    pub fn pid(&self) -> i64 {
        self.buffer.get_i64(PID_FIELD_OFFSET).expect("cnc header")
    }

    /// File page size used by the driver for log buffers.
    pub fn file_page_size(&self) -> i32 {
        self.buffer
            .get_i32(FILE_PAGE_SIZE_FIELD_OFFSET)
            .expect("cnc header")
    }

    fn region(&self, offset: usize, length: usize) -> Result<AtomicBuffer<'a>, CncError> {
        self.buffer
            .view(offset, length)
            .map_err(|_| CncError::TooShort {
                actual: self.buffer.capacity(),
                required: offset + length,
            })
    }

    /// To-driver ring buffer region.
    pub fn to_driver_buffer(&self) -> Result<AtomicBuffer<'a>, CncError> {
        let l = self.layout();
        self.region(l.to_driver_offset(), l.to_driver_buffer_length)
    }

    /// To-clients broadcast buffer region.
    pub fn to_clients_buffer(&self) -> Result<AtomicBuffer<'a>, CncError> {
        let l = self.layout();
        self.region(l.to_clients_offset(), l.to_clients_buffer_length)
    }

    /// Counters metadata region.
    pub fn counters_metadata_buffer(&self) -> Result<AtomicBuffer<'a>, CncError> {
        let l = self.layout();
        self.region(
            l.counters_metadata_offset(),
            l.counters_metadata_buffer_length,
        )
    }

    /// Counters values region.
    pub fn counters_values_buffer(&self) -> Result<AtomicBuffer<'a>, CncError> {
        let l = self.layout();
        self.region(l.counters_values_offset(), l.counters_values_buffer_length)
    }

    /// Error log region.
    pub fn error_log_buffer(&self) -> Result<AtomicBuffer<'a>, CncError> {
        let l = self.layout();
        self.region(l.error_log_offset(), l.error_log_buffer_length)
    }
}

/// A memory-mapped CnC file.
#[derive(Debug)]
pub struct CncFile {
    mapped: MappedBuffer,
}

impl CncFile {
    /// Creates (truncating) a CnC file sized for `layout`, aligned to `alignment`, and
    /// writes the header metadata. The version is left at 0 until
    /// [`CncView::signal_cnc_ready`] is called.
    pub fn create(
        path: impl AsRef<Path>,
        layout: &CncLayout,
        alignment: usize,
        client_liveness_timeout_ns: i64,
        start_timestamp_ms: i64,
        pid: i64,
        file_page_size: i32,
    ) -> Result<Self, CncError> {
        let length = compute_cnc_file_length(layout.total_length(), alignment);
        let mapped = MappedBuffer::create(path, length)?;
        let file = Self { mapped };
        file.view().fill_metadata(
            layout,
            client_liveness_timeout_ns,
            start_timestamp_ms,
            pid,
            file_page_size,
        )?;
        Ok(file)
    }

    /// Maps an existing CnC file and validates its version and length.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, CncError> {
        let mapped = MappedBuffer::open(path)?;
        // A driver may have created the file but not sized it yet: report it as too short
        // (retryable) rather than building a view over less than the metadata.
        if mapped.capacity() < META_DATA_LENGTH {
            return Err(CncError::TooShort {
                actual: mapped.capacity(),
                required: META_DATA_LENGTH,
            });
        }
        let file = Self { mapped };
        let view = file.view();
        let version = view.cnc_version();
        if version == 0 {
            return Err(CncError::NotInitialised);
        }
        check_version(version)?;
        let required = META_DATA_LENGTH + view.layout().total_length();
        if file.mapped.capacity() < required {
            return Err(CncError::TooShort {
                actual: file.mapped.capacity(),
                required,
            });
        }
        Ok(file)
    }

    /// Typed view of the file.
    pub fn view(&self) -> CncView<'_> {
        CncView::new(self.mapped.buffer()).expect("cnc file at least metadata length")
    }

    /// View not tied to the borrow of `self`, for agent state that also owns the file.
    ///
    /// # Safety
    ///
    /// The caller must keep this `CncFile` alive (e.g. via an `Arc` held next to the view)
    /// for as long as the returned view or anything derived from it is used.
    pub unsafe fn detached_view(&self) -> CncView<'static> {
        // SAFETY: forwarded to the caller per this function's contract.
        CncView::new(unsafe { self.mapped.detached_buffer() })
            .expect("cnc file at least metadata length")
    }

    /// Length of the mapped file.
    pub fn length(&self) -> usize {
        self.mapped.capacity()
    }

    /// Flushes the mapping to disk.
    pub fn flush(&self) -> io::Result<()> {
        self.mapped.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constants_match_upstream() {
        assert_eq!(CNC_VERSION, 512);
        assert_eq!(META_DATA_LENGTH, 128);
        assert_eq!(FILE_PAGE_SIZE_FIELD_OFFSET, 48);
        assert_eq!(semantic_version_string(CNC_VERSION), "0.2.0");
    }

    #[test]
    fn version_check() {
        assert!(check_version(CNC_VERSION).is_ok());
        assert!(check_version(semantic_version_compose(0, 3, 1)).is_ok());
        assert!(matches!(
            check_version(semantic_version_compose(1, 0, 0)),
            Err(CncError::VersionMismatch { .. })
        ));
    }

    #[test]
    fn create_and_open_regions() {
        let path = std::env::temp_dir().join(format!("aeron-cnc-{}.dat", std::process::id()));
        let layout = CncLayout {
            to_driver_buffer_length: 1024 + 768,
            to_clients_buffer_length: 1024 + 128,
            counters_metadata_buffer_length: 4 * 512,
            counters_values_buffer_length: 4 * 128,
            error_log_buffer_length: 1024,
        };
        {
            let cnc =
                CncFile::create(&path, &layout, 4096, 10_000_000_000, 1234, 99, 4096).unwrap();
            assert!(matches!(
                CncFile::open(&path),
                Err(CncError::NotInitialised)
            ));
            cnc.view().signal_cnc_ready(CNC_VERSION);
        }
        let cnc = CncFile::open(&path).unwrap();
        let v = cnc.view();
        assert_eq!(v.layout(), layout);
        assert_eq!(v.client_liveness_timeout_ns(), 10_000_000_000);
        assert_eq!(
            (v.start_timestamp_ms(), v.pid(), v.file_page_size()),
            (1234, 99, 4096)
        );
        assert_eq!(v.to_driver_buffer().unwrap().capacity(), 1792);
        assert_eq!(v.error_log_buffer().unwrap().capacity(), 1024);
        assert_eq!(
            v.to_clients_buffer().unwrap().as_ptr() as usize - v.buffer().as_ptr() as usize,
            128 + 1792
        );
        drop(cnc);
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn open_of_a_file_still_being_created_is_an_error_not_a_panic() {
        // A driver creates cnc.dat before sizing it (the Java driver does); a client racing
        // it must see a retryable error.
        let path = std::env::temp_dir().join(format!("aeron-cnc-empty-{}.dat", std::process::id()));
        for length in [0usize, 1, META_DATA_LENGTH - 1] {
            std::fs::write(&path, vec![0u8; length]).unwrap();
            assert!(CncFile::open(&path).is_err(), "length {length}");
        }
        let _ = std::fs::remove_file(&path);
    }
}
