//! The member's node state file: the highest candidate term id it voted in, which must
//! survive restarts so a member never votes twice in a term (`NodeStateFile`, Req 22.5).
//!
//! Deviation: upstream 1.53.0 stores an SBE `NodeStateHeader` + `CandidateTerm` in
//! `node-state.dat`; this port keeps the same file name with a minimal little-endian layout
//! (magic, version, candidate term id, timestamp, log position). Upstream tools do not read
//! it, so it is not part of the interop surface.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

/// File name in the cluster directory.
pub const NODE_STATE_FILE_NAME: &str = "node-state.dat";
const MAGIC: u32 = 0x4E53_5246; // "FRSN"
const VERSION: u32 = 1;
const LENGTH: usize = 32;

/// The candidate term a member voted in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CandidateTerm {
    pub candidate_term_id: i64,
    pub timestamp: i64,
    pub log_position: i64,
}

/// `node-state.dat`, written through on every change.
#[derive(Debug)]
pub struct NodeStateFile {
    file: File,
    candidate: CandidateTerm,
}

impl NodeStateFile {
    /// Opens (or creates) the file in `dir`.
    pub fn open(dir: &Path) -> io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join(NODE_STATE_FILE_NAME))?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        let candidate = if bytes.len() >= LENGTH
            && u32::from_le_bytes(bytes[0..4].try_into().expect("4 bytes")) == MAGIC
        {
            let at = |o: usize| i64::from_le_bytes(bytes[o..o + 8].try_into().expect("8 bytes"));
            CandidateTerm {
                candidate_term_id: at(8),
                timestamp: at(16),
                log_position: at(24),
            }
        } else {
            CandidateTerm {
                candidate_term_id: -1,
                timestamp: -1,
                log_position: -1,
            }
        };
        let mut state = Self { file, candidate };
        state.write()?;
        Ok(state)
    }

    pub fn candidate_term(&self) -> CandidateTerm {
        self.candidate
    }

    /// Records a candidate term and syncs it to disk.
    pub fn update_candidate_term(
        &mut self,
        candidate_term_id: i64,
        log_position: i64,
        timestamp: i64,
    ) -> io::Result<()> {
        self.candidate = CandidateTerm {
            candidate_term_id,
            timestamp,
            log_position,
        };
        self.write()
    }

    fn write(&mut self) -> io::Result<()> {
        let mut bytes = Vec::with_capacity(LENGTH);
        bytes.extend_from_slice(&MAGIC.to_le_bytes());
        bytes.extend_from_slice(&VERSION.to_le_bytes());
        bytes.extend_from_slice(&self.candidate.candidate_term_id.to_le_bytes());
        bytes.extend_from_slice(&self.candidate.timestamp.to_le_bytes());
        bytes.extend_from_slice(&self.candidate.log_position.to_le_bytes());
        self.file.seek(SeekFrom::Start(0))?;
        self.file.write_all(&bytes)?;
        self.file.sync_data()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn candidate_term_survives_reopen() {
        let dir = std::env::temp_dir().join(format!("node-state-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut f = NodeStateFile::open(&dir).unwrap();
        assert_eq!(f.candidate_term().candidate_term_id, -1);
        f.update_candidate_term(7, 4096, 123).unwrap();
        drop(f);
        let f = NodeStateFile::open(&dir).unwrap();
        assert_eq!(
            f.candidate_term(),
            CandidateTerm {
                candidate_term_id: 7,
                timestamp: 123,
                log_position: 4096
            }
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
