//! A member from a backup: puts the copy a [`ClusterBackup`](super::ClusterBackup) made into the
//! directories of a member that has none.
//!
//! Upstream starts a restored member on the backup's archive and cluster directories too. This
//! copies them, so one backup can seed several members and can go on afterwards.
//!
//! - **Replacing a member that lost its disk**: restore into its directory and launch it with the
//!   same member id and endpoints. It has the log up to where the backup stopped and gets the
//!   rest from the leader. Do this while the cluster has a leader: the lost member may have
//!   voted and acknowledged log entries that the restored one does not remember, so until it has
//!   caught up it must not be needed for a majority.
//! - **A new cluster**: restore into the directory of every member, then launch them, with any
//!   endpoints. The old cluster must not run any more: from here on the two would differ.
//!
//! The member must be launched with [`fresh`](super::ClusterNodeConfig::fresh) off, as a fresh
//! member deletes its directories first. The members of a cluster are fixed, so a backup cannot
//! add a member to a running one.

use std::fs::{self, File};
use std::path::Path;
use std::time::Duration;

use aeron_archive::mark_file;
use aeron_sbe::archive_mark::MarkFileHeader;

use crate::recording_log::{RecordingLog, CONSENSUS_MODULE_SERVICE_ID};

/// An archive that signalled activity within this time is taken for running
/// (`ArchiveMarkFile` liveness timeout).
const LIVENESS_TIMEOUT: Duration = Duration::from_secs(10);
/// Holds the copy until it is complete.
const PARTIAL_DIR: &str = "restore.partial";

/// Why a member was not restored.
#[derive(Debug, thiserror::Error)]
pub enum RestoreError {
    #[error("{0}")]
    Io(#[from] std::io::Error),
    #[error("no backup in {0}")]
    NoBackup(String),
    #[error("{0} is in use: stop the backup first (after a crash, wait 10 seconds)")]
    InUse(String),
    #[error("{0} already has a member's data: move it away first")]
    NotEmpty(String),
}

/// What a restored member starts with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoredMember {
    /// The last leadership term the backup knew of.
    pub leadership_term_id: i64,
    /// Log position of the latest snapshot; the services replay the log from there.
    pub snapshot_position: Option<i64>,
    /// Bytes copied.
    pub length: u64,
}

fn is_running(archive_dir: &Path) -> bool {
    let Ok(bytes) = fs::read(archive_dir.join(mark_file::FILENAME)) else {
        return false;
    };
    MarkFileHeader::decode(&bytes).is_ok_and(|h| {
        let age_ms = super::now_ns() / 1_000_000 - h.activity_timestamp;
        h.activity_timestamp >= 0 && age_ms < LIVENESS_TIMEOUT.as_millis() as i64
    })
}

fn copy_file(from: &Path, to: &Path) -> std::io::Result<u64> {
    let length = fs::copy(from, to)?;
    File::open(to)?.sync_all()?;
    Ok(length)
}

/// Copies the backup in `backup_dir` into `member_dir`, a member's base directory. The backup
/// must be stopped and the member must have no archive or cluster directory yet. An interrupted
/// restore leaves nothing a member could start from; it is done again from the start.
pub fn restore_member(
    backup_dir: &Path,
    member_dir: &Path,
) -> Result<RestoredMember, RestoreError> {
    let no_backup = || RestoreError::NoBackup(backup_dir.display().to_string());
    let source_archive = backup_dir.join("archive");
    let source_cluster = backup_dir.join("cluster");
    if !source_archive.is_dir() || !source_cluster.is_dir() {
        return Err(no_backup());
    }
    if is_running(&source_archive) {
        return Err(RestoreError::InUse(backup_dir.display().to_string()));
    }
    let log = RecordingLog::open(&source_cluster, false).map_err(|_| no_backup())?;
    let leadership_term_id = log
        .find_last_term()
        .ok_or_else(no_backup)?
        .leadership_term_id;
    let snapshot_position = log
        .get_latest_snapshot(CONSENSUS_MODULE_SERVICE_ID)
        .map(|s| s.log_position);

    let archive_dir = member_dir.join("archive");
    let cluster_dir = member_dir.join("cluster");
    let partial = member_dir.join(PARTIAL_DIR);
    // The cluster directory comes last: without it, what is there is from an interrupted restore.
    if partial.exists() && !cluster_dir.exists() {
        fs::remove_dir_all(&partial)?;
        if archive_dir.exists() {
            fs::remove_dir_all(&archive_dir)?;
        }
    }
    if archive_dir.exists() || cluster_dir.exists() {
        return Err(RestoreError::NotEmpty(member_dir.display().to_string()));
    }

    let (partial_archive, partial_cluster) = (partial.join("archive"), partial.join("cluster"));
    fs::create_dir_all(&partial_archive)?;
    fs::create_dir_all(&partial_cluster)?;
    let mut length = 0;
    for entry in fs::read_dir(&source_archive)? {
        let entry = entry?;
        // The mark file is the backup's own; the member's archive writes another.
        if entry.file_type()?.is_file() && entry.file_name() != mark_file::FILENAME {
            length += copy_file(&entry.path(), &partial_archive.join(entry.file_name()))?;
        }
    }
    let log_name = log.path().file_name().ok_or_else(no_backup)?;
    length += copy_file(log.path(), &partial_cluster.join(log_name))?;
    fs::rename(&partial_archive, &archive_dir)?;
    fs::rename(&partial_cluster, &cluster_dir)?;
    fs::remove_dir_all(&partial)?;
    Ok(RestoredMember {
        leadership_term_id,
        snapshot_position,
        length,
    })
}
