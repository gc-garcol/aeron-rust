//! Records 10 MiB and never keeps more than about 4, then cuts off the end.

use std::path::Path;

use aeron_archive::segment::list_segments;
use archive_purge_example::{
    numbers, purge_to_length, truncate_after, ArchivingDriver, Result, Writer, MIB,
};

const MAX_LENGTH: i64 = 4 * MIB;
const TOTAL_LENGTH: i64 = 10 * MIB;

fn main() -> Result<()> {
    let dir = Path::new("target/archive-purge");
    let driver = ArchivingDriver::launch(dir)?;
    let mut archive = driver.client()?;
    let mut writer = Writer::start(&mut archive)?;
    let id = writer.recording_id;
    let files = || -> Result<Vec<String>> {
        let segments = list_segments(&dir.join("archive"), id)?;
        let names = segments.iter().filter_map(|(_, path)| path.file_name());
        Ok(names.map(|n| n.to_string_lossy().into_owned()).collect())
    };

    println!(
        "purging: keep the last {} MiB while recording",
        MAX_LENGTH / MIB
    );
    let mut middle = (0, 0);
    while writer.position < TOTAL_LENGTH {
        writer.write()?;
        if writer.position < 8 * MIB {
            middle = (writer.last, writer.position);
        }
        // An application would check now and then, not after every so many messages.
        if writer.last % 500 == 0 {
            if let Some(purged) = purge_to_length(&mut archive, id, MAX_LENGTH)? {
                println!(
                    "  at message {}: deleted {} segment, the recording starts at {} MiB",
                    writer.last,
                    purged.segments,
                    purged.start_position / MIB
                );
            }
        }
    }
    // Only the start of a segment will do.
    if let Err(error) = archive.purge_segments(id, 7 * MIB + 32) {
        println!("  not at the start of a segment: {error}");
    }
    let (position, last) = (writer.position, writer.last);
    writer.finish(&mut archive)?;
    let (first, _) = numbers(&mut archive, id)?;
    println!("  recorded {last} messages up to position {position}, has {first} to {last}");
    println!("  files: {}", files()?.join(" "));

    println!("truncation: delete all after message {}", middle.0);
    truncate_after(&mut archive, id, middle.1)?;
    let (first, last) = numbers(&mut archive, id)?;
    println!(
        "  stops at position {}, has {first} to {last}",
        archive.get_stop_position(id)?
    );
    println!("  files: {}", files()?.join(" "));
    Ok(())
}
