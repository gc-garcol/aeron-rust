# Archive purging and truncation example

The two ways to delete data of a recording, after
[Purging and truncation](https://aeron.io/docs/aeron-archive/purging-and-truncation/) in the Aeron documentation:

| | Purging | Truncation |
|---|---------|------------|
| Deletes | The start: whole segment files | The end: everything after a position |
| Typical use | Keep only recent data | Go back to a known good message |
| While recording | Yes | No, only a stopped recording |
| Position | The start of a segment | The end of a message |
| Call | `AeronArchive::purge_segments` | `AeronArchive::truncate_recording` |

## Run it

At the repository root:

```sh
cargo run --manifest-path examples/archive-purge/Cargo.toml
```

It records 10 MiB and purges on the way to keep the last 4 MiB, then truncates the recording after a message. It replays
what is left to show which messages those are:

```text
purging: keep the last 4 MiB while recording
  at message 5000: deleted 1 segment, the recording starts at 1 MiB
  ...
  at message 9000: deleted 1 segment, the recording starts at 5 MiB
  not at the start of a segment: ... newStartPosition=7340064 is not a segment boundary
  recorded 9921 messages up to position 10486816, has 4961 to 9921
  files: 0-5242880.rec 0-6291456.rec 0-7340032.rec 0-8388608.rec 0-9437184.rec 0-10485760.rec
truncation: delete all after message 7936
  stops at position 8387584, has 4961 to 7936
  files: 0-5242880.rec 0-6291456.rec 0-7340032.rec
```

The driver and the archive are in `target/archive-purge`. Each run deletes the recordings of the one before.

## What matters

- **Purging works in whole segments**, so the segment length decides how closely a recording can be kept to a size. The
  default is 128 MiB; this example sets `ArchiveContext::segment_file_length` to 1 MiB. It is a power of two and at least
  the term length.
- **`purge_to_length`** ([`src/lib.rs`](src/lib.rs)) takes the position that is `max_length` before the end and rounds it
  down to the start of its segment with `segment_file_base_position`. What stays is at least `max_length`, and less than a
  segment more. The code on the documentation page counts in megabytes instead, which is right for segments of 1 MiB.
- **A replay blocks purging.** The archive refuses to purge a recording while any replay of it is active.
- **Positions do not change.** After a purge the recording starts at a later position. Ask with `get_start_position`: a
  replay from position 0 fails then. `ReplayParams::default()` starts at the first position there is.
- **Both are final.** To keep the old segments elsewhere, detach them with `detach_segments` and move the files.

## Tests

```sh
cargo test --manifest-path examples/archive-purge/Cargo.toml
```

checks the files and replays what is left, after purging a recording in progress and after truncating a stopped one.
