//! Interop test suite harness, fixtures and scenarios against upstream Aeron (Req 28.2).
//!
//! - [`upstream`] downloads and builds the reference version (Java jar, C driver);
//! - [`process`] launches upstream processes and captures their logs;
//! - [`payload`] is the message scheme shared with the Java helpers in `interop/java/`.
//!
//! Scenarios live in `interop/tests/` and are `#[ignore]`d so the default
//! `cargo test --workspace` stays hermetic; run them with
//! `cargo test -p aeron-interop -- --ignored --test-threads=1`.

pub mod payload;
pub mod process;
pub mod upstream;

pub use process::{JavaMain, UpstreamProcess};
