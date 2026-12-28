# Releases and Versioning

- All crates share one version and are released together as the git tag `vX.Y.Z`.
- [Semantic Versioning](https://semver.org): while `0.x`, a minor release (`0.2.0`) may break the API;
  patch releases (`0.1.1`) do not.
- Changes per release: [CHANGELOG](https://github.com/gc-garcol/aeron-rust/blob/main/CHANGELOG.md)
  and [GitHub Releases](https://github.com/gc-garcol/aeron-rust/releases).

## Upgrading

Change the `tag` of every aeron crate in your `Cargo.toml` at once, then `cargo update -p aeron-client`
(any one of them refreshes the shared git checkout). Mixing tags pulls two copies of the workspace.

## Cutting a release (maintainers)

1. Add the changes under `## [Unreleased]` in `CHANGELOG.md` as they land.
2. On an up-to-date, clean `main`: `scripts/release.sh 0.2.0`.
   It sets the version, points the docs at `v0.2.0`, moves the notes under the version, runs the
   gate, commits, tags and pushes.
3. The `Release` workflow turns the tag into a GitHub Release with the CHANGELOG notes.
4. Move `examples/rfq/release` to the new tag: change `tag` in its `Cargo.toml`, run
   `cargo test --manifest-path examples/rfq/release/Cargo.toml` and commit it with its `Cargo.lock`.
5. `scripts/publish-wiki.sh` updates this wiki from `docs/wiki/`.
