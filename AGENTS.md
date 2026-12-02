# Aeron Rust Port — Agent Guide

Shared instructions for every coding agent working in this repo (Kiro, Claude Code, others).
Tool-specific files (`CLAUDE.md`, `.claude/`, `.kiro/`) only add to this file; they must not contradict it.

## Specs are the source of truth

All specs live in **`specs/<feature>/`** at the repo root — the single canonical location for every tool.
`.kiro/specs` is a symlink to `../specs` so Kiro sees the same files (and new Kiro specs land in `specs/`).
Always use the `specs/` path; never replace the symlink with a real directory or copy specs elsewhere.

| File | Purpose |
|------|---------|
| `requirements.md` | Glossary + numbered requirements with acceptance criteria (EARS style). Referenced as `Req N.M`. |
| `design.md` | Architecture, components, data models, and numbered **Correctness Properties** (`Property N`). |
| `tasks.md` | Implementation checklist. Each task cites `_Requirements: N.M_` and/or `**Property N**`. |
| `.config.kiro` | Kiro metadata. Do not edit or delete. |

Current specs:
- `specs/aeron-rust-port/` — port of Aeron Transport, Archive, Cluster to Rust (3 gated phases).

## Working on a task

1. Read the task in `tasks.md`, then the `Req` items and `Property` items it cites in `requirements.md` / `design.md`.
2. Do one task (or one sub-task) at a time. Do not start work belonging to a later task.
3. Run `scripts/gate.sh` (fmt, clippy `-D warnings`, build, tests — the CI `check` job). A task is done only
   when the gate passes and the task's own tests pass; see "Definition of Done" in `tasks.md`.
   If anything fails, fix it and rerun the full gate until it is green. Only then tick it in `tasks.md`.
4. **Commit immediately**, one commit per task, before starting anything else:
   - Include the code, the tests and the `tasks.md` tick in the same commit; nothing unrelated.
   - Message: `<feature> <task-id>: <task title>` — e.g. `aeron-rust-port 2.1: Implement AtomicBuffer` —
     with the cited `Req`/`Property` ids in the body.
   - Never commit a task whose verification failed; don't tick it either.
5. **Push** the commit to `origin main` right after committing (`git push origin main`), then check the CI run
   (`gh run list --branch main --limit 1`, or without `gh`:
   `curl -s 'https://api.github.com/repos/gc-garcol/aeron-rust/actions/runs?branch=main&per_page=1'`). A red CI run is fixed in a follow-up commit before the next task.

### `tasks.md` format (shared with Kiro — keep it exact)

- `- [ ] 2.1 Title` → not done; `- [x] 2.1 Title` → done. Only change the character inside the brackets.
- `- [ ]* 2.2 Title` → **optional** task (usually tests). Keep the `*` when ticking: `- [x]* 2.2 Title`.
- A parent task is ticked only when all of its non-optional sub-tasks are ticked.
- Do not renumber, reorder, reword or delete tasks. If the plan must change, update `design.md`/`requirements.md`
  first, then adjust `tasks.md`, and say so explicitly.
- **Checkpoint** tasks (4, 8, 11, 16, 19, 23, 27) are gates: stop and run the full test suite.
  11, 19, 27 are phase gates — never start the next phase before the gate passes (Req 1.5).

## Project conventions (from design.md)

- Goal is wire-protocol and file-format **interop** with upstream Aeron `1.53.0`, not line-by-line translation.
- Rust stable `1.100.1`, no nightly, no async runtime on the hot path.
- Shared-memory layouts use explicit verified offsets, little-endian; never rely on `#[repr(Rust)]` field order.
- Every `unsafe` block has a `// SAFETY:` comment (enforced by clippy `undocumented_unsafe_blocks`).
- Property tests use `proptest`, ≥ 100 cases, tagged
  `// Feature: aeron-rust-port, Property {N}: {property_text}`.
- CI gate (`scripts/gate.sh`): `cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`,
  `cargo build --workspace`, `cargo test --workspace`. Interop tasks also run the ignored interop suite.
