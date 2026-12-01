@AGENTS.md

## Claude Code specifics

- Specs are Kiro-format files under `specs/` (symlinked as `.kiro/specs`); treat them exactly as described in AGENTS.md.
- Slash commands for the spec workflow:
  - `/spec-status [feature]` — show progress of a spec's `tasks.md`.
  - `/spec-task [feature] [task-id]` — implement the next (or given) task and tick it in `tasks.md`.
- Default feature when none is given: `aeron-rust-port`.
