---
description: Implement the next (or a given) task from a Kiro spec and tick it in tasks.md
argument-hint: "[feature] [task-id]"
---

Arguments: `$ARGUMENTS` — optional feature name (default `aeron-rust-port`) and optional task id (e.g. `2.4`).

Spec directory: `specs/<feature>/`. Follow the rules in AGENTS.md ("Working on a task" and "`tasks.md` format").

1. Read `tasks.md`. Pick the task:
   - If a task id was given, use it.
   - Otherwise, the first unticked task (`- [ ]`) in document order. Skip optional tasks (`- [ ]*`) unless
     the task id was given explicitly or the user asked to include optional tasks.
   - If the chosen task belongs to a later phase whose gate checkpoint (11 / 19 / 27) is not ticked, stop and say so.
2. Read every `Req N.M` the task cites in `requirements.md` and every `Property N` it cites in `design.md`,
   plus the relevant component section of `design.md`.
3. State briefly which task you are doing and its acceptance criteria, then implement it. Write tests first where
   the task or its sibling test tasks define them.
4. Verify: `cargo fmt --check`, `cargo clippy --workspace -- -D warnings`, `cargo test --workspace`
   (or the narrower crate when the workspace doesn't build yet). For a Checkpoint task, run the full suite.
5. Only if verification passes: change `[ ]` to `[x]` for that task in `tasks.md` (keep any `*`); tick the parent
   if all its non-optional sub-tasks are now ticked. Do not touch any other line.
6. Commit right away as described in AGENTS.md step 4 (`git add` only the files for this task;
   message `<feature> <task-id>: <task title>`). Do not push.
7. Report the commit hash, what changed, test results, and the next unticked task. Do not continue to the next task unprompted.
