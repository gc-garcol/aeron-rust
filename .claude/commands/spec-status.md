---
description: Show progress of a Kiro spec's tasks.md
argument-hint: "[feature]"
allowed-tools: Bash(grep:*), Bash(ls:*), Read
---

Feature: `$ARGUMENTS` (default `aeron-rust-port`). If the argument is `all` or no spec matches, list `specs/*/`.

Read `specs/<feature>/tasks.md` and report, per phase:
- required tasks done / total (`- [x]` vs `- [ ]`, top-level and sub-tasks), optional (`*`) done / total separately;
- the next unticked required task (id + title) and the next checkpoint / phase gate.

Keep it to a short table plus one line for "next". Do not modify any file.
