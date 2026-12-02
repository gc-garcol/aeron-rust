---
description: Investigate, find the root cause, fix with a regression test, verify
argument-hint: <bug description, error message or steps to reproduce>
---

Use the Agent tool with `subagent_type: "bugfix"`. Pass it this prompt verbatim:

$ARGUMENTS

If the text above is empty, ask me to describe the bug instead of calling the agent.

When the agent returns, show me its report: the root cause, what changed, the regression test, and the verification results. If it says it is blocked or needs information, show me its question.
