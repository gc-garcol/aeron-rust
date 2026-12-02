---
description: Read-only implementation plan, no file changes
argument-hint: <what to plan>
---

Use the Agent tool with `subagent_type: "plan"`. Pass it this prompt verbatim:

$ARGUMENTS

If the text above is empty, ask me what to plan instead of calling the agent.

When the agent returns, show me the plan in full. Do not start implementing it.
