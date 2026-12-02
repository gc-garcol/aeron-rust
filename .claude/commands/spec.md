---
description: Spec workflow (requirements → design → tasks → code), one phase per call
argument-hint: <feature idea> | approved | <feedback> | run task N
---

Use the Agent tool with `subagent_type: "spec"`. Pass it this prompt verbatim:

$ARGUMENTS

If the text above is only an approval, feedback, or "run task N" and does not name a feature, add to the prompt which feature it refers to: the spec being worked on in this conversation, or the only folder in `.claude/specs/`. If it is ambiguous, ask me which feature instead of calling the agent. If the text is empty, ask me what feature to build.

When the agent returns, show me its message and the path of the file it wrote or changed. Do not continue to the next phase yourself. Remind me to reply with `/spec approved`, `/spec <feedback>`, or `/spec run task N`.
