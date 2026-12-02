---
description: Generate requirements, design and tasks in one pass
argument-hint: <feature idea>
---

Use the Agent tool with `subagent_type: "quick-spec"`. Pass it this prompt verbatim:

$ARGUMENTS

If the text above is empty, ask me what feature to spec instead of calling the agent.

If the agent returns clarifying questions, show them to me. After I answer, call the same agent again with the original request plus my answers.

When it finishes, show me the paths of the spec files it wrote and its summary. To implement the tasks, I can run `/spec approved`.
