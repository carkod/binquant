---
name: panic
description: Immediately panic-close one managed futures bot when the user explicitly requests /panic with a bot UUID or symbol.
disable-model-invocation: true
---

Read [the exit workflow](../../../agent/exit/SKILL.md) and follow its "Local panic"
operation. Run the command once for the explicitly requested bot. Report the
confirmed result or uncertainty and dashboard link. Do not start an assessment
or Telegram listener. A missing bot reference requires clarification.
