---
name: take-profit
description: Configure a user-requested fixed exit price, percentage or fee-adjusted break-even target for one managed futures bot, monitored by the local exit schedule.
---

Read [the exit workflow](../../../agent/exit/SKILL.md) and follow its "Local take
profit" operation for the explicitly requested bot and target. Report the saved
target, initial check result and 15-minute monitoring interval. Explain that a
local observed-price check is not a resting exchange order. Require a target mode
if the user has not supplied one. Do not start a Telegram listener.
