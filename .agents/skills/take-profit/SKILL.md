---
name: take-profit
description: Save a user-requested fixed exit price, percentage or fee-adjusted break-even take profit on one managed futures bot. Binbot places the exchange limit order.
disable-model-invocation: true
---

Read [the exit workflow](../../../agent/exit/SKILL.md) and follow its "Take
profit" operation for the explicitly requested bot and target. Report the saved
take profit. Explain that binbot places a resting limit order on the configured exchange, that the
agent does not monitor it, and that there is no missed-candle or market-close
behavior: if slippage is the concern, use `/panic`. Require a target mode if the
user has not supplied one. Do not start a Telegram listener or a schedule.
