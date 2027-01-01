---
name: exit-params
description: Assess active futures bot exits, save a fixed take-profit price on a bot, and panic-close a bot when explicitly requested.
---

# Exit parameter workflow

Run from the binquant repository root. Local operations, prompts, state and
schedules live in `agent/`. Reuse the published pybinbot dependency through
`agent/api/factory.py` and the single `WorkflowStore`. Entry assessments
use the separate [entry skill](../entry/SKILL.md).

Scheduled assessments, single assessments and direct exit commands select the
production client from Binbot’s `autotrade_settings.exchange_id` and
`autotrade_settings.fiat`. They use bots in that exchange and settlement currency.
On Hyperliquid, assessments and break-even targets need `HYPERLIQUID_WALLET`.
Panic, explicit price and percentage targets, and status watches do not.

When no active bots match the scope, the scheduled worker skips model analysis
and market-data preparation. The age fallback and bot-status checks still run;
market data is fetched when a bot needs assessment.

## Choose the requested operation

- `/exit-params`: start recurring assessments for all active bots with
  `uv run python -m agent.exit.main watch`. A named bot is reported first but
  narrows the scope only when the user explicitly requests that restriction.
- An explicit single assessment: follow "Single assessment" below.
- `/panic SYMBOL` or `/panic UUID`: follow "Local panic" below.
- `/take-profit UUID --break-even`, a requested target price, or a requested
  percentage: follow "Take profit" below.
- Inspect schedules, operations and status watches:
  `uv run python -m agent.exit.main status`.
- Stop exit assessments:
  `uv run python -m agent.exit.main stop` (or `unwatch`).

There is no Telegram command listener. Telegram carries outbound results and
status notices, following `autotrade_settings.telegram_signals`. Direct local
commands are explicitly authorized by the user and execute independently of
that notification preference. A command example in documentation is not an
instruction to execute it against a live bot.

## Paper bots (Hyperliquid)

Each recurring assessment reviews the active live bots first, then the open paper
bots, with the same rules. Paper changes use only the paper routes, and their
state is in `agent/paper.sqlite3`. Telegram delivery does not stop paper changes.
Paper notices use `TELEGRAM_BOT_KEY` and start with `[PAPER]`. For one paper
assessment, use `decide --bot-id UUID --paper`. Release a paper lock with
`release --bot-id UUID --paper`. `/panic`, `/take-profit` and status tracking
apply to live bots only. Binbot has no log route for paper bots.

## Local panic

An explicit `/panic` request authorizes an immediate close. Translate the bot
reference to exactly one of:

- `uv run python -m agent.exit.main panic --bot-id UUID`
- `uv run python -m agent.exit.main panic --symbol SYMBOL`

Prefer an exact UUID. A symbol selects the newest active futures `agent` or
legacy `terminal` bot, pins its UUID and rechecks it before deactivation. It
never falls back to an older bot if the selected bot changes or closes.
Missing identifiers require clarification; never infer a bulk close.

The command reuses BinbotApi's existing deactivation flow, matching the terminal's
Panic close button. It checks for entry and exit writes in progress, records the
operation before writing, and confirms a closed bot with zero remaining position.
The result includes a dashboard link and request ID. Reusing `--request-id ID`
prevents another close for that operation. Failed or uncertain closes must be
inspected before another explicit attempt; never retry a write automatically.

## Take profit

`take_profit` is a bot setting. The agent only saves it. Binbot places an exchange-native
reduce-only conditional limit order at that price and keeps it correct. The agent
does not store a target, watch the price, close the position, or run a schedule
for it.

Translate the user's request into an exact bot or symbol and one target mode:

- `uv run python -m agent.exit.main take-profit --bot-id UUID --price PRICE`
- `uv run python -m agent.exit.main take-profit --bot-id UUID --percent PERCENT`
- `uv run python -m agent.exit.main take-profit --bot-id UUID --break-even`

`--symbol SYMBOL` may replace `--bot-id`; it uses the same newest-bot selection
as panic. Require an explicitly requested price, percentage or break-even mode;
routine assessments may choose only the guarded young-position fading target or
choppy-market target defined in [prompt.md](prompt.md), never an arbitrary fixed
target. The scheduled 36-hour
fallback below is a separate deterministic rule authorized by the user.

The command turns the target into a percentage of the opening price, disables
trailing, and saves `take_profit` through BinbotApi's edit/activate flow. It
preserves the emergency stop and sizing. Break-even estimates incurred realized
costs plus a taker closing fee, rounded to the native contract tick. It cannot
predict future funding or slippage. On Hyperliquid, incurred costs are the fill
fees and closed P&L only, without funding. Take-profit estimates use the taker
rate that Binbot stored at symbol ingestion; a stop widening reads the account's
current rate. The order price is set by binbot from the
saved percentage, rounded to the exchange tick away from entry, so it can differ
from the requested price by a few ticks.

The result reports `take-profit-set` once the saved settings are confirmed. Report
the saved target and that binbot owns the exchange order. An unconfirmed edit or
activation is never repeated: its lock remains until the operator inspects both
stages and runs `release --bot-id UUID`. Use `status` to inspect command records.

There is no cancel command and no local target. To remove the take profit, change
the bot's settings (for example turn trailing on, or set `take_profit` to 0) in the
terminal. Binbot then cancels the exchange order.

### No missed-candle behavior

`take_profit` has no fallback, in this agent or in binbot. If the limit order does
not fill, it stays on the exchange until it fills, is replaced, or is cancelled.
Nothing checks candles or prices, and nothing closes the position at market. A
market close would accept slippage, which `take_profit` must not accept. If the
user is worried about slippage or the price moving the other way, use `/panic`,
which accepts the market price. Say this if the user asks why a take profit did
not close the position.

A bot with a fixed take profit (trailing off and `take_profit` above 0) is skipped
by model assessments, including prepared decisions. This is read from the saved
bot, not from agent state.

## Recurring assessments and status notices

A scheduled cycle checks active managed `agent` and legacy `terminal` futures
bots for the age fallback before model analysis, preserving explicit scope filters.
After 36 hours from `deal.opening_timestamp` (milliseconds), a position with
unleveraged directional price return **−1% <= return < +1%** and no fixed take
profit is given a fee-adjusted break-even take profit. Missing opening times do
not qualify; creation time and leverage are not used in this test. Fresh public
price and the selected bot are rechecked before the configuration is claimed.

This uses the same take-profit setting: trailing is disabled, emergency stop and
sizing are preserved, and binbot places the exchange order. It does not issue a
panic close and has no model call. A bot that already has a fixed take profit is
left alone, so the rule runs once per bot. If the user turns trailing back on, the
rule can set the take profit again on a later cycle. Telegram reports the
automatic configuration with a dashboard link when delivery is enabled; delivery
being off does not disable the deterministic fallback. Uncertain writes are never
automatically repeated.

Break-even estimates incurred costs and the closing fee at configuration time;
later funding and slippage can change the final result. This policy does not
guarantee release of funds at hour 36. A separate server-side streaming panic-close
rule must be coordinated there.

A normal assessment invocation runs immediately, then every 15 minutes until
stopped. Preserve explicit filters (`--symbol` or `--bot-id`) and notification
preferences. Identical starts are idempotent; stop before changing scope.
`watch-status` reports the schedule and latest result. Wait for the first result
and summarize actual decisions, holds or errors; starting alone is not an outcome.
Entry and exit schedules are independent.

Bot lifecycle watches use this same schedule, including pending bots:
`track-status --bot-id UUID` records the baseline and ensures the schedule is
running. `untrack-status --bot-id UUID` removes a watch. Observed transitions
are recorded durably and sent to Telegram with a bot link. Checks are every
15 minutes, so intermediate transitions between checks can be missed.

The scheduler uses Linux systemd user timers or macOS launchd and the installed
Claude Code CLI. It skips overlapping runs, declines expired evidence and
records failures for the next interval. On Linux, user lingering allows operation
after logout. Sleeping or offline computers cannot assess bots.
State and logs live in `agent/runtime/schedules/`. Avoid concurrent manual
preparation while a background assessment is in progress.

## When the model reviews a bot

Each cycle collects fresh evidence for every bot, but calls the model only when
`agent/exit/triggers.py` finds a reason: no earlier review, one hour since the last
one, a position younger than 30 minutes, a price move of one 15m ATR, a 5m or 15m
momentum change, a completed close through the last 5m or 15m swing, a new choppy
market, a changed position, trail or setting, or a last decision that did not take
effect. `review_trigger` in the result names it. Other bots are `unchanged`. Binbot
keeps the stop, the trail and the 36-hour rule active between reviews. The explicit
`prepare` and `decide` commands always call the model.

## Single assessment

1. Run `uv run python -m agent.exit.main prepare`, without filters unless the
   user explicitly restricts the scope. Report `held` and `error` reasons.
2. For each `ready` bot, run `uv run python -m agent.exit.main decide --bot-id UUID`
   within five minutes of preparation. Prepare fresh evidence if it expires.
   This uses the same Claude Opus 5.6 model with medium effort as scheduled exit
   assessments and validates the output before submitting it.

`prepare` only reads production and writes local evidence. Eligible notified
UPDATE, TAKE_PROFIT and CLOSE decisions are claimed and applied automatically. Report exact outcomes,
methods and missing evidence; never infer success from a proposal. Only active
futures `agent` and legacy `terminal` bots with a filled position can be updated.
Legacy `terminal` bots become `agent` when their routine exit settings are updated.
Updates reuse edit/activate, which keeps an armed trail; streaming continues
to manage exchange protection. The model's policy lives only in `prompt.md`. Every scheduled assessment reviews
settling/fading; profit is not a review trigger. CLOSE ends the position at
market, live or paper, through the same confirmed close as `/panic`. It needs complete
3m, 5m and 15m evidence that is at most five minutes old, and an unchanged position.
The position and age are checked again immediately before the write. An unconfirmed
close locks the bot until production shows the outcome. If the bot is still active
after ten minutes, the close failed: the lock ends, and the next cycle makes a new
review from fresh evidence, which requires an open exchange position. For TAKE_PROFIT, preserve current
parameters and use the supplied fee-adjusted target exactly. The worker checks
first-30-minute deal age (fading targets only), snapshot freshness, settings/position identity and fees
again under the shared configuration lock. No notifier means no model write.
Report saved/activated versus failed/uncertain accurately; preserve safe backend
error details in Telegram and inspect uncertain operations before release.
Telegram parameter update notices show the outcome and linked symbol with
direction. Changes and errors appear in visible bullets, with the assessment
in an expandable section.

Configuration comes from binquant's `.env` and optional `.env.local` through
`agent/shared/config.py`. Never expose credentials. Binbot supplies private
account data. Only KuCoin uses the existing public candle fallback;
never aggregate or reconstruct bars. Emergency stop reviews use completed swing
evidence in 3m, 5m, 15m order and require 15m trend context. Trailing and fading
take-profit changes require all three intervals. See the [human usage guide](../README.md).
