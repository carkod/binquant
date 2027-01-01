# Trading agent skills

```mermaid
flowchart TD
    Entry["entry/main.py — recommendations"] --> Config["shared/config.py"]
    Exit["exit/main.py — exits and local commands"] --> Config
    Config --> Environment["binquant .env, optional .env.local and process environment"]
    Entry --> Shared["api/factory.py and shared/context.py"]
    Exit --> Shared
    Shared --> API["Binbot production API"]
    Shared --> Exchange["KuCoin or Hyperliquid public market data, through pybinbot"]
    Entry --> Store["shared/store.py — WorkflowStore"]
    Store --> EntryDB["entry.sqlite3 — ranking observations and decisions"]
    Entry -->|recommendations| Delivery["shared/telegram_notifications.py"]
    Delivery --> Telegram["Telegram"]
    Exit --> Store
    Store --> ExitDB["state.sqlite3 — exit proposals and decisions"]
    Exit -->|proposals| Delivery
    Commandline["Codex or Claude Code /panic and /take-profit"] --> Commands["exit/commands.py"]
    Commands -->|deactivate or edit/activate bot| Shared
    Exit -->|guarded model take profit| Commands
    Entry -->|open bot| Shared
    Exit -->|Update deal| Shared
    API --> Binbot["Binbot native orders, streaming protection and fills"]
```

Read [entry/SKILL.md](entry/SKILL.md) for `/entry-strategies` and
[exit/SKILL.md](exit/SKILL.md) for `/exit-params`. Each skill is independently
triggered; running one never runs the other. Repository-wide routing remains
in the top-level `AGENTS.md`. Both skills use production API evidence, public
market data from the exchange set in Binbot (KuCoin or Hyperliquid), and the same
`.env` configuration. Shared agent helpers stay in `agent/shared/`, without
coupling the local tool to binquant's service configuration.

## Staging and production

Each checkout calls the Binbot that its own `.env` names. Production runs from
`binquant`. Staging runs from `binquant-staging` and needs `ENV=staging` with the
staging `BINBOT_API_BASE` and credentials. With `ENV=staging`, schedules are named
`binquant-staging-…` and Telegram messages start with `[STAGING]`. The agent
refuses to start when staging points at the production API, or when the
`binquant-staging` checkout does not set `ENV=staging`.

Use these commands to run the local skills.

| Command | What it does |
| --- | --- |
| `/entry-strategies` | Finds potential long or short entries from fresh market evidence and sends compact Telegram notices. Eligible entries are applied automatically after production checks. |
| `/exit-params` | Assesses active futures bots and sends notices when exit parameters change. Eligible updates are applied automatically after production checks. |
| [`/watchers`](../.agents/skills/watchers/SKILL.md) | Starts, stops, restarts or checks both background schedules. |
| [`/pnl-review`](../.agents/skills/pnl-review/SKILL.md) | Matches entry notice scores to completed live or paper bot P&L and proposes score changes. Defaults to the last seven days. Accepts a Telegram Desktop JSON export for delivery verification. |

`/entry-strategies` can be narrowed to a symbol, for example
`/entry-strategies SOLUSDTM`. `/exit-params` always assesses all active bots; a
symbol or bot UUID in the request does not narrow it. To restrict it, say so
explicitly, for example "only FOLKSUSDTM".

Run `/panic SYMBOL` or `/panic UUID` in Codex or Claude Code to close the selected managed bot
immediately. Run `/take-profit UUID --break-even`, `--price PRICE` or
`--percent PERCENT` to disable trailing and save a fixed take profit. Thin
slash-command routers under `.agents/skills` point to the exit workflow. Claude
Code finds them through the links in `.claude/skills`, which also holds the routers
for `/entry-strategies` and `/exit-params`.

The corresponding terminal commands are:

```sh
uv run python -m agent.exit.main panic --bot-id UUID
uv run python -m agent.exit.main take-profit --bot-id UUID --break-even
uv run python -m agent.exit.main take-profit --bot-id UUID --price PRICE
```

The take-profit command only saves the setting: it turns the target into a
percentage of the opening price, disables trailing, and activates the bot through
BinbotApi. Binbot then places an exchange-native reduce-only conditional limit order at that
price and keeps it correct. The agent stores no target, checks no prices, and does
not need a schedule for it. The order fills at the target or better; fees and
future funding can change the realized result. To remove a take profit, change the
bot in the terminal (for example turn trailing on); binbot then cancels the order.

`take_profit` has no missed-candle behavior. If the limit order does not fill, it
stays on the exchange until it fills, is replaced, or is cancelled. Neither the
agent nor binbot closes the position at market. This is deliberate: a market close
would accept slippage. If slippage or an adverse move is the concern, use `/panic`.
Bots with a fixed take profit (trailing off, `take_profit` above 0) are skipped by
model assessments.

There is no Telegram command listener. Outbound result messages remain enabled
by the account preference. `track-status --bot-id UUID` observes lifecycle changes
on the same 15-minute exit schedule, including pending bots. `status` lists
operations. Inspect production before using `release --bot-id UUID`
for an unconfirmed or stranded write; never automatically repeat a close. Unconfirmed
take-profit configuration has its own persisted operation kind and cannot be
released by the close reconciler's grace period. Inspect the saved settings and
exchange protection, then explicitly release before setting the take profit again.
The SQLite schema migrates existing records to version 2; ambiguous old local
operations stay locked rather than being assumed to be closes.

Invoking either skill starts its own background schedule: assess immediately,
then every 15 minutes until you ask to stop that skill. An explicit symbol or bot
filter is retained. Ask "stop entry-strategies", "stop exit-params", or "stop both
skills" to stop the corresponding schedules. Stopping the exit schedule also stops the age fallback and status checks.

Entry decisions choose between immediate execution and a specific-price
conditional limit. Immediate entries send no entry price to Binbot; the fresh
quote is only a reference for sizing and the stop percentage. Conditional limits
can wait for a pullback and optionally specify an expiry deadline. When the
deadline is omitted, Binbot uses its default. The assessment must still be
fresh when submitted. Telegram shows the saved expiry for submitted limits.
Telegram shows the mode, limit or quote reference, and estimated stop. Both
modes calculate the final stop from the actual fill and saved stop percentage.

Scheduled assessments use macOS launchd or a Linux systemd user timer, the
installed Claude Code CLI, and this computer awake and online. The CLI must be
logged in to a Claude plan with `claude auth login --claudeai`. It uses that plan's
limits, which scheduled and interactive use share. The runner checks this before each
decision: a `--console` login or no login is recorded as `ClaudePlanLoginRequired`,
and no model request is sent. Linux timers can continue after logout when user
lingering is enabled,
and catch up one missed run after the host resumes. They cannot assess while
the host is asleep. Both schedulers use the existing prompt, schema, production
client and decision validation. Overlapping runs are skipped; expired evidence
and failures wait for the next fresh assessment. A run is bounded: every
production request times out (5 s to connect, 30 s to read), and a read that loses
its connection is retried twice with a short backoff (writes and read timeouts
are never retried). An assessment stops after 10 minutes and is recorded as
`AssessmentTimeout`, the process then exits without waiting for worker threads,
and a watchdog ends it after 11 minutes if even that fails. The systemd unit also
sets `TimeoutStartSec`; an installed unit keeps its old text until the schedule
is restarted with `unwatch` then `watch`. A schedule also keeps the `PATH` of the
shell that started it. After you install or move the Claude Code CLI, stop each
schedule and start it again from a shell that finds `claude`; a service restart or
the "Agent deployment" workflow does not update the `PATH`.

Each workflow also writes `agent/runtime/logs/entry.log` or `exit.log`: run
start and finish with request counts, and every retried, failed, cancelled or
slow (5 s or more) read, by method and endpoint path only (never a query
string, host or token). The file rotates every Monday at 00:00 UTC and keeps
eight weeks. Each run's result JSON includes `request_stats`. Telegram signal delivery follows
Binbot's `autotrade_settings.telegram_signals`: only explicit `false` disables
delivery; other values enable it. Local results include the decisions and reasons.

| Operation | Entry | Exit |
| --- | --- | --- |
| Start now and every 15 minutes | `uv run python -m agent.entry.main watch` | `uv run python -m agent.exit.main watch` |
| Stop assessments | `uv run python -m agent.entry.main stop` | `uv run python -m agent.exit.main unwatch` |
| Inspect schedule and latest result | `uv run python -m agent.entry.main status` | `uv run python -m agent.exit.main watch-status` |

Use `--symbol SYMBOL` on either `watch`, or `--bot-id UUID` on exit `watch`,
to restrict the scope; exit `watch` assesses all active bots without them.
The legacy `--notify` option is accepted but does not override the account setting.
Each entry cycle validates and saves the latest fastest-mover ranking to preserve
continuity, even when funds are low or unavailable. Candidate preparation and each
live entry submission first check available funds
against the configured base order margin. Insufficient or unavailable funds produce
a local hold without model tokens (this is to save token usage) or Telegram messages;
the next cycle rechecks.
Stale or unavailable rankings do not hide a funds hold. For funded accounts,
ranking failures still block candidate preparation, and invalid snapshots are never saved.
Exit cycles with no active bots in scope also skip model and market-data preparation,
while the age fallback and bot-status checks continue.
Scheduled exits switch managed positions aged at least 36 hours with unleveraged
price returns from −1% inclusive to +1% exclusive to a fee-adjusted break-even
take profit. This disables trailing and saves the setting; binbot places the
exchange limit order. There is no model call and no panic close, and a bot that
already has a fixed take profit is left alone. A separate streaming age-based
panic-close rule must be coordinated in that service.
Entry messages show the score beneath the linked symbol and direction, followed
by bullets for available funds, prices, margin, leverage and protection. They
include a dashboard link and an expandable scoring breakdown. Trailing is always
on for new entry bots, with activation and deviation percentages from the skill
decision. The model decides if a bot opens; no minimum score applies. The score at
the top counts its supporting reasons, for example 7/10. Leverage is set from
the rule-based score in the breakdown: 0–40 gives 1x, 41–60 gives 2x,
61–80 gives 3x and 81 or higher gives 5x. The worker checks available funds again, creates and activates an `agent` futures
bot using the displayed size and settings, then reports the result. Opening a bot
has no expiry window; evidence and proposal freshness deadlines still apply. Failed
or uncertain writes are reported for inspection and never retried automatically.
Detailed rationale remains in local history. Logs, launchd files and latest results
live in `agent/runtime/schedules/`. Explicit single assessments still use
`prepare` and `decide` without installing a schedule.

Each entry cycle inspects one-hour ranks 6–12 on both the Rising and Falling
lists. It also adds positions 6–12 in each list ordered by places gained since
the previous snapshot. For Falling, moving toward rank 1 means the symbol's
one-hour performance deteriorated relative to other losers. Symbols already
selected by one-hour rank keep their direction.
Eligible candidates start at zero and earn up to 100 points for observed
evidence.
Shorts can earn up to 98 because the weekly report contributes to longs only.
Telegram shows earned and possible points in an expandable section.

| Evidence | Maximum points |
| --- | ---: |
| Clean six-hour price crossings on 15m candles | 13 |
| Aligned live price versus the last completed candle | 5 |
| Market breadth and BTC hourly trend | 14 |
| Flow agreement (4 points at two supporting votes, 16 at three or four) | 16 |
| Book pressure | 9 |
| Recent tape (8 with at least 20 trades over at least 60 seconds, otherwise 2) | 8 |
| Symbol CVD | 3 |
| Rising and accelerating 5m open interest with aligned 5m price | 3 |
| Completed candle trend (5), confirmed swing (3) and one-hour trend quality (4) | 12 |
| Spread and displayed depth | 6 |
| Fresh one-hour mover and directional leaderboard rank 4–10 | 6 |
| Limited retreat from the hourly extreme | 2 |
| Proposed entry near the executable quote | 1 |
| Fresh weekly research report support for longs | 2 |

Entry requires aligned momentum from the completed 15m sequence and agreement
from at least two of book pressure, recent tape, symbol CVD and 5m open interest. The 30m fallback
requires 85% recent coverage and two consecutive completed candles for the
latest hour.
The Market breadth factor earns 14 points when BTC's latest completed hourly
close-to-close move and breadth both support the trade. When they disagree,
following breadth earns 7 points. Neutral or unavailable direction earns zero.
Historical Rising/Falling membership is available for locally observed
snapshots. These rules apply to the local agent.

Stretched entries wait for a completed 5m pullback and a resumption close
while the executable quote stays near the trigger. An intact 5m swing inside
confirmed 15m structure can support continuation near the latest 5m close.
Initial stops use confirmed, intact swings in 3m, 5m, 15m, then 30m order,
including the buffered 5m pullback or continuation stop when available. A recent
range of five completed candles can supply an anchor when no swing fits.
The local worker uses the configured base order size as margin,
estimates the loss at the initial stop, and checks the current quote again
before activation. Entries need enough available USDT for the configured margin
and enough notional for one contract lot.
The worker holds entries when the estimated gross loss at the planned stop
exceeds 3 USDT or USDC at the final leverage. The cap uses the planned trigger price,
and Binbot handles order execution.
Binbot treats `stop_loss` as the budgeted stop: its budget is
`fiat_order_size * futures_leverage * stop_loss / 100`, and when Binbot's limit
is worse than `entry_price` it buys fewer contracts so the loss at the planned
stop stays within it. Fees and stop-limit slippage are not included. Later stop
widening must fit the recorded budget and the current 1.50 USDT or USDC budget
(`ENTRY_RISK_USDT` in `agent/api/constants.py`) using the live position.

Exit assessments review emergency stops against confirmed, intact swings in
3m, 5m, then 15m order. They require 15m trend context and all three intervals
for trailing or fading take-profit changes. The 1h and daily snapshots give
broader context. Binbot snapshots are primary. When required candles are missing,
stale or incomplete on KuCoin, the workers query KuCoin's public UTA futures Kline
endpoint for native intervals. Candles are never aggregated or reconstructed.
Each fallback records its source and observation time and must pass freshness,
bar-count and coverage checks. Missing non-candle context and still-insufficient
candle history remain visible as blockers or unknown evidence.

Four or more crossings in the latest six hours of completed 15m candles
reject the candidate. Three crossings or an unknown count earn zero crossing
points. Live price alignment earns points when price holds the intended
direction. After the
model proposes a price, the worker awards one point when the snapped entry
is within the larger of 25 bps or one tick of a fresh exchange ask for a long or
bid for a short. An unavailable quote earns zero. The entry decision policy is in
[agent/entry/prompt.md](entry/prompt.md).

## Paper bots

On Hyperliquid, the agent can measure the result of every entry with Binbot paper
bots. Turn on `autotrade` in the Binbot paper autotrade settings. Each ENTER
decision then opens a paper bot, also when live funds are low or a live bot is
open for the symbol. Exit assessments review open paper bots after the live bots.
See [entry/SKILL.md](entry/SKILL.md) and [exit/SKILL.md](exit/SKILL.md). Paper
notices need `TELEGRAM_BOT_KEY`.

Paper entries use more model calls: candidates are assessed when live entries are
held, and open paper bots are reviewed too. An open bot, live or paper, gets a model
review only when something changed, and at least once an hour.

## Assessment models and input size

The shared runner uses `claude-opus-5-6` with medium effort for scheduled and
single-run entry and exit decisions. The model decides which bots open and close.
Python calculates gates and the rule-based score, sorts the entries by model score,
and validates all production writes. Model input uses `columns`/`rows` tables
to remove duplicated position fields, repeated record keys and constant values.
Results include `model_seconds`, and the workflow log shows the collection time. Full evidence
remains in the local SQLite history and prepared files.
Changing model or reasoning effort may change decision quality; input
compaction preserves the evidence and all existing deterministic checks remain.

Exit assessments review settling or fading on each 15-minute cycle, including
positions below 3% profit. The model uses completed candle confirmation and
asset-specific noise to decide whether trailing protection can arm safely. A
newly opened position may instead receive the guarded fee-adjusted recovery take
profit; the decision policy is in [exit/prompt.md](exit/prompt.md), and operating
steps are in [exit/SKILL.md](exit/SKILL.md). When the reason for a trade is gone, the
model can also close the bot at market (`CLOSE`), through the same confirmed close as
`/panic`. These actions use the existing operation
locks and BinbotApi edit/activate flow. Telegram reports the reason, settings and
saved/activated or uncertain outcome. Fixed take-profit bots are then excluded
from model review. Binbot owns every native order and fill; the agent never
watches the target or closes after a missed candle. The separate 36-hour fallback
and explicit local take-profit commands retain their existing behavior.

Each assessment also counts the six-hour 15m price crossings that entry uses.
At four or more, an unarmed position whose 15m momentum is lost can receive the
same fee-adjusted break-even take profit at any age, if the model finds the
target reachable. The emergency stop is kept. BTC crossings and breadth flips
are supporting evidence only.
