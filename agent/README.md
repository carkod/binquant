# Trading agent skills

```mermaid
flowchart TD
    Entry["entry/main.py — recommendations"] --> Config["shared/config.py"]
    Exit["exit/main.py — exits and local commands"] --> Config
    Config --> Environment["binquant .env, optional .env.local and process environment"]
    Entry --> Shared["shared/production.py and shared/context.py"]
    Exit --> Shared
    Shared --> API["Binbot production API"]
    Entry --> Store["shared/store.py — WorkflowStore"]
    Store --> EntryDB["entry.sqlite3 — ranking observations and decisions"]
    Entry -->|recommendations| Delivery["shared/telegram_notifications.py"]
    Delivery --> Telegram["Telegram"]
    Exit --> Store
    Store --> ExitDB["state.sqlite3 — exit proposals and decisions"]
    Exit -->|proposals| Delivery
    Codex["Codex /panic and /take-profit"] --> Commands["exit/commands.py"]
    Commands -->|deactivate or edit/activate bot| Shared
    Exit -->|guarded model take profit| Commands
    Entry -->|auto-approved entry| Shared
    Exit -->|auto-approved Update deal| Shared
    API --> Binbot["Binbot native orders, streaming protection and fills"]
```

Read [entry/SKILL.md](entry/SKILL.md) for `/entry-strategies` and
[exit/SKILL.md](exit/SKILL.md) for `/exit-params`. Each skill is independently
triggered; running one never runs the other. Repository-wide routing remains
in the top-level `AGENTS.md`. Both skills use production API evidence and the
same `.env` configuration. Shared agent helpers stay in `agent/shared/`, without
coupling the local tool to binquant's service configuration.

Ask your coding agent to run either skill:

| Command | What it does |
| --- | --- |
| `/entry-strategies` | Finds potential long or short entries from fresh market evidence and sends compact Telegram notices. Eligible entries are applied automatically after production checks. |
| `/exit-params` | Assesses active futures bots and sends notices when exit parameters change. Eligible updates are applied automatically after production checks. |

`/entry-strategies` can be narrowed to a symbol, for example
`/entry-strategies SOLUSDTM`. `/exit-params` always assesses all active bots; a
symbol or bot UUID in the request does not narrow it. To restrict it, say so
explicitly, for example "only FOLKSUSDTM".

Run `/panic SYMBOL` or `/panic UUID` in Codex to close the selected managed bot
immediately. Run `/take-profit UUID --break-even`, `--price PRICE` or
`--percent PERCENT` to disable trailing and save a fixed take profit. Thin Codex
slash-command routers under `.agents/skills` point to the exit workflow.

The corresponding terminal commands are:

```sh
uv run python -m agent.exit.main panic --bot-id UUID
uv run python -m agent.exit.main take-profit --bot-id UUID --break-even
uv run python -m agent.exit.main take-profit --bot-id UUID --price PRICE
```

The take-profit command only saves the setting: it turns the target into a
percentage of the opening price, disables trailing, and activates the bot through
BinbotApi. Binbot then places a KuCoin reduce-only conditional limit order at that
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

Scheduled assessments use macOS launchd or a Linux systemd user timer, the
installed Codex CLI logged in with `codex login`, and this computer awake and
online. Linux timers can continue after logout when user lingering is enabled,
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
is restarted with `unwatch` then `watch`.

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
scheduled entry model call first check available USDT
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
Entry messages contain a linked symbol, direction, score, prices, margin, leverage and
protection parameters, an explicit dashboard link and brief gate-analysis bullets,
with available USDT funds above the score. They have no action buttons. Trailing is always on for new entry bots,
and its activation/deviation percentages come from the skill decision, not global
autotrade defaults. Scores below 20 are held without a Telegram message. Eligible
leverage is set from score: 20–40 gives 1x, 41–60 gives 2x,
61–80 gives 3x and 81–100 gives 5x. The worker checks available funds again, creates and activates an `agent` futures
bot using the displayed size and settings, then reports the result. Auto-approval
has no expiry window; evidence and proposal freshness deadlines still apply. Failed
or uncertain writes are reported for inspection and never retried automatically.
Detailed rationale remains in local history. Logs, launchd files and latest results
live in `agent/runtime/schedules/`. Explicit single assessments still use
`prepare` and `decide` without installing a schedule.

Entry assessments inspect both Rising longs and Falling shorts. Market breadth
sets priority and risk context; 24h leaderboard membership supports leadership
instead of excluding a symbol. Ranks 4–10 get a small early-opportunity score
bonus, ranks 1–3 are neutral, and missing top-ten membership gets a smaller
penalty. BTC and market breadth are scored independently: strong beta gives a
10-point BTC-conflict penalty, low beta gives 5 points, and breadth conflict
costs 10 below 80% opposing market share, 20 at 80%–below 90%, and 25 at 90% or
more, regardless of beta. Opposing share counts gainers for shorts and losers for
longs, divided by gainers plus losers. Missing or invalid counts retain the
10-point direction-only penalty. These are soft score deductions, included in
the Telegram analysis. Low beta weakens BTC's information; it does not
reverse BTC direction. Missing beta does not suppress a breadth penalty.
The latest weekly research report from Binbot (`/charts/weekly-report`) lists
long-term bullish candidates, so it biases direction towards longs: a listed
symbol gets +10 on a long entry (+5 if not a stronger candidate) and the same
deduction on a short entry. Unlisted symbols and a missing or stale report
(older than 7 days) cost nothing.
Entry requires completed-candle directional momentum and two agreeing observations
from book pressure, recent tape and symbol CVD. Other factors affect its score. These recommendation rules are separate
from the deployed Moonshot/Skyfall service rules. Historical Rising/Falling
membership is available only for locally observed snapshots; candles cannot
establish an exact historical rank or list-entry time.

Exit assessments compare completed 3m, 5m and 15m snapshots for pullbacks,
momentum and volatility before choosing whether to change parameters, with 1h
and daily context for the broader trend. Entry assessments use 5m, 15m, 1h and
daily candles. Binbot snapshots are primary; when required candles are missing,
stale or incomplete, the workers query KuCoin's public UTA futures Kline
endpoint for native intervals. Candles are never aggregated or reconstructed.
Each fallback records its source and observation time and must pass freshness,
bar-count and coverage checks. Missing non-candle context and still-insufficient
candle history remain visible as blockers or unknown evidence.

Entry checks six-hour crossings of the current price using completed native
candles: 15m has a hard rejection threshold of three; 5m and 3m apply capped
exponential score penalties: 3/4/5/6+ crossings deduct 5/10/20/40 points
per interval, summed across 5m and 3m. Outside the directional top 10 costs
8 points; excessive spread and insufficient displayed depth cost 1 point each
(at most 2 combined). Where 15m history is missing, stale or has gaps,
the hard threshold cannot be checked, so the candidate loses 15 points (one soft
gate); unknown 5m and 3m counts cost nothing. A rejected candidate
is recorded as a hold and is not announced on Telegram. The decision policy is in `agent/entry/prompt.md`.

Entry also deducts 10 points when the live price is more than 0.5% beyond the
last completed short-interval close against the entry direction, and 10 points
when it has retreated 3% or more from the one-hour extreme (a fading spike).
Both are score-only and cost nothing when the one-hour path or price is unknown.

## Scheduled model and input size

Both scheduled decision workflows explicitly use `gpt-6.1-sol` with low reasoning
in `shared/decision_runner.py`; they do not inherit the model from the user's
Codex config. Python continues to calculate gates and scores and validate all
production writes. Model input removes duplicated position fields and repeated
record keys, using `columns`/`rows` tables without dropping observations or
candles. Full evidence remains in the local SQLite history and prepared files.
Changing model or reasoning effort may change decision quality; input
compaction preserves the evidence and all existing deterministic checks remain.

Exit assessments review settling or fading on each 15-minute cycle, including
positions below 3% profit. The model uses completed candle confirmation and
asset-specific noise to decide whether trailing protection can arm safely. A
newly opened position may instead receive the guarded fee-adjusted recovery take
profit; the decision policy is in [exit/prompt.md](exit/prompt.md), and operating
steps are in [exit/SKILL.md](exit/SKILL.md). Both actions use the existing operation
locks and BinbotApi edit/activate flow. Telegram reports the reason, settings and
saved/activated or uncertain outcome. Fixed take-profit bots are then excluded
from model review. Binbot owns every native order and fill; the agent never
watches the target or closes after a missed candle. The separate 36-hour fallback
and explicit local take-profit commands retain their existing behavior.
