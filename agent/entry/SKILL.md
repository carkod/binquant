---
name: entry-strategies
description: Assess fresh futures entry candidates using Moonshot and Skyfall rules, market breadth and stable trend context. Use for /entry-strategies or requests to find long or short entries; sends compact Telegram notices and applies eligible entries automatically after production checks.
---

# Entry strategy workflow

Run locally from the binquant repository root. For single assessments, read
[prompt.md](prompt.md) for the trading decision policy and use fresh prepared
evidence. This skill is separate from
`exit-params` in [../exit/SKILL.md](../exit/SKILL.md), which manages existing
bots. Eligible notified assessments create and activate bots automatically after
production checks. Evidence and proposal freshness deadlines still apply.

Each ENTER decision chooses `entry_mode`: use `immediate` with a null
`entry_price` when the setup is actionable now, or `conditional_limit` with a
specific price when execution should wait for a pullback. Respect the prepared
`entry_modes` and `entry_pullback` evidence. A resting limit cannot wait for
future candle confirmation; HOLD when confirmation is still required. Immediate
requests omit the price sent to Binbot. Submission must precede the evidence
deadline. Conditional orders can specify `entry_expires_at` in Unix milliseconds
when the setup calls for a specific deadline. An omitted or null value uses
the shared default in the decision and leaves the request field unset so
Binbot applies its default when it creates the bot.
Both modes save a stop percentage calculated
from the limit or fresh quote reference; Binbot measures it from the actual fill.

## Start, inspect and stop recurring assessments

A normal invocation starts an immediate background assessment and repeats every
15 minutes until explicitly stopped. Run `uv run python -m agent.entry.main watch`,
preserving an optional `--symbol SYMBOL`. Telegram delivery follows Binbot's
`autotrade_settings.telegram_signals`: an explicit `false` disables it; any
other value enables it. Telegram delivery is outbound only.
Use `uv run python -m agent.entry.main status` to inspect scheduling and the
latest result. Wait for the first result and summarize its actual outcome;
starting a schedule alone is not a completed assessment. Starting again with
the same options is idempotent. A different scope requires stopping first.

For "stop entry-strategies" or "stop running this skill", run
`uv run python -m agent.entry.main stop`. This leaves exit assessments and target checks running. A request to stop both skills stops both schedules.

The local scheduler uses a macOS launchd job or a Linux systemd user timer. Each
run uses the installed Claude Code CLI to decide from fresh prepared
evidence. Preparation first reads Binbot's active symbols; a ranked candidate
that is not one (inactive, delisted, scheduled for delisting, pre-market or in
cooldown) is held before any market data is read for it. Candidates are taken
in descending prepared score, and each one is
decided and submitted before the next, so funds go to the best candidate
without any entry waiting on the others. It skips overlapping runs and expired
evidence, records failures and tries again at the next interval. The computer must be awake and online; on
Linux, enable user lingering if the timer must continue after logout. A systemd
timer catches up a missed interval after the host resumes, but cannot run while
the host is asleep. Keep runtime artifacts under `agent/runtime/schedules/`.
Do not start another manual preparation while this workflow's background
assessment is in progress.

## Explicit single assessment

If the user explicitly requests a single run without scheduling, follow these
steps; the background worker uses the same preparation and decision functions.

1. Run `uv run python -m agent.entry.main prepare`, optionally with
   `--symbol SYMBOL`. Preparation assesses one-hour ranks 6–12 on both Rising
   and Falling. It also assesses ranks 6–12 when symbols are ordered by
   improvement on the same list since the previous snapshot. Movement toward
   rank 1 on Falling means a stronger decline. Each symbol is assessed once.
2. Report `held` and `error` reasons. Process `ready` results in descending
   prepared score, keeping the original order for ties.
3. For each ready symbol, run `uv run python -m agent.entry.main decide --symbol SYMBOL`
   within three minutes of preparation and before its `eligible_until`.
   Prepare fresh evidence if it expires. The shared runner uses Claude Opus 5.6
   with medium effort and validates the decision before submission.
4. Summarize the side, prices, rationale, unavailable context and any returned
   dashboard link. Telegram delivery follows the account setting. Eligible
   entries are created and activated after production checks.

The first `prepare` saves the current fastest-mover observation and reports
warm-up. Production has no historical fastest-mover endpoint. Run again after
the next distinct production snapshot (normally 15 minutes); never fabricate a
previous ranking. The observations must be at most 45 minutes apart. Repeating
the same snapshot keeps the same previous observation. Recurring runs preserve
these observations; after a long interruption the history gate warms up again.

## Hyperliquid

When `autotrade_settings.exchange_id` is `hyperliquid`, the entry worker uses
`HyperliquidProductionApi` (`agent/api/hyperliquid/api.py`). These points replace
the KuCoin details below. Exit assessments use the same configured exchange and fiat.

- Set `HYPERLIQUID_WALLET` (the main account address, not the API wallet) in
  the binquant `.env`. The agent only reads, so it needs no private key.
- Margin and funds use `autotrade_settings.fiat`. Hyperliquid settles in
  USDC, so set it to `USDC`. Symbol ids then end in `USDCM`, for example
  `XBTUSDCM`.
- The agent reads Hyperliquid's public data on its own IP address. It does not
  use Binbot for market data, rankings, breadth or positions.
- The agent records its own samples for the fastest movers, the leaderboard,
  the market breadth and open interest. `watch` also starts a small job that
  samples every 5 minutes, and `stop` stops it. After you change the exchange
  in Binbot, run `stop` and then `watch`.
- The rankings need about 1 hour 15 minutes of samples at the start, and again
  after the computer sleeps.
- Hyperliquid gives no open-interest history, so the 5m points come from these
  samples and the KuCoin rule applies to them. It needs three consecutive
  points. If one is missing, open interest is unavailable and earns nothing.
- Symbol CVD comes from Binbot, which collects Hyperliquid's trades. It can
  earn its points, but a missing or partial history does not block an entry,
  because Binbot cannot backfill trades that it missed.
- The trade tape has the latest 30 trades. The tape rule for full points still
  applies, so a very active market can earn only two.
- Order value must be at least 10 USDC (margin multiplied by leverage).

## Paper bots (Hyperliquid)

When the paper autotrade settings have `autotrade` on, each ENTER decision also
opens a paper bot. The model is called one time for each candidate, and the live
and paper bots use the same decision. The live autotrade switch, live funds,
an open live bot, the live loss cap and live Telegram delivery do not stop
the paper bot. Paper entries use the paper `base_order_size`. An open paper bot
for the symbol, or the paper
`max_active_autotrade_bots` limit, stops a new paper bot only.

For every candidate, live and paper, the model answers the same ten questions
with yes or no and a note, and gives a verdict: TAKE or SKIP. The model score is
the share of supporting reasons, so 7 of 10 is 70/100. Notices list them. The
verdict records if the model would refuse the trade. It does not open or block a
bot; `/pnl-review` compares it with the result. Live proposals save the model
score but keep the rule score for eligibility and leverage. The paper proposal
and notice use the model score and save the existing paper scorecard total for
comparison. The live baseline still controls the shared entry decision's score,
eligibility, and sizing. Candidate order before the model call still uses the
prepared rule scores.

Paper state is in `agent/paper_entry.sqlite3`. Release an unconfirmed paper entry
with `release --symbol SYMBOL --paper`. Paper notices use `TELEGRAM_BOT_KEY` and
start with `[PAPER]`.

## Runtime and delivery

Common API, market context, `WorkflowStore`, configuration and Telegram sending
live in `agent/shared/`; entry selection policy stays in `entry/rules.py`.
Load the existing binquant root `.env` and optional `.env.local` through
`agent/shared/config.py`; use the published pybinbot dependency. On KuCoin, the market
snapshot (contract, order book, trade tape and completed candles) comes from
KuCoin's public futures API through pybinbot's `KucoinFutures`, and its candles
are primary. Each candidate preparation fetches a trade tape directly from
KuCoin. Entry evidence allows an order book up to three minutes old and a newest
trade up to ten minutes old. If a symbol's 1m, 3m, 5m, 15m, 30m
or 1h candles are missing, stale or incomplete, `prepare` fills
those intervals from KuCoin's public UTA futures Kline endpoint using native
bars. It does not aggregate or reconstruct candles. The evidence records the
source interval and fetch time, and freshness, bar-count and coverage checks
still apply; sparse or stale KuCoin history remains unavailable. This fallback
supplies candles only: the order book and tape come from the market snapshot,
and mover rankings, breadth, positions and other evidence still come from Binbot. Other missing inputs remain unknown and
must not be treated as zero or fabricated. The [human usage guide]
(../README.md) lists the skill commands; never expose credentials. `prepare`
writes local entry state only. `decide` sends a compact notice when
`autotrade_settings.telegram_signals` is not explicitly `false`. The score
appears beneath the linked symbol and direction. Bullets list available funds,
entry, invalidation, margin, leverage and stop/trailing parameters, with
an explicit Open dashboard link below. An expandable section shows points earned
and possible for each scoring factor, with brief supporting observations. Full
reasoning remains in SQLite.
Each cycle validates and saves the latest fastest-mover ranking to preserve
continuity, even while live entries are held. Before candidate preparation and
each background model call, check the live autotrade switch, bot capacity, and
available margin. Active and pending bots reported by Binbot count toward
`max_active_autotrade_bots`. At the limit, a live hold still allows
paper-eligible candidates to be assessed. The worker refreshes the destination
account's autotrade settings and capacity before creating a bot and again
before activating it.
Before delivery, use the account base order size as margin and check that it
covers at least one contract lot at the selected leverage. Telegram shows
the margin and estimated price-move loss at the initial stop. The worker
rechecks the live quote against the entry plan before creation and activation.
Binbot can buy fewer contracts when its limit is worse than the planned
entry. The exit worker uses the 1.50 USDT or USDC budget in `agent/api/constants.py`
when checking later stop widening.
Each cycle also reads the latest weekly research report from Binbot's public
`/charts/weekly-report` endpoint through `ProductionApi.weekly_report`. A
listed symbol earns 2 points for a stronger long candidate or 1 for another
long candidate. A missing, unreadable or stale report (more than 7 days old)
earns no points. Scores start at zero. The six-hour 15m crossing count can earn
13 points, the Market breadth factor 14, and aligned live price five.
Book pressure can earn nine points. Supporting tape earns eight points with at
least 20 trades over at least 60 seconds, or two points for a thinner sample.
Symbol CVD can earn three.
Open interest comes from 5m points in each candidate's
market snapshot (KuCoin's history, or the local samples on Hyperliquid), with the live level from the contract. It is the fourth flow
vote and earns three points when the latest 5m change is positive and faster
than the one before, the same 5m candle moved in the entry direction, and the
live level has not fallen below the latest point. The mandatory flow agreement
needs two of four votes: book pressure, tape, CVD and open interest.
Flow agreement earns four points at two supporting votes and 16 points at
three or four supporting votes.
Each cycle shares the latest two completed hourly BTC futures candles of the
exchange.
The Market breadth factor earns 14 points when the BTC close-to-close move
and symbol breadth both support the entry. When they disagree, following
breadth earns seven. Neutral or unavailable direction earns zero.
The current 24h leaderboard rank can earn three points for ranks 4–10 on
the trade's side. The notice can show how that rank changed since the previous
snapshot.
Other points come from trend, liquidity, ranking and entry quality. See the
[decision policy](prompt.md).
After preparation, the proposed entry can earn one execution point if it is
within 25 bps or one tick of the executable quote, whichever is larger. The
worker maps final eligible scores to leverage: 20–40 → 1x, 41–60 → 2x,
61–80 → 3x, and 81 or higher → 5x, overriding symbol leverage. Eligible notified
entries are created and activated automatically without an expiry window.
Telegram receives a result message marked `BOT OPENED`; failed or uncertain
creation is reported for inspection and never retried automatically. The funds
check, score floor, evidence freshness and all entry hard gates still apply.
Trailing is always enabled, even if global settings disable it. The worker
snaps entry and invalidation to the tick in Binbot's symbol table (the source of
truth re-ingested from the exchange), rounding them away from each other so the stop
distance never shrinks. It rounds the stop percentage up and the trailing
percentages down to two decimals. It then displays, persists and verifies those
parameters through creation and activation; the decision rules for those values
are in `prompt.md`.
The worker builds the parameters and proposal before it records an ENTER. If
the margin, lot size, live pullback entry range or planned stop risk fails,
record HOLD. The cap in `agent/api/constants.py` is 3 USDT or USDC of estimated gross
loss at the initial stop using the configured margin and final leverage.
If building fails for other reasons, it records `ENTRY_NOT_EXECUTED` with the
reason, returns `not-executed`, and creates no bot and sends no message. Report
the reason.
The worker rechecks flat exposure and duplicate bots before creation, pins the
created UUID before activation, and retains uncertain writes for inspection.
Failed or uncertain sends are recorded; inspect before requesting another
delivery.

Initial stop reviews check confirmed, intact swings in 3m, 5m, 15m and 30m order.
The completed 5m pullback or continuation stop remains a 5m candidate when prepared.
If no swing supports the setup, consider the intact extreme of the latest five
consecutive completed candles in the same timeframe order. The worker checks
the selected wick against later completed closes before submission. It uses
30m for broader entry context when the 15m history is unavailable.

Four or more crossings in the six-hour 15m window cause a HOLD with no
Telegram message. Three crossings or an unknown count earn zero crossing
points. `prepare` remains read-only against production and returns the
rejection reason.

Entry momentum comes from the latest contiguous hour of completed 15m
candles ending at the latest 15m close. The worker uses its 30m fallback when
the 15m sequence is unavailable or incomplete. The fallback requires 85%
recent coverage and two consecutive candles ending at the latest 30m close.
When neither KuCoin read alone qualifies (this fallback is
KuCoin only), the worker can combine completed
native candles of the same interval by open time. It keeps valid primary
candles at shared timestamps and validates the combined history against the
same requirements. The 15m crossings check also tries the combined history
if neither source covers the whole six-hour window.
Entry evidence expires at the next close of the selected momentum interval
or earlier if another source expires first. Stop anchors use their own
freshness, coverage and swing checks.

A stretched entry (5m or 15m RSI at its directional extreme, or a quote more
than half a 5m volatility range past the last close) waits for a closed 5m
pullback followed by a close past that candle's high for a long or low for a
short. The executable quote must remain within half a 5m volatility range of
that trigger. A continuation can proceed near the latest 5m close when the
confirmed 5m swing sits inside intact 15m structure and both intervals agree
on direction. Use the buffered 5m wick for the initial stop when these setups
provide one.
