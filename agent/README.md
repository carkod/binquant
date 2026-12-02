# Local exit-parameter agent

```mermaid
flowchart TD
    Main["main.py — CLI and listener"] -->|loads settings| Config["config.py"]
    Config --> Environment[".env files and process environment"]
    Main -->|runs reads and approved updates| Production["production.py"]
    Production --> Client["pybinbot.BinbotApi"]
    Client --> API["Binbot production API"]
    Main -->|coordinates proposal state and context| Proposals["proposals.py"]
    Proposals --> Database["Local SQLite — temporary proposals and assessment history"]
    Main <-->|proposals and approvals| Telegram["Telegram"]
```

The invoking agent (Claude, Codex or any chat agent following the `exit-params`
skill in `agent/SKILL.md`) assesses active KuCoin USDT futures bots. The local code fetches fresh
production data and computes indicators (`prepare`); the agent reads that
evidence and `prompt.md`, then writes a decision that must match
`response.schema.json`; the code validates it and sends proposed changes to
Telegram (`decide`). No model CLI or API key is involved. Production updates
require an Approve callback from your configured user.

This package runs only on your machine, from the binquant repository root. It
is not part of the binquant service: `main.py` and Compose never import or start
it, and `.dockerignore` keeps `agent/` out of the image, so deploying binquant
does not change production behaviour.

## Production prerequisites

- binbot's API must serve authenticated `GET /charts/futures-market`. `prepare`
  calls it through pybinbot and reports a deployment/symbol error on HTTP 404.
  A failed market read produces an error for that bot, with no evidence prepared.
- pybinbot 2.1.15 or later, which provides `BinbotApi.get_bot`, `edit_bot`,
  `get_futures_market` and the `FuturesMarketSnapshot` model.

The endpoint reads live KuCoin contract metadata, depth-100 order books, recent
executions, and completed candles: 120 × 5m, seven days × 15m, seven days × 1h and
100 × 1d. Candle requests page below KuCoin's 200-bar cap. Each source carries a
fetch timestamp or an explicit error, and HTTP caching is disabled.

The agent also reads production symbol CVD, aggregate CVD, market breadth,
symbol metadata and the exchange-position proxy. Nothing in the workflow fetches
substitute data directly from an exchange on the local machine.

## Local configuration

Load order, with shell variables taking precedence for foreground commands:

1. `<binquant>/.env`
2. `<binquant>/.env.local`
3. `<binquant>/agent/.env`

Required:

- `BINBOT_API_BASE`: production API URL, e.g. `https://api.terminal.binbot.in`.
- `SERVICE_EMAIL` and `SERVICE_PASSWORD`: the binbot service account. Every
  production call goes through pybinbot's `BinbotApi`, which logs in with it.
- `TELEGRAM_AGENT_BOT_KEY`: dedicated Telegram bot token for agent proposals and approvals.
- `TELEGRAM_USER_ID`: numeric destination chat ID.

Optional:

- `BINBOT_TERMINAL_URL`: dashboard base for Telegram links. Defaults to the API
  host without its `api.` prefix, e.g. `https://terminal.binbot.in`.
- `AI_WORKFLOW_TELEGRAM_APPROVER_ID`: allowed Telegram user; defaults to the
  destination for a private chat, and must be explicit for a group.

Note that binquant's `BACKEND_DOMAIN` is not used: locally it may point
elsewhere, while this agent always talks to production.

## Commands

From the binquant root, an agent assesses one bot at a time:

```bash
uv run python -m agent.main prepare --symbol XBTUSDTM
uv run python -m agent.main decide --bot-id <uuid> --decision-file decision.json
uv run python -m agent.main decide --bot-id <uuid> --decision-file decision.json --notify
```

`prepare` fetches fresh evidence for each active bot (or one `--symbol`) and
prints, per bot, a `ready` status with an `evidence_file` under `runtime/`, or
`held`/`awaiting-approval`/`error` with the reason. Core stale or missing data
is recorded as HOLD and no evidence is prepared. The agent reads the evidence
file and `prompt.md` and writes `decision.json`. `decide` validates it against
the prepared evidence, saves the decision and evidence in the local assessments
table, and with `--notify` sends an eligible proposal to Telegram. Decide within
three minutes of `prepare`; an older snapshot cannot produce a new proposal, so
run `prepare` again. A HOLD decision must repeat the bot's current parameters.

`prepare` and `decide` without `--notify` are a dry run: they only read
production and write the local SQLite file.

Approvals are applied by a local listener:

```bash
uv run python -m agent.main start    # macOS launchd job
uv run python -m agent.main status
uv run python -m agent.main stop
uv run python -m agent.main listen   # foreground, any platform
```

On macOS, `start` registers a launchd job so closing the chat or terminal does
not stop the listener. The Mac must stay awake, logged in and connected. The
job reads env files, not the initiating shell's overrides. Put overrides in
`agent/.env` or use `listen`. Only one local receiver runs at a time
(`listener.lock`). The listener does not assess bots; nothing runs on a schedule.
After a move, `status` identifies a launchd label still pointing to the old
checkout as `conflicting_service`, rather than reporting it as the new listener.
Starting refuses that conflict. Inspect the old process and explicitly stop it
before starting the Binquant listener; the dry run never restarts or stops jobs.

To send a manual proposal without an assessment:

```bash
uv run python -m agent.main propose --bot-id <existing-bot-uuid> --stop-loss 2.5
```

Omitted proposal fields retain their current values. Stop the background job
before running a foreground worker or standalone listener. Other apps can send
messages with this Telegram bot, but must not also receive updates. Startup
refuses an existing webhook rather than deleting another integration.

## What the AI receives

The compact snapshot includes all four candle timeframes, ATR 7/14/28, Bollinger
bands, RSI, MACD, moving averages and EMAs, candle ranges, swing structure and
macro/micro direction/oscillation. The regime calculation matches binquant's
96-bar path-efficiency calculation. Published pybinbot indicator functions are
used directly.

It also includes symbol/contract metadata (funding, open interest, fees and
volume when supplied), live exchange position, stored bot protection, multiplier-
aware position risk, CVD buy/sell notionals and imbalance over 15m/1h/3h/12h,
coverage, stale/partial/gap information, market CVD, breadth, book depth and
imbalance within 10/25/50 bps, spread, exit liquidity relative to position size,
and recent taker buying/selling pressure. Missing values remain unavailable.

Core stale or missing inputs cause HOLD before any evidence reaches the agent.
Optional missing context is disclosed. The current order book and tape are
point-in-time samples. Position notional uses actual exchange contracts and the
contract multiplier; leverage is not applied to PnL or stop-loss risk.

Additional evidence is wired to existing production sources, with no new table
or exchange feed:

- Confirmed swing wick prices/timestamps and nearby support/resistance are
  calculated from the same completed candles as the other indicators.
- BTC risk beta uses published `pybinbot.latest_beta` on aligned hourly closes,
  with at least 144 contiguous returns (six days) and up to 168 (seven days).
  The current endpoint supplies 168 closes, yielding 167 returns. Missing,
  gapped, stale or flat history remains unknown. BTC context and relative-strength
  returns are included as decision drivers only when absolute beta >= 0.5 and
  absolute correlation >= 0.6; inverse relationships retain their sign.
- Market leadership reads `/charts/fastest_movers` and the last 48 stored
  `/charts/gainers-losers-series` snapshots, retaining original observation times.
- Derivatives reuse `indicators.derivatives_positioning` from up to 20 recent
  production `/signals` rows for the symbol. The underlying feed observation
  must be no older than 15 minutes. A recent signal does not refresh an old
  observation. Candle-derived `positioning_state` is excluded from the reported
  observation and its conflict checks. Missing fresh evidence is explicitly
  unavailable; live contract funding, open interest and basis remain available
  separately. Sampled Binance
  liquidations cannot establish that no liquidations occurred. Contradictory
  payloads with the same observation timestamp are withheld.

Moving the local tool into this repository does not give it access to production
Binquant's in-memory caches. Signal-based derivatives coverage is opportunistic:
symbols without recent signals will lack those optional features. It does not
continuously publish new observations. Sources retain independent timestamps and
are not transactionally synchronized; calculations must account for that timing.

Identical context GETs are reused for at most 30 seconds, and bots sharing a
symbol share a fresh market snapshot during preparation. BTC is fetched once
within that freshness window. Cache hits retain source timestamps. Bot and live
position reads, writes, errors and approval checks are never cached.

`prompt.md` lets the agent choose ATR, Bollinger bands, structure, flow or
combinations for each asset/regime. Range-derived formulas are only a baseline.
The previous decision is supplied so the agent can explain meaningful changes.
A significant change of at least 0.25 points is required. New proposals require
a snapshot no older than three minutes. Proposals may tighten or widen any of
the three exit parameters, including for losing bots or armed trails. Widening
requires the agent to explain fresh supporting structure, volatility, candle
swings, flow and liquidity, plus the added loss/giveback and any armed-trail
reset or delayed activation. A larger percentage alone does not establish an
appropriate stop. Human approval decides whether to accept the exact proposal;
numeric validity, freshness and approval checks still apply. A rejected or missing decision
keeps the existing parameters. The agent never calls a trading endpoint; only an
authorized Telegram Approve callback can change a bot.

## Approval and execution

Telegram shows only changed fields, old/new values, the requested
`/bots/futures/new/<symbol>` link, and Approve/Deny. This URL opens the new-bot
page; execution always targets the stored existing UUID. Status acknowledgments
are sent as replies after execution. A bold symbol heading and new values make
the proposal easy to spot. Approve is green and Deny is red, with check/cross
icons for clients that display colors differently.

Proposals expire 15 minutes after successful Telegram delivery. An independent
expiry task cancels unanswered proposals and removes their buttons. Late clicks
cannot execute. Pending proposals wait for their full response window; a later
`prepare` and `decide` can generate a fresh proposal from fresh data if an
update is still warranted. A denial immediately deletes the proposal; the next
assessment can propose changes again using fresh evidence. The 15-minute window
is the approval timeout, not an automatic assessment schedule.

Proposal rows are temporary. The listener deletes completed, expired and
superseded proposals after removing their buttons. Failed button cleanup is
retried for up to 15 minutes past proposal expiry, then the row is discarded;
clicks on discarded proposals cannot apply changes. Pending proposals and
interrupted `applying` updates are retained. Stale sends expire with their
proposal. Cleanup also runs when
the local store is opened, so old completed rows are reclaimed after downtime.
Assessment history supplies the previous recommendation and its reasoning to
the next analysis, independently of the temporary Telegram proposal rows.

The configured Telegram user, chat and exact message must match. An approved
proposal applies to any active futures `terminal` bot with a filled entry and
existing orders, whatever its trailing or sizing settings. Strategy bots (any
other `name`) are assessed and recorded but never updated.

Approval reloads the current bot and verifies the original values still match,
then uses the dashboard's Update deal flow through `BinbotApi`: `edit_bot` (PUT
the latest bot with approved changes), recheck, `activate_bot` (POST
`/bot/activate/<uuid>`), then fetch and confirm. Both writes are checked for
`error=1` responses. The existing manual-update semantics reset an armed trail
before recalculating protection. Streaming still runs protective exits and
lifecycle behavior.

These are separate HTTP operations, as in the terminal. They are not an atomic
transaction. Timed-out or interrupted writes are never automatically retried;
inspect the bot before creating a fresh proposal. An interrupted `applying`
proposal blocks new proposals for that bot until its outcome is inspected.

## Bot logs

Every Telegram action is also written to the bot's own logs in production,
prefixed `[exit-params]`: proposal sent (with old and new values), delivery
failed, approved or denied (with the Telegram user), parameters saved, Update
deal applied, update failed or unconfirmed, and expiry without a response. A
failed log write is recorded locally and never blocks the action itself.

## Files and inspection

Everything owned by this agent stays under `agent/`:

- `state.sqlite3`: proposals and assessments, with seven days of market evidence.
- `worker.log`: background listener logs.
- `worker.plist`: local macOS job definition, containing paths but no credentials.
- `listener.lock`: process ownership lock.
- `runtime/`: prepared evidence files, removed when their decision is recorded.

Runtime files and local `.env` are ignored by Git. To inspect decisions:

```bash
sqlite3 agent/state.sqlite3 \
  'SELECT bot_id, datetime(recorded_at, "unixepoch"), decision FROM assessments ORDER BY id DESC LIMIT 10;'
```

The standalone read-only analyzer `analysis.py` provides the baseline
calculations used in the evidence. Run on its own, it is a diagnostic command
that reads public KuCoin data and uses `BINBOT_API_TOKEN` for its production
reads; the approval workflow itself uses `ProductionApi`.
