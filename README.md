# Binquant (beta)

The [Binbot](https://github.com/carkod/binbot) quantitative analyses tool.

Performs technical, statistical, AI analysis and feeds it to the signal and telegram systems to eventually create autotrades for Binbot.

`notifiers/` handles Telegram delivery for trading strategy signals.
Notifications respect `telegram_signals` and suppress duplicates.
Telegram transport is provided by the published pybinbot package.

Potential replacement of binbot-research, now running as a single-process websocket ingest and strategy pipeline connected by an in-memory `asyncio.Queue`.

<img width="2067" height="1885" alt="Binbot architecture-2025-10-26-144727" src="https://github.com/user-attachments/assets/cd3b76a4-0653-421c-b8e0-24685b7d6dd8" />

`top_gainer_short` and `dark_knight` check KuCoin USDT futures order-book
liquidity before recording or notifying a signal. The assessment requires a spread of at
most 0.3% and at least 5,000 USDT on **each** side within 0.5% of the midpoint,
or 20 times the proposed position notional if larger. Notional is margin times
leverage; book quantities are contracts and use the symbol's contract multiplier.
Only the top 100 levels count. Missing, malformed, or more than 10-second-old
snapshots fail the assessment; a request has a 3-second waiting limit. A snapshot
can be reused for 2 seconds across these strategies within one evaluation.
Limits live in `shared/order_book_liquidity.py`; accepted measurements are saved
in signal indicators and rejected checks are logged. `dark_knight` blocks on a
failed assessment. `top_gainer_short` deducts one score point and still emits.
A snapshot cannot guarantee
liquidity will remain available when a bot executes or later exits.

`top_gainer_short` uses liquidity and CVD as soft score checks. Falling CVD
requires a negative regression slope and Pearson r <= -0.70. The strategy reads
`/charts/cvd-symbol`, `/charts/cvd-aggregate`, and the order book concurrently
after the structural entry checks pass. Each non-falling or unavailable CVD
assessment deducts one score point, independently of the one-point liquidity
penalty. The final score is floored at 0.8 and maps to whole leverage levels
from 1x to 5x on the existing 0.8–5.0 scale. Initial margin stays unchanged.
Liquidity is assessed at the notional implied by the score before soft penalties;
the final submitted notional can only be smaller or equal. All assessments and
penalties are stored in signal indicators and displayed in Telegram. A signal
emitted with penalties consumes its setup through the normal duplicate protection.

The dashboard's **Falling** ranking is a hard entry requirement: the symbol must
be in `losers` from `/charts/fastest_movers?limit=10`, ranked by negative one-hour
price change. This is separate from the 24h top-gainer score bonus. `KlinesProvider`
refreshes the ranking once per 15-minute cycle and passes it to `ContextEvaluator`.
Missing rankings, snapshots older than 45 minutes or in the future, wrong sources,
and missing or invalid one-hour comparisons block entry. Three-hour changes are
context only. A failed refresh retains the prior snapshot, subject to the same
freshness requirement.

Each assessment fits a line to the latest continuous segment of 5–12 completed
observations in a 15-bucket request. Contract buckets are one minute; aggregate
buckets are 15 minutes. Slopes use USDT/minute for both. A positive slope with
Pearson r >= 0.70 is `rising`, a negative slope with r <= -0.70 is `falling`,
and other valid results are `no_direction`. The threshold measures consistency,
not movement size or trading confidence. Constant series have slope and r zero.
Stale checkpoints, insufficient coverage and request failures produce
`unavailable`, preserving the reason rather than inventing a flat reading.
Trailing unfinished buckets are excluded; fits never cross gaps, multiplier or
universe changes, or a CVD reset. Thresholds and calculation rules live in
`shared/cvd.py`.

The CVD clients and response models require published pybinbot >= 2.1.4;
Binquant's minimum dependency and lockfile include that release. `make format`
and `make test` use the published package from the project environment.

## Development

1. Use the [docker-compose.yml](https://github.com/carkod/binbot/blob/master/docker-compose.yml) from [Binbot project](https://github.com/carkod/binbot).
2. Use the settings provided in the .vscode folder and run the debugger for Binbot: Api
3. Run Binquant as a single process through `main.py`, which starts websocket ingestion and consumes klines from the shared in-memory queue in the same event loop.

### Parallel calculations

The worker keeps two persistent calculation threads shared by candle indicators
and `top_gainer_short`. Each incoming message's 5-minute and 15-minute candle
frames are built and enriched independently. The strategy then checks its fresh
lower high in a worker and, if present, calculates six-hour price crossings.
Daily stretch context also runs in a worker after the entry checks pass.
These calculations use one evaluation time
and private input snapshots, including separate DataFrames for each job.

At most two snapshots are submitted at once; additional submissions wait before
copying inputs. Cancellation retains capacity until the running calculation
finishes. The pool is shut down when the application exits.

Messages are still processed one at a time. Strategy state, cooldowns, portfolio
selection and trading decisions remain on the main asyncio loop, preserving
their ordering. The websocket input queue is separate and retains its existing
behaviour.

### Swing-pattern gates

The shared lower-high detector defaults to peak separation strictly above 5%
and a negative least-squares slope across all 40 completed candle closes.
`top_gainer_short` instead requires separation strictly above 1% and a negative
slope from the second peak through its two subsequent confirmation candles.
It still requires the confirmation to be the latest completed 15-minute candle
and an initial rise of at least 2% into the first peak. Other strategies retain
the detector's defaults. The
shared higher-low helper requires a rise strictly greater than 5% and a positive
slope across its full completed sample window (BTC lows or market breadth).
For signed breadth, the rise is measured against the absolute first trough;
a zero trough requires a positive rise. Flat slopes fail. Existing fractal
confirmation, freshness and unbroken-trough checks remain. Both calculations
feed trading strategy gates. `top_gainer_short` requires Falling membership,
a fresh lower high, valid swing protection, and acceptable six-hour price
crossings. Liquidity and CVD affect its score and leverage. `dark_knight` uses the shared
higher-low helper for BTC or market-breadth confirmation.

Entry protection reads smaller candles at most once per symbol, timeframe and
candle boundary. `KlinesProvider` owns this cache and shares it with each new
`ContextEvaluator`; failed reads are cached until the next boundary as well.

Binquant requires free-threaded Python 3.15. The `.python-version` file selects
`3.15t` for local development, CI and the Docker dependency build. Use a recent uv
release to install the runtime and dependencies:

```sh
uv sync --locked --all-extras --dev
uv run --locked python main.py
```

Startup checks that the GIL is disabled before connecting to the services, then
logs the worker count and GIL state. A native dependency can re-enable it later;
do not force incompatible extensions to run with `PYTHON_GIL=0`. CI runs the tests
with free-threaded Python and checks that the suite leaves the GIL disabled.

The default Docker build also uses free-threaded Python:

```sh
docker build -t binquant:local .
```

Measure queue lag and peak memory before deploying this variant. The calculation
benchmark does not represent the throughput of the entire trading pipeline.

### Strategy parameter ownership

Autotrade copies explicit `stop_loss`, `take_profit`, `trailing_profit` and
`trailing_deviation` values from strategy signals. Fields omitted by a strategy
retain the autotrade settings. Bollinger spreads remain signal analytics and
do not assign bot protection parameters in `shared/autotrade.py`.
