# Strategy documentation

Keep strategy descriptions and trading rules in Markdown files in this directory.
The repository [README](../README.md) covers project setup and operation.

`ContextEvaluator` runs `top_gainer_short`, `dark_knight`, and
`top_loser_early_momentum`. These are the concrete strategy implementations
available for algorithm discovery. Top Loser Early Momentum still emits signals,
but autotrade remains disabled for it.

- [Top Gainer Short](top_gainer_short.md)
- [Dark Knight](darkknight.md)

## Shared liquidity assessment

`top_gainer_short` and `dark_knight` assess KuCoin USDT futures order-book
liquidity before recording or notifying a signal. The assessment requires a
spread of at most 0.3% and at least 5,000 USDT on each side within 0.5% of the
midpoint, or 20 times the proposed position notional if larger. Notional is
margin times leverage; book quantities are contracts and use the symbol's
contract multiplier. Only the top 100 levels count.

Missing, malformed, or more than 10-second-old snapshots fail the assessment;
a request has a 3-second waiting limit. A snapshot can be reused for 2 seconds
across these strategies within one evaluation. Limits live in
[shared/order_book_liquidity.py](../shared/order_book_liquidity.py). Accepted
measurements are saved in signal indicators and rejected checks are logged.
`dark_knight` blocks on a failed assessment. `top_gainer_short` deducts one score
point and still emits. A snapshot cannot guarantee liquidity will remain
available when a bot executes or later exits.

## CVD measurement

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
[shared/cvd.py](../shared/cvd.py). The CVD clients and response models require
published pybinbot >= 2.1.4; the project's declared minimum and lockfile include
that functionality.

## Shared swing-pattern gates

The [lower-high detector](../shared/lower_high_pattern.py) defaults to peak
separation strictly above 5% and a negative least-squares slope across all 40
completed candle closes. Top Gainer Short uses the different entry thresholds
documented in [top_gainer_short.md](top_gainer_short.md#entry-requirements).
Other strategies retain the detector's defaults.

The [higher-low helper](../shared/higher_low.py) requires a rise strictly greater
than 5% and a positive slope across its full completed sample window, using BTC
lows or market breadth. For signed breadth, the rise is measured against the
absolute first trough; a zero trough requires a positive rise. Flat slopes fail.
Fractal confirmation, freshness and unbroken-trough checks remain. Dark Knight
uses this helper for BTC or market-breadth confirmation.

## Entry protection and parameter ownership

[shared/swing_protection.py](../shared/swing_protection.py) resolves recent
completed 15m, 5m and 1m structure through the published pybinbot selector.
Entry protection reads smaller candles at most once per symbol, timeframe and
candle boundary. `KlinesProvider` owns this cache and shares it with each new
`ContextEvaluator`; failed reads are cached until the next boundary as well.

Autotrade copies explicit `stop_loss`, `take_profit`, `trailing_profit` and
`trailing_deviation` values from strategy signals. Fields omitted by a strategy
retain the autotrade settings. Bollinger spreads remain signal analytics and
do not assign bot protection parameters in
[shared/autotrade.py](../shared/autotrade.py).
