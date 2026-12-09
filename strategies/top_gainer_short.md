# Top Gainer Short

[top_gainer_short.py](top_gainer_short.py) shorts a fresh 15-minute lower high
for a symbol in the current Falling top-10 ranking. Autotrade runs in staging
and production; development emits notifications only. Recovery and dynamic
position sizing are disabled.

## Entry requirements

The dashboard's Falling ranking is a hard entry requirement: the symbol must
be in `losers` from `/charts/fastest_movers?limit=10`, ranked by negative one-hour
price change. This is separate from the 24-hour top-gainer score bonus.
`KlinesProvider` refreshes the ranking once per 15-minute cycle and passes it
to `ContextEvaluator`.

Missing rankings, snapshots older than 45 minutes or in the future, wrong
sources, and missing or invalid one-hour comparisons block entry. Three-hour
changes are context only. A failed refresh retains the prior snapshot, subject
to the same freshness requirement.

The lower-high trigger requires peak separation strictly above 1%, an initial
rise of at least 2% into the first peak, and a negative slope from the second
peak through its two subsequent confirmation candles. Confirmation must be the
latest completed 15-minute candle. Entry is rejected if price has reclaimed
the second peak, if no valid recent swing protection is available, or if there
are three or more current-price crossings over six hours, including wicks.
The crossing check requires valid candle history. BTC/breadth higher-low
confirmation is not an entry requirement.

## Score and leverage

The score combines the following components:

| Component | Score change |
| --- | ---: |
| Base | +1.0 |
| Fresh top-10 gainer membership with a latest 24-hour gain strictly above 20% | +2.0 |
| Maximum 24-hour gain during the continuous top-10 watch at least 20% | +0.5 |
| Record gain compared with prior daily candles | +0.5 |
| New high above prior daily highs | +0.5 |
| Extension at least 100% above the prior median daily close | +0.5 |
| Each six-hour current-price crossing, up to two | -0.1 |
| Failed or unavailable liquidity assessment | -1.0 |
| Non-falling or unavailable symbol CVD | -1.0 |

Stretch comparisons use at least 14 daily candles preceding the last seven-day
window. Missing optional ranking or daily history does not invent bonus points.

The final score is floored at 0.8 and maps to whole leverage levels from 1x to
5x on the 0.8–5.0 scale. Values are scaled linearly and rounded to the nearest
whole level, with ties rounded up. For example, score 3.5 maps to 4x leverage.
`futures_leverage_score_min` and `futures_leverage_score_max` record these score
bounds in signal indicators. Initial margin comes from the autotrade settings'
`base_order_size` and stays unchanged by the score.

## Liquidity and CVD

Liquidity and CVD are soft score checks. The strategy reads
`/charts/cvd-symbol` and the order book concurrently after the structural entry
checks pass. Falling CVD requires a negative regression slope and Pearson
r <= -0.70. A non-falling or unavailable symbol CVD assessment deducts one score
point, independently of the one-point liquidity penalty. Market-wide CVD is no
longer used: it was almost always flat, so it deducted a point from most signals
without separating them.

Liquidity is assessed at the notional implied by the score before soft
penalties; the final submitted notional can only be smaller or equal. The
[shared assessment rules](readme.md#shared-liquidity-assessment) define the
order-book limits; [CVD measurement](readme.md#cvd-measurement) defines coverage,
freshness and direction classification.

All assessments and penalties are stored in signal indicators. Telegram shows
one final score with the entry, leverage, margin, stop and trailing settings.
A signal emitted with penalties consumes its setup through normal duplicate
protection.

## Execution and protection

Entry uses a conditional limit at the signal price. The entry expires when its
protection swing reaches three hours old. A recent refined swing supplies a
full-position stop within 2.5% of entry; the strategy applies a 2% buffer and
does not clip an unsafe structural stop to force an entry. Trailing profit
activates at 4.5%, with deviation equal to the selected protection distance.
The pair cooldown is 60 minutes.

See [entry protection and parameter ownership](readme.md#entry-protection-and-parameter-ownership)
for the shared selector, candle cache and bot-parameter merge.

## Calculation workers

The strategy checks its fresh lower high in a worker and, if present, calculates
six-hour price crossings. Daily stretch context also runs in a worker after the
entry checks pass. These calculations use one evaluation time and private
input snapshots. Strategy state, cooldowns and dispatch remain on the main
asyncio loop.
