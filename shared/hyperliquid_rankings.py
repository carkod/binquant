"""Mover rankings and breadth for Hyperliquid, sampled by binquant.

Binbot builds these from KuCoin only. The signal service and the entry agent
each sample on their own machine. Each sample is one request per perp DEX
for every market's mark price, 24h reference price and volume, so the agent
keeps its own short history. A one-hour ranking needs one hour of samples.
"""

import sqlite3
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from threading import Lock
from time import time

from pybinbot import (
    FastestMoverEntry,
    FastestMoversSnapshot,
    GainerLoserEntry,
    GainersLosersSnapshot,
    HyperliquidFuturesPublic,
    MarketBreadthSeries,
)

SOURCE = "hyperliquid_futures"
# The main DEX and the HIP-3 DEX binbot ingests.
PERP_DEXS = ("", "xyz")
SAMPLE_INTERVAL_SECONDS = 5 * 60
HISTORY_SECONDS = 26 * 60 * 60
LEADERS = 10


class HyperliquidRankings:
    def __init__(
        self,
        market: HyperliquidFuturesPublic,
        path: Path,
        symbol_ids: Callable[[], dict[str, str]],
        clock: Callable[[], float] = time,
    ) -> None:
        """`symbol_ids` maps Hyperliquid names to the binbot ids that can
        take new trades. Each sample saves that id, so a sample ranks the same
        markets every time it is read. Breadth counts every market."""
        self.market = market
        self.path = path
        self.symbol_ids = symbol_ids
        self.clock = clock
        self._lock = Lock()

    @contextmanager
    def _database(self) -> Iterator[sqlite3.Connection]:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path, timeout=30)) as database:
            with database:
                database.execute(
                    "CREATE TABLE IF NOT EXISTS samples (recorded_at REAL, name TEXT, "
                    "price REAL, change_24h REAL, turnover REAL, symbol TEXT, "
                    "PRIMARY KEY (recorded_at, name))"
                )
                yield database

    def sample(self) -> list[float]:
        """Take a sample when the newest is old enough; return sample times."""
        with self._lock, self._database() as database:
            now = self.clock()
            times = [
                row[0]
                for row in database.execute(
                    "SELECT DISTINCT recorded_at FROM samples "
                    "WHERE recorded_at >= ? ORDER BY recorded_at",
                    (now - HISTORY_SECONDS,),
                )
            ]
            if times and now - times[-1] < SAMPLE_INTERVAL_SECONDS:
                return times
            ids = self.symbol_ids()
            rows = []
            for dex in PERP_DEXS:
                for name, context in self.market.get_asset_contexts(dex).items():
                    price = float(context.get("markPx") or 0)
                    reference = float(context.get("prevDayPx") or 0)
                    turnover = float(context.get("dayNtlVlm") or 0)
                    if price > 0 and reference > 0 and turnover > 0:
                        change = (price / reference - 1) * 100
                        rows.append((now, name, price, change, turnover, ids.get(name)))
            if not rows:
                raise ValueError("Hyperliquid returned no tradable markets")
            database.execute(
                "DELETE FROM samples WHERE recorded_at < ?", (now - HISTORY_SECONDS,)
            )
            database.executemany("INSERT INTO samples VALUES (?, ?, ?, ?, ?, ?)", rows)
            return [*times, now]

    def _rows(
        self, recorded_at: float
    ) -> dict[str, tuple[float, float, float, str | None]]:
        """Each market's price, 24h change, turnover and binbot id, if ranked."""
        with self._database() as database:
            return {
                name: (price, change, turnover, symbol)
                for name, price, change, turnover, symbol in database.execute(
                    "SELECT name, price, change_24h, turnover, symbol FROM samples "
                    "WHERE recorded_at = ?",
                    (recorded_at,),
                )
            }

    def fastest_movers(self, limit: int = 10) -> FastestMoversSnapshot:
        times = self.sample()
        latest_at = times[-1]

        def ago(minutes: int) -> float | None:
            """The sample within ten minutes of this age, closest first."""
            close = [
                stamp
                for stamp in times[:-1]
                if abs(latest_at - stamp - minutes * 60) <= 10 * 60
            ]
            return min(
                close,
                key=lambda stamp: abs(latest_at - stamp - minutes * 60),
                default=None,
            )

        hour_at, three_hours_at = ago(60), ago(180)
        movers = []
        if hour_at is not None:
            earlier = self._rows(hour_at)
            oldest = self._rows(three_hours_at) if three_hours_at is not None else {}
            latest = self._rows(latest_at)
            for name, (price, change, turnover, symbol) in latest.items():
                if symbol is None or name not in earlier:
                    continue
                movers.append(
                    FastestMoverEntry(
                        symbol=symbol,
                        price_change_1h_percent=(price / earlier[name][0] - 1) * 100,
                        price_change_3h_percent=(price / oldest[name][0] - 1) * 100
                        if name in oldest
                        else None,
                        price_change_percent=change,
                        last_price=price,
                        turnover_24h=turnover,
                    )
                )
        movers.sort(key=lambda row: row.price_change_1h_percent, reverse=True)
        return FastestMoversSnapshot(
            source=SOURCE,
            recorded_at=datetime.fromtimestamp(latest_at, UTC),
            comparison_at=datetime.fromtimestamp(hour_at, UTC)
            if hour_at is not None
            else None,
            gainers=[row for row in movers if row.price_change_1h_percent > 0][:limit],
            losers=[row for row in reversed(movers) if row.price_change_1h_percent < 0][
                :limit
            ],
        )

    def gainers_losers_series(self, limit: int = 48) -> list[GainersLosersSnapshot]:
        """The 24h leaders of each sample, newest first."""
        snapshots = []
        for stamp in reversed(self.sample()[-limit:]):
            ranked = sorted(
                (
                    GainerLoserEntry(symbol=symbol, price_change_percent=change)
                    for _, change, _, symbol in self._rows(stamp).values()
                    if symbol is not None
                ),
                key=lambda row: row.price_change_percent,
                reverse=True,
            )
            snapshots.append(
                GainersLosersSnapshot(
                    source=SOURCE,
                    recorded_at=datetime.fromtimestamp(stamp, UTC).isoformat(),
                    top_gainers=ranked[:LEADERS],
                    top_losers=ranked[::-1][:LEADERS],
                )
            )
        return snapshots

    def market_breadth(self, size: int = 14) -> MarketBreadthSeries:
        """Advancers against decliners over 24h, newest sample first."""
        series: dict[str, list] = {
            name: [] for name in MarketBreadthSeries.model_fields
        }
        for stamp in reversed(self.sample()[-size:]):
            rows = self._rows(stamp).values()
            gains = [change for _, change, _, _ in rows if change > 0]
            losses = [change for _, change, _, _ in rows if change < 0]
            total = len(gains) + len(losses)
            breadth = (len(gains) - len(losses)) / total if total else 0.0
            movement = sum(gains) - sum(losses)
            series["timestamp"].append(datetime.fromtimestamp(stamp, UTC).isoformat())
            series["advancers"].append(len(gains))
            series["decliners"].append(len(losses))
            series["market_breadth"].append(breadth)
            series["market_breadth_ma"].append(None)
            series["avg_gain"].append(sum(gains) / len(gains) if gains else 0.0)
            series["avg_loss"].append(sum(losses) / len(losses) if losses else 0.0)
            series["total_volume"].append(sum(turnover for _, _, turnover, _ in rows))
            series["strength_index"].append(
                (sum(gains) + sum(losses)) / movement if movement else 0.0
            )
        return MarketBreadthSeries(**series)
