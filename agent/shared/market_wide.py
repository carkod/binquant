"""Short-lived reuse of market-wide reads across the candidates of one cycle."""

from asyncio import Lock
from collections.abc import Awaitable, Callable
from time import time
from typing import Any

# Only reads that do not depend on the symbol belong here: breadth and the
# gainers/losers series are sampled by a 15-minute cron, and the ranking follows
# the same cadence. The account's open positions come from one KuCoin call for
# every symbol. Writes still read their own symbol's position immediately
# before saving.
MARKET_WIDE_TTL_SECONDS = 30.0

BREADTH = "breadth"
FASTEST_MOVERS = "fastest_movers"
GAINERS_LOSERS = "gainers_losers_series"
MARKET_ACTIVITY = "futures_market_activity"
POSITIONS = "futures_positions"


class MarketWideCache:
    """Share reads that do not depend on the candidate symbol.

    Entries expire after the TTL, so every candidate still sees recent data.
    Failed and empty reads are never stored; the next caller tries again.
    """

    def __init__(
        self,
        *,
        ttl: float = MARKET_WIDE_TTL_SECONDS,
        clock: Callable[[], float] = time,
    ) -> None:
        self.ttl = ttl
        self._clock = clock
        self._entries: dict[str, tuple[float, Any]] = {}
        self._locks: dict[str, Lock] = {}

    def seed(self, name: str, value: Any, fetched_at: float | None = None) -> None:
        """Store a value this cycle already fetched, so it is not read again."""
        if value is not None:
            self._entries[name] = (
                self._clock() if fetched_at is None else fetched_at,
                value,
            )

    def fresh(self, name: str) -> Any | None:
        entry = self._entries.get(name)
        if entry is None:
            return None
        fetched_at, value = entry
        return value if 0 <= self._clock() - fetched_at <= self.ttl else None

    async def get[T](self, name: str, fetch: Callable[[], Awaitable[T]]) -> T:
        lock = self._locks.setdefault(name, Lock())
        async with lock:
            value = self.fresh(name)
            if value is not None:
                return value
            started = self._clock()
            value = await fetch()
            # Age counts from the start of the read, never from its completion.
            self.seed(name, value, started)
            return value
