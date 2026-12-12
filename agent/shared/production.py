"""Production API reads, bot logs and approved Update deal writes for local skills."""

import logging
import re
import threading
from asyncio import CancelledError, sleep
from collections.abc import Callable, Generator
from contextlib import contextmanager
from datetime import date
from decimal import ROUND_FLOOR, Decimal
from math import isfinite
from time import monotonic, time
from time import sleep as pause
from typing import Any
from urllib.parse import urlsplit
from uuid import UUID

from aiohttp import ClientConnectionError, ClientTimeout

from pybinbot import (
    BinbotApi,
    BotBase,
    BotModel,
    BotResponse,
    FuturesMarketSnapshot,
    ExchangeId,
    KucoinFutures,
    KucoinKlineIntervals,
    MarketType,
    Position,
    QuoteAssets,
    Status,
    ceil_price_to_tick,
    floor_price_to_tick,
    resolve_tick_size,
    round_numbers,
    round_numbers_ceiling,
)
from requests import HTTPError
from requests.exceptions import ConnectionError as RequestsConnectionError
from requests.exceptions import Timeout as RequestsTimeout

from agent.shared.config import Config

logger = logging.getLogger(__name__)

ENTRY_BOT_NAME = "agent"
MANAGED_MANUAL_BOT_NAMES = frozenset({"terminal", ENTRY_BOT_NAME})
# Bot percentages are settings, not exchange values: Binbot converts them to
# prices from the actual fill and rounds those to the tick. Two decimals keep
# entry-created bots on the same grid the exit workflow accepts and repeats.
PERCENT_DECIMALS = 2


class ProductionApiError(RuntimeError):
    pass


class UnconfirmedWriteError(ProductionApiError):
    """A write may have reached production, but its outcome is unknown or partial.

    The caller must keep its lock until production shows the outcome: releasing
    it would let another update, entry or panic close run before the first one
    is known.
    """


# Longer than any HTTP timeout: an unconfirmed write that still shows no effect
# after this long did not apply.
UNCONFIRMED_WRITE_GRACE_SECONDS = 10 * 60


@contextmanager
def unconfirmed_write(action: str) -> Generator[None]:
    """Report any failure here as a write production may have applied."""
    try:
        yield
    except Exception as error:
        # Worker-written ValueErrors and sanitized ProductionApiErrors are safe
        # to repeat; anything else is reduced to its type.
        detail = (
            str(error)
            if isinstance(error, ProductionApiError) or type(error) is ValueError
            else type(error).__name__
        )
        raise UnconfirmedWriteError(f"{action} is unconfirmed: {detail}") from None


@contextmanager
def production_errors(action: str) -> Generator[None]:
    # HTTP client messages can contain URLs and tokens, so keep only the type.
    try:
        yield
    except ProductionApiError:
        raise
    except Exception as error:
        raise ProductionApiError(
            f"Production {action} failed ({type(error).__name__})"
        ) from None


def safe_error_detail(error: Exception) -> str:
    """Keep trusted backend/validation detail without raw client URLs or tokens."""
    return (
        str(error)
        if isinstance(error, ProductionApiError) or type(error) is ValueError
        else type(error).__name__
    )


def validate_manual_bot(bot: BotModel) -> None:
    """Only manually managed bots with an open position can take an approved update.

    Activating a bot without a filled entry would open a new deal instead of
    updating protection, so the position checks stay alongside the name gate.
    Agent-created bots and legacy terminal bots are managed by this workflow.
    """
    if bot.status != Status.active or bot.market_type != MarketType.FUTURES:
        raise ValueError("Only active futures bots can be updated")
    if bot.name not in MANAGED_MANUAL_BOT_NAMES:
        raise ValueError("Only agent or terminal bots can be updated")
    if bot.deal.opening_price <= 0 or not bot.orders:
        raise ValueError("The bot must have a filled position and existing orders")


def checked_write(response: BotResponse, action: str) -> None:
    # Binbot reports some rejected writes as HTTP 200 with error=1.
    if response.error:
        # Backend rejection text is useful, but never echo credential-bearing
        # payloads, even quoted JSON or multiword authorization values.
        detail = response.message
        if re.search(
            r"(?i)token|password|secret|authorization|api[_-]?key|bearer", detail
        ):
            detail = "Backend details contained credentials and were redacted"
        detail = re.sub(r"https?://\S+", "[redacted URL]", detail)
        raise ProductionApiError(f"Production rejected the {action}: {detail[:500]}")


def bot_status_value(status: Status | str) -> str:
    """Persist a Pydantic str-enum's value, while accepting raw status strings."""
    return str(getattr(status, "value", status))


# Every production read must give up: a request that waits forever holds its
# worker thread, and a held thread keeps the whole assessment process alive.
REQUEST_TIMEOUT_SECONDS = (5, 30)  # connect, read
FETCH_TIMEOUT = ClientTimeout(total=30, connect=5)
# The weekly report is optional context: its read gives up well inside the
# 30 s batch it runs in, so a slow report cannot cancel the required reads.
WEEKLY_REPORT_REQUEST_TIMEOUT = (3, 5)  # connect, read
WEEKLY_REPORT_DEADLINE_SECONDS = 10

# A dropped connection is retried for reads only, so one network blip does not
# cost the run (and the ranking snapshot it would record). Read timeouts are not
# retried: they would overrun the per-read budget. Writes are never retried;
# an uncertain write must be inspected, not repeated.
READ_RETRIES = 2
READ_RETRY_BACKOFF_SECONDS = 0.5
SLOW_READ_SECONDS = 5.0


class RequestStats:
    """Counts of notable reads in one run, safe to update from worker threads."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counts = {"retries": 0, "failures": 0, "slow": 0}

    def record(self, kind: str) -> None:
        with self._lock:
            self._counts[kind] += 1

    def reset(self) -> None:
        with self._lock:
            self._counts = dict.fromkeys(self._counts, 0)

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return dict(self._counts)


REQUEST_STATS = RequestStats()


def _describe(args: tuple[Any, ...], kwargs: dict[str, Any]) -> tuple[str, str]:
    """Method and endpoint path of a call; never the query string or headers."""
    url = kwargs.get("url", args[0] if args else "")
    method = kwargs.get("method", args[1] if len(args) > 1 else "GET")
    return str(method).upper(), urlsplit(str(url)).path or "/"


def _attempts(method: str) -> int:
    """Tries for a call: reads get retries, anything else exactly one."""
    return 1 + READ_RETRIES if method == "GET" else 1


def _note_success(method: str, path: str, started: float) -> None:
    elapsed = monotonic() - started
    if elapsed >= SLOW_READ_SECONDS:
        REQUEST_STATS.record("slow")
        logger.warning("slow read: %s %s took %.1fs", method, path, elapsed)


def _note_failure(
    method: str, path: str, started: float, attempt: int, attempts: int, error: str
) -> None:
    """Log a failed attempt; error is a type name, never a message or URL."""
    elapsed = monotonic() - started
    if attempt < attempts - 1:
        REQUEST_STATS.record("retries")
        logger.warning(
            "read retry: %s %s attempt %d/%d failed after %.1fs (%s)",
            method,
            path,
            attempt + 1,
            attempts,
            elapsed,
            error,
        )
    else:
        REQUEST_STATS.record("failures")
        logger.warning(
            "read failed: %s %s after %.1fs on attempt %d/%d (%s)",
            method,
            path,
            elapsed,
            attempt + 1,
            attempts,
            error,
        )


class BoundedBinbotApi(BinbotApi):
    """BinbotApi whose requests always carry a timeout, and reads a few retries.

    pybinbot's `request` and `fetch` pass no timeout unless a method sets one, so
    the rest wait on a stalled connection indefinitely. An explicit timeout from a
    caller (some reads allow 90 s) is kept. Failed, retried and slow reads are
    logged by endpoint path only, so a stall can be traced later.
    """

    def request(self, *args: Any, **kwargs: Any) -> dict[Any, Any]:
        kwargs.setdefault("timeout", REQUEST_TIMEOUT_SECONDS)
        method, path = _describe(args, kwargs)
        attempts = _attempts(method)
        for attempt in range(attempts):
            started = monotonic()
            try:
                result = super().request(*args, **kwargs)
            except RequestsConnectionError as error:
                _note_failure(
                    method, path, started, attempt, attempts, type(error).__name__
                )
                if attempt == attempts - 1:
                    raise
                pause(READ_RETRY_BACKOFF_SECONDS * 2**attempt)
            except RequestsTimeout as error:
                _note_failure(
                    method, path, started, attempts - 1, attempts, type(error).__name__
                )
                raise
            else:
                _note_success(method, path, started)
                return result
        raise AssertionError("unreachable")

    async def fetch(self, *args: Any, **kwargs: Any) -> dict[Any, Any]:
        kwargs.setdefault("timeout", FETCH_TIMEOUT)
        method, path = _describe(args, kwargs)
        attempts = _attempts(method)
        for attempt in range(attempts):
            started = monotonic()
            try:
                result = await super().fetch(*args, **kwargs)
            except ClientConnectionError as error:
                _note_failure(
                    method, path, started, attempt, attempts, type(error).__name__
                )
                if attempt == attempts - 1:
                    raise
                await sleep(READ_RETRY_BACKOFF_SECONDS * 2**attempt)
            except TimeoutError as error:
                _note_failure(
                    method, path, started, attempts - 1, attempts, type(error).__name__
                )
                raise
            except CancelledError:
                # A caller's timeout stopped this read mid-flight: the stall.
                REQUEST_STATS.record("failures")
                logger.warning(
                    "read cancelled: %s %s after %.1fs",
                    method,
                    path,
                    monotonic() - started,
                )
                raise
            else:
                _note_success(method, path, started)
                return result
        raise AssertionError("unreachable")


class ProductionApi:
    def __init__(self, config: Config) -> None:
        self.client = BoundedBinbotApi(
            base_url=config.api_base_url,
            service_email=config.service_email,
            service_password=config.service_password,
        )
        # Public candle endpoints do not require KuCoin credentials.
        self.kucoin_futures = KucoinFutures(key="", secret="", passphrase="")
        self.kucoin_uta_market = (
            self.kucoin_futures.futures_client.rest_service()
            .get_uta_service()
            .get_market_api()
        )
        self.weekly_report_url = f"{config.api_base_url}/charts/weekly-report"

    def weekly_report(self, report_date: date | None = None) -> dict[str, Any] | None:
        """Read the stored weekly research report, or None when none is stored.

        Without `report_date` Binbot returns the latest report. The endpoint is
        public, so no service login is needed. The report schema lives in
        Binbot (`api.charts.models.WeeklyReport`); this returns its JSON as is.
        """
        params = {} if report_date is None else {"report_date": report_date.isoformat()}
        with production_errors("weekly report read"):
            try:
                response = self.client.request(
                    url=self.weekly_report_url,
                    params=params,
                    authenticate=False,
                    timeout=WEEKLY_REPORT_REQUEST_TIMEOUT,
                )
            except HTTPError as error:
                if error.response is not None and error.response.status_code == 404:
                    return None
                raise
        report = response.get("data")
        if not isinstance(report, dict) or not isinstance(report.get("assets"), list):
            raise ProductionApiError("Production returned an invalid weekly report")
        if (
            report_date is not None
            and report.get("report_date") != report_date.isoformat()
        ):
            raise ProductionApiError("Production returned a different weekly report")
        return report

    def market_candle_fallbacks(self, symbol: str, intervals: set[int]) -> dict:
        """Read missing native futures candle intervals from KuCoin's public API."""
        result = {}
        for interval in KucoinKlineIntervals:
            minutes = interval.to_minutes()
            if minutes not in intervals:
                continue
            try:
                response = self.kucoin_uta_market.get_klines(
                    **{
                        "symbol": symbol,
                        "tradeType": "FUTURES",
                        "klineType": "TRADE",
                        "interval": interval.value,
                    }
                )
                data = response.data
                raw_rows = data.get("list", []) if isinstance(data, dict) else []
                rows = sorted(
                    (
                        [
                            int(float(row[0]) * 1000),
                            *(float(value) for value in row[1:6]),
                        ]
                        for row in raw_rows
                        if len(row) >= 6
                    ),
                    key=lambda row: row[0],
                )
                result[minutes] = {
                    "observed_at": time(),
                    "data": rows,
                    "source_interval": interval.value,
                }
            except Exception as error:
                result[minutes] = {"error": type(error).__name__}
        return result

    def exit_candle_fallbacks(self, symbol: str, intervals: set[int]) -> dict:
        """Backward-compatible name for exit workflow candle fallbacks."""
        return self.market_candle_fallbacks(symbol, intervals)

    def get_bot(self, bot_id: UUID) -> BotModel:
        with production_errors("bot read"):
            bot = self.client.get_bot(str(bot_id))
        if bot.id != bot_id:
            raise ProductionApiError("Production returned a different bot")
        return bot

    def active_futures_bots(self) -> list[BotModel]:
        with production_errors("bot list read"):
            bots = self.client.get_bots(status=Status.active)
        return [
            bot
            for bot in bots
            if bot.status == Status.active
            and bot.market_type == MarketType.FUTURES
            and bot.pair.endswith("USDTM")
        ]

    def market_snapshot(self, symbol: str) -> FuturesMarketSnapshot:
        with production_errors("market read"):
            try:
                snapshot = self.client.get_futures_market(symbol)
            except HTTPError as error:
                if error.response is not None and error.response.status_code == 404:
                    raise ProductionApiError(
                        f"Production futures-market request for {symbol} returned HTTP 404. "
                        "Check that /charts/futures-market is deployed and the symbol is supported."
                    ) from None
                raise
        if snapshot.symbol != symbol:
            raise ProductionApiError("Production returned a different market symbol")
        return snapshot

    def entry_parameters(
        self,
        symbol: str,
        position: str,
        entry: float,
        invalidation: float,
        *,
        futures_leverage: int | None = None,
        trailing_profit: float,
        trailing_deviation: float,
    ) -> BotBase:
        """Reuse account sizing and leverage; protection comes from the skill.

        The snapped entry is sent as ``entry_price``: Binbot anchors its fresh
        order-book entry on it, rejects the entry once the book has crossed the
        invalidation, and keeps the stop at the invalidation after the fill.

        Entry and invalidation are snapped to the tick stored in Binbot's symbol
        table, which is re-ingested from KuCoin. They round away from each other,
        so the stop distance is never shorter than decided. Percentages are
        rounded down to two decimals with pybinbot's ``round_numbers``.
        """
        trailing_profit = round_numbers(trailing_profit, PERCENT_DECIMALS)
        trailing_deviation = round_numbers(trailing_deviation, PERCENT_DECIMALS)
        if not 0 < trailing_deviation < trailing_profit <= 100:
            raise ValueError(
                "Trailing deviation must be positive and below trailing profit"
            )
        with production_errors("entry settings read"):
            settings = self.client.get_autotrade_settings()
            metadata = self.client.get_single_symbol(symbol)
        if settings.fiat != "USDT" or settings.exchange_id != "kucoin":
            raise ValueError("Entry creation requires KuCoin USDT settings")
        if futures_leverage is not None and not 1 <= futures_leverage <= 5:
            raise ValueError("Entry leverage must be between 1x and 5x")
        if settings.base_order_size <= 0 or entry <= 0 or invalidation <= 0:
            raise ValueError("Entry margin and price must be positive")
        direction = -1 if position == Position.short else 1
        if (entry - invalidation) * direction <= 0:
            raise ValueError("Entry invalidation is on the wrong side")
        tick_size = resolve_tick_size(None, metadata.price_precision)
        if direction > 0:
            entry = ceil_price_to_tick(entry, tick_size)
            invalidation = floor_price_to_tick(invalidation, tick_size)
        else:
            entry = floor_price_to_tick(entry, tick_size)
            invalidation = ceil_price_to_tick(invalidation, tick_size)
        # Exact decimal arithmetic: as floats, a stop that is exactly 2% away can
        # come out as 1.9999999999999998 and floor to 1.99.
        stop_loss = float(
            (
                abs(Decimal(str(entry)) - Decimal(str(invalidation)))
                / Decimal(str(entry))
                * 100
            ).quantize(Decimal(1).scaleb(-PERCENT_DECIMALS), rounding=ROUND_FLOOR)
        )
        if stop_loss <= 0:
            raise ValueError("Entry and invalidation are too close for the exchange")
        return BotBase(
            pair=symbol,
            name=ENTRY_BOT_NAME,
            mode="autotrade",
            market_type=MarketType.FUTURES,
            position=Position(position),
            entry_price=entry,
            fiat="USDT",
            quote_asset=QuoteAssets.USDT,
            fiat_order_size=settings.base_order_size,
            futures_leverage=futures_leverage or metadata.futures_leverage,
            stop_loss=stop_loss,
            take_profit=trailing_profit,
            trailing=True,
            trailing_profit=trailing_profit,
            trailing_deviation=trailing_deviation,
            close_condition=settings.close_condition,
            dynamic_trailing=True,
            dynamic_position_sizing=False,
        )

    def entry_required_margin(self) -> float:
        """Read the same unleveraged margin used by entry_parameters."""
        with production_errors("entry settings read"):
            settings = self.client.get_autotrade_settings()
        if settings.fiat != "USDT" or settings.exchange_id != "kucoin":
            raise ValueError("Entry creation requires KuCoin USDT settings")
        margin = settings.base_order_size
        if not isfinite(margin) or margin <= 0:
            raise ValueError("Entry margin must be positive and finite")
        return float(margin)

    def available_funds(self) -> float:
        """Read available KuCoin USDT through Binbot's authenticated account API."""
        with production_errors("KuCoin USDT available funds read"):
            available = self.client.get_available_fiat(
                ExchangeId.KUCOIN.value, fiat="USDT"
            )
        if not isfinite(available) or available < 0:
            raise ProductionApiError("Production returned invalid available funds")
        return float(available)

    def telegram_delivery_enabled(self) -> bool:
        """Follow the account's Telegram signal switch; absent means enabled."""
        with production_errors("autotrade settings read"):
            settings = self.client.get_autotrade_settings()
        return settings.telegram_signals is not False

    def open_entry(
        self, parameters: BotBase, expires_at: float, on_created: Callable[[UUID], None]
    ) -> BotModel:
        """Create then activate the validated payload once through BinbotApi."""
        if (
            parameters.name != ENTRY_BOT_NAME
            or parameters.market_type != MarketType.FUTURES
            or not parameters.pair.endswith("USDTM")
        ):
            raise ValueError("Only agent USDT futures entries can be created")
        if expires_at <= time():
            raise ValueError("The entry proposal has expired")
        if (
            not parameters.trailing
            or not 0 < parameters.trailing_deviation < parameters.trailing_profit
        ):
            raise ValueError(
                "Entry creation requires enabled trailing with valid protection parameters"
            )
        if parameters.fiat_order_size > self.available_funds():
            raise ValueError("Available USDT funds are below the required entry margin")
        with production_errors("entry exposure read"):
            bots = self.client.get_bots(status=Status.all)
            position = self.client.get_futures_position(parameters.pair)
        if any(
            b.pair == parameters.pair and b.status in {Status.active, Status.pending}
            for b in bots
        ):
            raise ValueError("This symbol already has an active or pending bot")
        if position.current_qty is None or position.current_qty != 0:
            raise ValueError("A confirmed flat exchange position is required")
        if expires_at <= time():
            raise ValueError("The entry proposal has expired")
        # A lost response may hide a created bot; an explicit rejection created none.
        with unconfirmed_write("Bot creation"), production_errors("bot creation"):
            response = self.client.create_bot(parameters)
        checked_write(response, "bot creation")

        # The bot exists: any failure from here leaves it unconfirmed.
        with unconfirmed_write("Entry"):
            if (
                not isinstance(response.data, BotModel)
                or response.data.pair != parameters.pair
            ):
                raise ProductionApiError("Created bot identity could not be confirmed")
            bot_id = response.data.id
            on_created(bot_id)
            for field in (
                "pair",
                "position",
                "name",
                "market_type",
                "fiat_order_size",
                "futures_leverage",
                "stop_loss",
                "trailing",
                "trailing_profit",
                "trailing_deviation",
            ):
                if getattr(response.data, field) != getattr(parameters, field):
                    raise ProductionApiError(
                        "Created bot terms differ from the decision; inactive bot retained for inspection"
                    )
            if expires_at <= time():
                raise ValueError(
                    "Entry expired after creation; inactive bot retained for inspection"
                )
            with production_errors("entry activation"):
                response = self.client.activate_bot(str(bot_id))
            checked_write(response, "entry activation")
            opened = self.get_bot(bot_id)
            if (
                opened.pair != parameters.pair
                or opened.position != parameters.position
                or opened.status not in {Status.active, Status.pending}
                or not opened.trailing
                or opened.trailing_profit != parameters.trailing_profit
                or opened.trailing_deviation != parameters.trailing_deviation
            ):
                raise ProductionApiError(
                    "Entry activation could not be confirmed; inspect the created bot"
                )
        return opened

    def log(self, bot_id: UUID, message: str) -> None:
        """Record an agent action in the bot's own logs; never block the action on it."""
        try:
            self.client.submit_bot_event_logs(str(bot_id), f"[exit-params] {message}")
        except Exception as error:
            logger.warning(
                "Could not write bot log for %s (%s)", bot_id, type(error).__name__
            )

    def panic_close(self, bot_id: UUID, symbol: str) -> BotModel:
        """Deactivate this exact managed bot after an authorized local exit command."""
        bot = self.get_bot(bot_id)
        if (
            bot.pair != symbol
            or bot.status != Status.active
            or bot.market_type != MarketType.FUTURES
            or bot.name not in MANAGED_MANUAL_BOT_NAMES
        ):
            raise ValueError(
                "The selected bot is no longer an active agent or terminal futures bot"
            )
        with production_errors("panic close"):
            response = self.client.deactivate_bot(str(bot_id), algorithmic_close=False)
        checked_write(response, "panic close")
        closed = self.get_bot(bot_id)
        if (
            closed.pair != symbol
            or closed.status not in {Status.completed, Status.closed, Status.inactive}
            or closed.deal.current_position_qty != 0
        ):
            raise ProductionApiError("Panic close could not be confirmed")
        return closed

    def current_price(self, symbol: str) -> float:
        """Public last-trade price through pybinbot's native KuCoin client."""
        with production_errors("current price read"):
            price = self.kucoin_futures.get_ticker_price(symbol)
        if not isfinite(price) or price <= 0:
            raise ProductionApiError("Invalid current price")
        return price

    def break_even_price(self, bot: BotModel) -> float:
        """Estimate a tick-aligned exit including incurred costs and a taker close."""
        with production_errors("break-even inputs"):
            position = self.client.get_futures_position(bot.pair)
            contract = self.kucoin_futures.get_symbol_info(bot.pair)
        if (
            position.current_qty is None
            or position.current_qty == 0
            or (position.current_qty < 0) != (bot.position == Position.short)
            or position.avg_entry_price is None
            or not isfinite(position.avg_entry_price)
            or abs(position.avg_entry_price - bot.deal.opening_price) > 1e-10
        ):
            raise ValueError(
                "Exchange position does not match the bot's opening price and direction"
            )
        multiplier = float(contract.multiplier)
        fee = float(contract.taker_fee_rate)
        tick = float(contract.tick_size)
        pnl = float(position.realised_pnl)
        if (
            not all(isfinite(value) for value in (multiplier, fee, tick, pnl))
            or multiplier <= 0
            or tick <= 0
            or not 0 <= fee < 1
        ):
            raise ValueError("Valid multiplier, fees and tick size are required")
        cost_per_unit = max(0, -pnl) / (abs(position.current_qty) * multiplier)
        if bot.position == Position.short:
            price = (bot.deal.opening_price - cost_per_unit) / (1 + fee)
            return floor_price_to_tick(price, tick)
        price = (bot.deal.opening_price + cost_per_unit) / (1 - fee)
        return ceil_price_to_tick(price, tick)

    def fading_take_profit_price(self, bot: BotModel) -> float:
        """One native tick farther into profit than fee-adjusted break-even."""
        break_even = self.break_even_price(bot)
        with production_errors("take-profit tick read"):
            contract = self.kucoin_futures.get_symbol_info(bot.pair)
        tick = Decimal(str(contract.tick_size))
        direction = -1 if bot.position == Position.short else 1
        price = float(Decimal(str(break_even)) + direction * tick)
        rounding = floor_price_to_tick if direction < 0 else ceil_price_to_tick
        return rounding(price, float(tick))

    def configure_fading_take_profit(
        self, bot: BotModel, target_price: float, captured_at: float
    ) -> BotModel:
        """Recheck a model-selected young-position target immediately before saving.

        The caller owns the existing take_profit_config operation lock. Fees,
        age, identity and target are checked again here so callers cannot bypass
        the assessment constraints by calling this write method directly.
        """
        current = self.get_bot(bot.id)
        validate_manual_bot(current)
        now = time()
        if not -10 <= now - captured_at <= 180:
            raise ValueError("The market snapshot is too old for take profit")
        opened = current.deal.opening_timestamp
        if not opened > 0 or not 0 <= now * 1000 - opened <= 30 * 60 * 1000:
            raise ValueError(
                "Fading take profit requires a position in its first 30 minutes"
            )
        if (
            current.pair != bot.pair
            or current.position != bot.position
            or opened != bot.deal.opening_timestamp
            or current.deal.opening_price != bot.deal.opening_price
            or current.deal.current_position_qty != bot.deal.current_position_qty
        ):
            raise ValueError("Position changed since assessment")
        if (
            current.deal.current_position_qty <= 0
            or current.deal.position_size_order is not None
        ):
            raise ValueError(
                "An open position without a pending sizing order is required"
            )
        if current.deal.trailing_stop_loss_price > 0:
            raise ValueError(
                "An armed trail must not be replaced by fading take profit"
            )
        if not current.trailing and current.take_profit > 0:
            raise ValueError("A fixed take profit is already configured")
        expected = self.fading_take_profit_price(current)
        if target_price != expected:
            raise ValueError(
                "Fee-adjusted one-tick take-profit target changed; reassess"
            )
        price = self.current_price(current.pair)
        direction = -1 if current.position == Position.short else 1
        if (target_price - price) * direction <= 0:
            raise ValueError(
                "The recovery target has already been reached; reassess trailing protection"
            )
        # Network reads above may cross either eligibility boundary.
        now = time()
        if (
            not -10 <= now - captured_at <= 180
            or not 0 <= now * 1000 - opened <= 30 * 60 * 1000
        ):
            raise ValueError(
                "Fading take-profit evidence or position age expired; reassess"
            )

        def check_deadline() -> None:
            now = time()
            if (
                not -10 <= now - captured_at <= 180
                or not 0 <= now * 1000 - opened <= 30 * 60 * 1000
            ):
                raise ValueError(
                    "Fading take-profit evidence or position age expired; reassess"
                )

        return self.configure_fixed_take_profit(
            bot, target_price, eligibility_check=check_deadline
        )

    def configure_fixed_take_profit(
        self,
        bot: BotModel,
        target_price: float,
        *,
        eligibility_check: Callable[[], None] | None = None,
    ) -> BotModel:
        """Disable trailing and save a fixed take profit; binbot places the exchange order."""
        validate_manual_bot(bot)
        current = self.get_bot(bot.id)
        validate_manual_bot(current)
        if any(
            getattr(current, key) != getattr(bot, key)
            for key in BotBase.model_fields
            if key not in {"logs", "updated_at"}
        ):
            raise ValueError("Bot settings changed before take-profit configuration")
        direction = -1 if bot.position == Position.short else 1
        if not isfinite(target_price) or target_price <= 0:
            raise ValueError("Take-profit target must be a finite positive price")
        # Decimal, not float: 110 / 100 - 1 is 0.10000000000000009 as a float,
        # which rounding up would save as 10.01%.
        profit = (
            (Decimal(str(target_price)) / Decimal(str(bot.deal.opening_price)) - 1)
            * 100
            * direction
        )
        if not 0 < profit <= 100:
            raise ValueError(
                "Take-profit target must be beyond the entry and within 100% of it"
            )
        # Round up, away from the entry: binbot places the order from this
        # percentage, so rounding down could put a break-even target below the
        # fees it must cover. Zero would disable the take profit in binbot.
        take_profit_pct = round_numbers_ceiling(profit, PERCENT_DECIMALS)
        # What the saved bot must look like afterwards: unchanged apart from the
        # two fields edited below. Used only to verify the save.
        expected = BotBase.model_validate(
            {**bot.model_dump(), "trailing": False, "take_profit": take_profit_pct}
        )

        def check_model_eligibility(candidate: BotModel) -> None:
            if eligibility_check is None:
                return
            if (
                any(
                    getattr(candidate.deal, key) != getattr(bot.deal, key)
                    for key in (
                        "opening_timestamp",
                        "opening_price",
                        "current_position_qty",
                    )
                )
                or candidate.deal.trailing_stop_loss_price > 0
                or candidate.deal.position_size_order is not None
            ):
                raise ValueError(
                    "Position or armed protection changed before fading take profit"
                )
            eligibility_check()

        check_model_eligibility(current)
        with (
            unconfirmed_write("Fixed take-profit edit"),
            production_errors("fixed take-profit edit"),
        ):
            response = self.client.edit_bot(
                bot.id, trailing=False, take_profit=take_profit_pct
            )
        checked_write(response, "fixed take-profit edit")
        with unconfirmed_write("Fixed take-profit activation"):
            saved = self.get_bot(bot.id)
            validate_manual_bot(saved)
            saved_edit = BotBase.model_validate(saved.model_dump()).model_dump(
                mode="json"
            )
            if any(
                saved_edit[key] != value
                for key, value in expected.model_dump(mode="json").items()
                if key not in {"updated_at", "logs"}
            ):
                raise ValueError("Bot settings changed while saving take profit")
            check_model_eligibility(saved)
            with production_errors("fixed take-profit activation"):
                response = self.client.activate_bot(str(bot.id))
            checked_write(response, "fixed take-profit activation")
            updated = self.get_bot(bot.id)
            validate_manual_bot(updated)
            if (
                updated.trailing
                or updated.take_profit != take_profit_pct
                or updated.stop_loss != bot.stop_loss
            ):
                raise ProductionApiError(
                    "Fixed take-profit settings could not be confirmed"
                )
        return updated

    def update_deal(
        self,
        *,
        bot_id: UUID,
        symbol: str,
        before: dict[str, float],
        after: dict[str, float],
        expires_at: float,
    ) -> None:
        """Save validated exit parameters and run the terminal's Update deal flow.

        The caller owns the auto-approval claim. Expected values and expiry guard
        this non-atomic save/activate operation against superseded proposals.
        """
        fields = {"stop_loss", "trailing_profit", "trailing_deviation"}
        if before.keys() != fields or after.keys() != fields:
            raise ValueError("Update deal requires exactly the three exit parameters")
        changes = {key: value for key, value in after.items() if value != before[key]}
        bot = self.get_bot(bot_id)
        validate_manual_bot(bot)
        if expires_at <= time():
            raise ValueError("The proposal has expired")
        if bot.pair != symbol or any(
            getattr(bot, key) != value for key, value in before.items()
        ):
            raise ValueError("Bot parameters changed after this proposal was created")
        # A lost response may hide a saved edit; an explicit rejection did not save.
        with unconfirmed_write("Bot edit"), production_errors("bot edit"):
            # Send only what the proposal changes. Re-sending an unchanged
            # parameter would overwrite a newer value saved after the check above.
            response = self.client.edit_bot(bot.id, name=ENTRY_BOT_NAME, **changes)
        checked_write(response, "bot edit")

        # The edit is saved: any failure from here leaves a partial update.
        with unconfirmed_write("Update deal"):
            self.log(bot.id, f"Saved approved parameters {changes}")
            # Terminal save and activation are separate HTTP operations.
            saved_bot = self.get_bot(bot.id)
            validate_manual_bot(saved_bot)
            if saved_bot.name != ENTRY_BOT_NAME or any(
                getattr(saved_bot, key) != value for key, value in after.items()
            ):
                raise ValueError("Bot parameters changed while saving this update")
            if expires_at <= time():
                raise ValueError(
                    "The proposal expired after saving; activation was not attempted"
                )
            with production_errors("Update deal"):
                response = self.client.activate_bot(str(bot.id))
            checked_write(response, "Update deal")
            updated_bot = self.get_bot(bot.id)
            validate_manual_bot(updated_bot)
            if updated_bot.name != ENTRY_BOT_NAME or any(
                getattr(updated_bot, key) != value for key, value in after.items()
            ):
                raise ProductionApiError(
                    "The updated bot parameters could not be confirmed"
                )
