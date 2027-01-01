"""Production API reads, bot logs and Update deal writes for local skills."""

import logging
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from datetime import date
from decimal import ROUND_CEILING, Decimal
from math import isfinite, nextafter
from time import time
from typing import Any
from uuid import UUID

from kucoin_universal_sdk.generate.futures.positions.model_get_position_details_resp import (
    GetPositionDetailsResp,
)
from kucoin_universal_sdk.generate.futures.positions.model_get_position_list_data import (
    GetPositionListData,
)
from kucoin_universal_sdk.generate.futures.market.model_get_part_order_book_req import (
    GetPartOrderBookReqBuilder,
)
from pybinbot import (
    AutotradeSettingsSchema,
    BotBase,
    BotModel,
    ContractSpec,
    EntryMode,
    ExchangeId,
    KucoinFutures,
    KucoinKlineIntervals,
    MarketType,
    Position,
    QuoteAssets,
    Status,
    ceil_price_to_tick,
    floor_price_to_tick,
    round_numbers,
    round_numbers_ceiling,
    tick_size_at_price,
)
from requests import HTTPError

from shared.futures_market import cap_leverage
from agent.api.bounded_binbot_api import BoundedBinbotApi
from agent.api.constants import (
    ENTRY_BOT_NAME,
    KUCOIN_FUTURES_URL,
    MANAGED_MANUAL_BOT_NAMES,
    MARKET_CANDLE_WINDOWS,
    OPEN_INTEREST_HISTORY_POINTS,
    PERCENT_DECIMALS,
    DECISION_WINDOW_SECONDS,
    WEEKLY_REPORT_REQUEST_TIMEOUT,
)
from agent.api.exceptions import CloseRejected, EntryRiskHold, ProductionApiError
from agent.api.utils import (
    checked_write,
    production_errors,
    unconfirmed_write,
    validate_manual_bot,
)
from agent.shared.config import Config
from agent.shared.models import (
    FuturesMarketSnapshot,
    HyperliquidPosition,
    MarketObservation,
)
from agent.shared.risk import contract_price_terms, widens_stop
from agent.shared.utils import position_direction, trail_armed

logger = logging.getLogger(__name__)


class ProductionApi:
    """Production reads and bot writes for a KuCoin account. See
    HyperliquidProductionApi for what differs on Hyperliquid."""

    # Entries need symbol CVD on KuCoin, where Binbot can backfill it.
    cvd_required = True
    exchange_id = ExchangeId.KUCOIN
    fiat = "USDT"
    quote_asset = QuoteAssets.USDT
    contract_suffix = "USDTM"
    btc_contract = "XBTUSDTM"
    position_model: type[GetPositionListData | HyperliquidPosition] = (
        GetPositionListData
    )
    # A KucoinFutures here; the Hyperliquid subclass holds its own client.
    futures_market: Any

    def __init__(self, config: Config) -> None:
        self.client = BoundedBinbotApi(
            base_url=config.api_base_url,
            service_email=config.service_email,
            service_password=config.service_password,
        )
        # Public candle endpoints do not require KuCoin credentials.
        self.futures_market = KucoinFutures(key="", secret="", passphrase="")
        self.kucoin_uta_market = (
            self.futures_market.futures_client.rest_service()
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

    def get_bot(self, bot_id: UUID) -> BotModel:
        with production_errors("bot read"):
            bot = self.client.get_bot(str(bot_id))
        if bot.id != bot_id:
            raise ProductionApiError("Production returned a different bot")
        return bot

    def matches_market(self, bot: BotModel) -> bool:
        return (
            bot.exchange_id == self.exchange_id
            and bot.fiat == self.fiat
            and bot.pair.endswith(self.contract_suffix)
        )

    def active_futures_bots(self) -> list[BotModel]:
        with production_errors("bot list read"):
            bots = self.client.get_bots(status=Status.active)
        return [
            bot
            for bot in bots
            if bot.status == Status.active
            and bot.market_type == MarketType.FUTURES
            and self.matches_market(bot)
        ]

    def _market_reads(self, symbol: str) -> dict[str, Callable[[], Any]]:
        """Every source of a market snapshot, read from KuCoin's public API
        through pybinbot, so every read passes its rate-limit check."""
        now_ms = int(time() * 1000)

        def public_data(source: str, path: str, params: dict[str, str | int]) -> Any:
            payload = self.futures_market.public_get(
                f"{KUCOIN_FUTURES_URL}{path}", params, source
            )
            if payload.get("code") != "200000":
                raise ValueError("KuCoin rejected the market-data request")
            return payload["data"]

        return {
            "contract": partial(
                public_data, "contract", f"/api/v1/contracts/{symbol}", {}
            ),
            "book": partial(
                public_data, "book", "/api/v1/level2/depth100", {"symbol": symbol}
            ),
            "trades": partial(
                public_data, "trades", "/api/v1/trade/history", {"symbol": symbol}
            ),
            "open_interest": partial(
                self.futures_market.get_open_interest_history,
                symbol,
                "5min",
                OPEN_INTEREST_HISTORY_POINTS,
            ),
            **{
                f"candles_{minutes}": partial(
                    self.futures_market.get_completed_klines,
                    symbol,
                    minutes,
                    count,
                    now_ms,
                )
                for minutes, count in MARKET_CANDLE_WINDOWS.items()
            },
        }

    def _observe(
        self, symbol: str, reads: dict[str, Callable[[], Any]], known: dict
    ) -> FuturesMarketSnapshot:
        """Read the sources together. Each keeps its own observation time; a
        failed source records its error type and the others are still returned."""

        def observe(read: Callable[[], Any]) -> MarketObservation:
            try:
                data = read()
                return MarketObservation(observed_at=time(), data=data)
            except Exception as error:
                return MarketObservation(observed_at=time(), error=type(error).__name__)

        with ThreadPoolExecutor(max_workers=4) as pool:
            pending = {
                name: pool.submit(observe, read)
                for name, read in reads.items()
                if name not in known
            }
            sources = {name: result.result() for name, result in pending.items()}
        return FuturesMarketSnapshot(
            symbol=symbol,
            captured_at=time(),
            sources={**known, **sources},
            cvd_required=self.cvd_required,
        )

    def entry_screen(self, symbol: str) -> FuturesMarketSnapshot:
        """Only the price and the 15m candles: enough to reject most candidates
        for a fraction of the exchange's request limit."""
        reads = self._market_reads(symbol)
        return self._observe(
            symbol, {name: reads[name] for name in ("contract", "candles_15")}, {}
        )

    def market_snapshot(
        self, symbol: str, known: dict[str, MarketObservation] | None = None
    ) -> FuturesMarketSnapshot:
        """
        Contract, order book, trade tape, 5m open interest and completed candles for one futures
        symbol. `known` sources were just read, so they are not requested again.
        """
        return self._observe(symbol, self._market_reads(symbol), known or {})

    def entry_parameters(
        self,
        symbol: str,
        position: str,
        entry: float,
        invalidation: float,
        *,
        entry_mode: EntryMode = EntryMode.conditional_limit,
        entry_expires_at: int | None = None,
        futures_leverage: int | None = None,
        trailing_profit: float,
        trailing_deviation: float,
    ) -> BotBase:
        """Build an explicit limit or an immediate entry with a quote reference.

        Immediate entries use ``entry`` only to calculate the stop percentage;
        Binbot receives no entry price. Conditional entries send a tick-aligned
        limit. Both modes measure the saved stop percentage from the actual fill.

        Entry and invalidation are snapped to the tick stored in Binbot's symbol
        table, which is re-ingested from KuCoin. Limits round toward a better
        fill; invalidation rounds outward. Trailing percentages are
        rounded down to two decimals with pybinbot's ``round_numbers``. The stop
        percentage rounds up so the reference stop stays beyond the chosen
        invalidation. The actual fill determines the final stop price.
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
        self._require_entry_settings(settings)
        if futures_leverage is not None and not 1 <= futures_leverage <= 5:
            raise ValueError("Entry leverage must be between 1x and 5x")
        if settings.base_order_size <= 0 or entry <= 0 or invalidation <= 0:
            raise ValueError("Entry margin and price must be positive")
        if entry_expires_at is not None:
            if entry_mode != EntryMode.conditional_limit:
                raise ValueError("Only conditional limits can specify an entry expiry")
            if entry_expires_at <= time() * 1000:
                raise EntryRiskHold("The conditional entry deadline has passed")
        direction = position_direction(position)
        if (entry - invalidation) * direction <= 0:
            raise ValueError("Entry invalidation is on the wrong side")
        # A fixed tick on KuCoin; on Hyperliquid the step grows with the price.
        entry_tick, invalidation_tick = (
            tick_size_at_price(
                price,
                None,
                metadata.price_precision,
                metadata.price_significant_figures,
            )
            for price in (entry, invalidation)
        )
        if direction > 0:
            if entry_mode == EntryMode.conditional_limit:
                entry = floor_price_to_tick(entry, entry_tick)
            invalidation = floor_price_to_tick(invalidation, invalidation_tick)
        else:
            if entry_mode == EntryMode.conditional_limit:
                entry = ceil_price_to_tick(entry, entry_tick)
            invalidation = ceil_price_to_tick(invalidation, invalidation_tick)
        if (entry - invalidation) * direction <= 0:
            raise ValueError("Entry and invalidation coincide after tick rounding")
        # Exact decimal arithmetic: as floats, a stop that is exactly 2% away can
        # come out as 2.0000000000000004 and ceil to 2.01.
        stop_loss = float(
            (
                abs(Decimal(str(entry)) - Decimal(str(invalidation)))
                / Decimal(str(entry))
                * 100
            ).quantize(Decimal(1).scaleb(-PERCENT_DECIMALS), rounding=ROUND_CEILING)
        )
        bot = BotBase(
            pair=symbol,
            name=ENTRY_BOT_NAME,
            mode="autotrade",
            market_type=MarketType.FUTURES,
            position=Position(position),
            fiat=self.fiat,
            quote_asset=self.quote_asset,
            fiat_order_size=settings.base_order_size,
            futures_leverage=cap_leverage(
                futures_leverage or metadata.futures_leverage, metadata
            ),
            stop_loss=stop_loss,
            take_profit=trailing_profit,
            trailing=True,
            trailing_profit=trailing_profit,
            trailing_deviation=trailing_deviation,
            close_condition=settings.close_condition,
            dynamic_trailing=True,
        )
        if entry_mode == EntryMode.conditional_limit:
            bot.entry_price = entry
            if entry_expires_at is not None:
                bot.entry_expires_at = entry_expires_at
        bot.entry_mode = entry_mode
        return bot

    def allowed_leverage(self, symbol: str, leverage: int) -> int:
        """The requested leverage, or the exchange's limit when it is lower.

        Binbot caps a bot silently at creation, so sizing and risk must use the
        capped value here or they describe a trade that will not be opened.
        """
        with production_errors("symbol leverage read"):
            metadata = self.client.get_single_symbol(symbol)
        return cap_leverage(leverage, metadata)

    def _require_entry_settings(self, settings: AutotradeSettingsSchema) -> None:
        if not settings.autotrade:
            raise EntryRiskHold("Autotrade is disabled")
        if settings.fiat != self.fiat or settings.exchange_id != self.exchange_id:
            raise ValueError(
                f"Entry creation requires {self.exchange_id.display_name} "
                f"{self.fiat} settings"
            )

    def use_fiat(self, fiat: str) -> None:
        """Trade in the autotrade settings' fiat."""
        self.fiat = fiat
        self.quote_asset = QuoteAssets(fiat)
        self.contract_suffix = f"{fiat}M"
        self.btc_contract = f"XBT{fiat}M"

    def contract_spec(self, symbol: str) -> ContractSpec:
        return self.futures_market.get_contract_spec(symbol)

    def priced_contract(self, symbol: str) -> ContractSpec:
        """Contract terms with the taker fee to estimate a take profit."""
        return self.contract_spec(symbol)

    def live_priced_contract(self, symbol: str) -> ContractSpec:
        """Contract terms with the current taker fee, to guard a risk limit."""
        return self.contract_spec(symbol)

    def tick_at(self, contract: ContractSpec, price: float) -> float:
        """The price step at `price`. It is fixed on KuCoin."""
        return contract.tick_size

    def position_realised_pnl(self, bot: BotModel, position: Any) -> float:
        """Result already booked on the live position. Negative is a cost."""
        return float(position.realised_pnl)

    def _entry_settings_with_capacity(self) -> AutotradeSettingsSchema:
        with production_errors("entry settings read"):
            settings = self.client.get_autotrade_settings()
        self._require_entry_settings(settings)
        with production_errors("entry capacity read"):
            occupied = len(self.client.get_active_pairs())
        limit = settings.max_active_autotrade_bots
        if occupied >= limit:
            raise EntryRiskHold(f"Active bot limit reached ({occupied}/{limit})")
        return settings

    def entry_required_margin(self) -> float:
        """Read the same unleveraged margin used by entry_parameters."""
        margin = self._entry_settings_with_capacity().base_order_size
        if not isfinite(margin) or margin <= 0:
            raise ValueError("Entry margin must be positive and finite")
        return float(margin)

    def entry_executable_quote(self, symbol: str, position: str) -> float | None:
        """Read the fresh executable side of KuCoin's public futures book."""
        request = GetPartOrderBookReqBuilder().set_size("20").set_symbol(symbol).build()
        with production_errors("entry quote read"):
            book = self.futures_market.futures_market_api.get_part_order_book(request)
        if (
            book.symbol != symbol
            or book.ts is None
            or not -1 <= time() - book.ts / 1e9 <= 15
        ):
            return None
        levels = book.bids if position == Position.short else book.asks
        return levels[0][0] if levels and levels[0] else None

    def available_funds(self) -> float:
        """The margin currency a new entry can use."""
        with production_errors(f"{self.fiat} available funds read"):
            available = self.client.get_available_fiat(
                self.exchange_id.value, fiat=self.fiat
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
        self,
        parameters: BotBase,
        expires_at: float,
        on_created: Callable[[UUID], None],
        *,
        validate_risk: Callable[[], None] | None = None,
    ) -> BotModel:
        """Create then activate the validated payload once through BinbotApi."""
        if "entry_expires_at" in parameters.model_fields_set:
            expires_at = min(expires_at, parameters.entry_expires_at / 1000)
        if (
            parameters.name != ENTRY_BOT_NAME
            or parameters.market_type != MarketType.FUTURES
            or not parameters.pair.endswith(self.contract_suffix)
        ):
            raise ValueError(f"Only agent {self.fiat} futures entries can be created")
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
            raise ValueError("Available funds are below the required entry margin")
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
        self._entry_settings_with_capacity()
        if validate_risk is not None:
            validate_risk()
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
            if (
                "entry_expires_at" in parameters.model_fields_set
                and response.data.entry_expires_at != parameters.entry_expires_at
            ):
                raise ProductionApiError(
                    "Created bot expiry differs from the decision; inactive bot retained for inspection"
                )
            for field in (
                "pair",
                "position",
                "name",
                "market_type",
                "entry_mode",
                "entry_price",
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
            self._entry_settings_with_capacity()
            if validate_risk is not None:
                validate_risk()
            if expires_at <= time():
                raise EntryRiskHold("The entry proposal expired before activation")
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

    def panic_close(
        self,
        bot_id: UUID,
        symbol: str,
        *,
        check: Callable[[BotModel], None] | None = None,
    ) -> BotModel:
        """Deactivate this exact managed bot after an authorized exit decision.

        `check` sees the last read before the write and can still reject it.
        """
        bot = self.get_bot(bot_id)
        if (
            bot.pair != symbol
            or bot.status != Status.active
            or bot.market_type != MarketType.FUTURES
            or bot.name not in MANAGED_MANUAL_BOT_NAMES
        ):
            raise CloseRejected(
                "The selected bot is no longer an active agent or terminal futures bot"
            )
        if check is not None:
            check(bot)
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
            price = self.futures_market.get_ticker_price(symbol)
        if not isfinite(price) or price <= 0:
            raise ProductionApiError("Invalid current price")
        return price

    def break_even_price(
        self,
        bot: BotModel,
        position: GetPositionDetailsResp | GetPositionListData | HyperliquidPosition,
    ) -> float:
        """Estimate a tick-aligned exit including incurred costs and a taker close.

        The caller supplies the live position: an assessment reuses the row
        from the cycle's position list, and a write reads a fresh one
        immediately before saving. KuCoin sizes are contracts, Hyperliquid
        sizes are coins with a multiplier of 1.
        """
        with production_errors("break-even inputs"):
            contract = self.priced_contract(bot.pair)
        if (
            position.current_qty is None
            or position.current_qty == 0
            or (position.current_qty < 0) != (bot.position == Position.short)
            or position.avg_entry_price is None
            or not isfinite(position.avg_entry_price)
            or abs(position.avg_entry_price - bot.deal.opening_price)
            > self.tick_at(contract, bot.deal.opening_price)
        ):
            raise ValueError(
                "Exchange position does not match the bot's opening price and direction"
            )
        multiplier, fee, _ = map(float, contract_price_terms(contract))
        with production_errors("break-even inputs"):
            pnl = self.position_realised_pnl(bot, position)
        if not isfinite(pnl):
            raise ValueError("A finite realized P&L is required for break-even")
        cost_per_unit = max(0, -pnl) / (abs(position.current_qty) * multiplier)
        # The step is that of the target, which can be in another price band
        # than the entry. Round away from the entry.
        if bot.position == Position.short:
            price = (bot.deal.opening_price - cost_per_unit) / (1 + fee)
            return floor_price_to_tick(price, self.tick_at(contract, price))
        price = (bot.deal.opening_price + cost_per_unit) / (1 - fee)
        return ceil_price_to_tick(price, self.tick_at(contract, price))

    def fading_take_profit_price(
        self,
        bot: BotModel,
        position: GetPositionDetailsResp | GetPositionListData | HyperliquidPosition,
    ) -> float:
        """The next valid price farther into profit than fee-adjusted break-even."""
        break_even = self.break_even_price(bot, position)
        with production_errors("take-profit tick read"):
            contract = self.contract_spec(bot.pair)
        direction = position_direction(bot.position)
        # A short that starts on a band boundary steps into the finer band below.
        from_price = break_even if direction > 0 else nextafter(break_even, 0)
        tick = Decimal(str(self.tick_at(contract, from_price)))
        price = float(Decimal(str(break_even)) + direction * tick)
        rounding = floor_price_to_tick if direction < 0 else ceil_price_to_tick
        return rounding(price, float(tick))

    def configure_assessed_take_profit(
        self,
        bot: BotModel,
        target_price: float,
        captured_at: float,
        *,
        young_only: bool,
    ) -> BotModel:
        """Recheck a model-selected target immediately before saving.

        A fading target is limited to the first 30 minutes of a position. A
        choppy-market target has no age limit.

        The caller owns the existing take_profit_config operation lock. Fees,
        age, identity and target are checked again here so callers cannot bypass
        the assessment constraints by calling this write method directly.
        """
        current = self.get_bot(bot.id)
        validate_manual_bot(current)
        now = time()
        if not -10 <= now - captured_at <= DECISION_WINDOW_SECONDS:
            raise ValueError("The market snapshot is too old for take profit")
        opened = current.deal.opening_timestamp
        if young_only and (
            not opened > 0 or not 0 <= now * 1000 - opened <= 30 * 60 * 1000
        ):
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
        if current.deal.current_position_qty <= 0:
            raise ValueError("An open position is required")
        if trail_armed(
            current.position, current.deal.opening_price, current.deal.stop_loss_price
        ):
            raise ValueError(
                "An armed trail must not be replaced by an assessed take profit"
            )
        if not current.trailing and current.take_profit > 0:
            raise ValueError("A fixed take profit is already configured")
        with production_errors("break-even inputs"):
            position = self.client.get_futures_position(current.pair)
        expected = self.fading_take_profit_price(current, position)
        if target_price != expected:
            raise ValueError(
                "Fee-adjusted one-tick take-profit target changed; reassess"
            )
        price = self.current_price(current.pair)
        direction = position_direction(current.position)
        if (target_price - price) * direction <= 0:
            raise ValueError(
                "The take-profit target has already been reached; reassess trailing protection"
            )
        # Network reads above may cross either eligibility boundary.
        now = time()

        def expired(now: float) -> bool:
            return not -10 <= now - captured_at <= DECISION_WINDOW_SECONDS or (
                young_only and not 0 <= now * 1000 - opened <= 30 * 60 * 1000
            )

        if expired(now):
            raise ValueError("Take-profit evidence or position age expired; reassess")

        def check_deadline() -> None:
            if expired(time()):
                raise ValueError(
                    "Take-profit evidence or position age expired; reassess"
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
        direction = position_direction(bot.position)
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
            if any(
                getattr(candidate.deal, key) != getattr(bot.deal, key)
                for key in (
                    "opening_timestamp",
                    "opening_price",
                    "current_position_qty",
                )
            ) or trail_armed(
                candidate.position,
                candidate.deal.opening_price,
                candidate.deal.stop_loss_price,
            ):
                raise ValueError(
                    "Position or armed protection changed before the assessed take profit"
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
        validate_risk: Callable[[BotModel], None] | None = None,
        require_unarmed_trail: bool = False,
    ) -> None:
        """Save validated exit parameters and run the terminal's Update deal flow.

        The caller owns the proposal claim. Expected values and expiry guard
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
        if (
            widens_stop(before["stop_loss"], after["stop_loss"])
            and validate_risk is None
        ):
            raise ValueError("A wider stop requires a risk check")
        if validate_risk is not None:
            validate_risk(bot)
        if require_unarmed_trail:
            # Widening validation can make network calls while a trail arms.
            live_bot = self.get_bot(bot_id) if validate_risk is not None else bot
            if trail_armed(
                live_bot.position,
                live_bot.deal.opening_price,
                live_bot.deal.stop_loss_price,
            ):
                raise ValueError(
                    "An armed trail requires complete 3m, 5m and 15m evidence"
                )
        if validate_risk is not None and expires_at <= time():
            raise ValueError("The proposal expired during the stop-widening risk check")
        # A lost response may hide a saved edit; an explicit rejection did not save.
        with unconfirmed_write("Bot edit"), production_errors("bot edit"):
            # Send only what the proposal changes. Re-sending an unchanged
            # parameter would overwrite a newer value saved after the check above.
            response = self.client.edit_bot(bot.id, name=ENTRY_BOT_NAME, **changes)
        checked_write(response, "bot edit")

        # The edit is saved: any failure from here leaves a partial update.
        with unconfirmed_write("Update deal"):
            self.log(bot.id, f"Saved parameters {changes}")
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
