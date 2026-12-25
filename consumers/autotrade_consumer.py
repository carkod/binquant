import logging
from decimal import ROUND_CEILING, Decimal
from datetime import UTC, datetime
from time import time
from typing import Any

from pybinbot import (
    AutotradeSettingsSchema,
    BinanceKlineIntervals,
    BinbotApi,
    BinbotErrors,
    BotBase,
    EntryMode,
    BotModel,
    Candles,
    ExchangeId,
    GridDeploymentRequest,
    KucoinFutures,
    MarketType,
    Position,
    SignalsConsumer,
    Status,
    round_numbers,
)

from market_regime.grid_only_policy import GridOnlyPolicy
from shared.autotrade import Autotrade
from shared.config import Config
from shared.futures_market import (
    FuturesMarket,
    cap_leverage,
    hyperliquid_market,
)


class AutotradeConsumer:
    FUTURES_REVERSAL_BUFFER = 1.40
    GRID_DEPLOYMENT_ATTEMPT_COOLDOWN_SECONDS = 60 * 60
    # top_loser_early_momentum: disabled 2026-09-28, net-losing in live trading
    # (majority of filled trades lost, ~50% no-fill rate on top).
    DISABLED_STRATEGIES = frozenset(
        {
            "top_loser_early_momentum",
        }
    )
    # Circuit breaker: stop opening new real bots/ladders once today's
    # estimated realized PnL (UTC calendar day) drops to this quote-currency
    # amount or below. Expressed in absolute quote terms rather than a % of
    # account balance because "available balance" swings with how much is
    # currently locked in open positions and isn't a stable denominator.
    # The limit allows roughly two fully stopped 4 USDT-margin positions at
    # 3x leverage while still capping a genuine same-day losing cascade.
    # Revisit if the deployable capital base changes materially.
    DAILY_LOSS_LIMIT_QUOTE = -0.50
    # Mirrors binbot's KucoinPositionDeal.ENTRY_ATR_WINDOW + 3 klines window,
    # used for the same current/completed candle reliability check.
    FUTURES_ENTRY_RELIABILITY_KLINES_LIMIT = 17

    def __init__(
        self,
        autotrade_settings: AutotradeSettingsSchema,
        active_grid_ladders,
        binbot_api: BinbotApi,
    ) -> None:
        self.active_bots: list = []
        self.active_grid_ladders = active_grid_ladders
        self.grid_ladder_attempts: dict[tuple[str, str, str, str], float] = {}
        self.grid_only_policy = GridOnlyPolicy.disabled("not_evaluated")
        self._futures_multiplier_cache: dict[str, float] = {}
        self._kucoin_futures: KucoinFutures | None = None

        # API dependencies
        self.autotrade_settings = autotrade_settings
        self.exchange = autotrade_settings.exchange_id
        self.config = Config()
        self.binbot_api = binbot_api
        self.futures_api: FuturesMarket = (
            hyperliquid_market()
            if self.exchange == ExchangeId.HYPERLIQUID
            else KucoinFutures(
                key=self.config.kucoin_key,
                secret=self.config.kucoin_secret,
                passphrase=self.config.kucoin_passphrase,
            )
        )

    def _exchange_symbol(self, symbol: str) -> str:
        """The market as its exchange names it, for requests to it."""
        if self.exchange == ExchangeId.HYPERLIQUID:
            return self.binbot_api.get_single_symbol(symbol).symbol
        return symbol

    @staticmethod
    def _signal_value(bot_params: BotBase, field_name: str, fallback):
        if field_name in bot_params.model_fields_set:
            value = getattr(bot_params, field_name)
            if value is not None:
                return value

        return fallback

    @staticmethod
    def _required_margin_for_contracts(
        contracts: float,
        price: float,
        multiplier: float,
        futures_leverage: float,
        taker_fee_rate: float,
    ) -> float:
        if contracts <= 0 or price <= 0:
            return 0.0

        notional = contracts * price * multiplier
        initial_margin = notional / futures_leverage
        fees = 2 * notional * taker_fee_rate
        return round_numbers(initial_margin + fees, 8)

    def _resolve_futures_order_size(
        self,
        *,
        symbol: str,
        price: float,
        stop_loss: float,
        fiat_order_size: float,
        available_balance: float,
        futures_leverage: int,
    ) -> float | None:
        """
        Resolve the effective futures fiat_order_size, interpreted as the
        target margin committed to the trade. Auto-scales down to fit
        available_balance after reserving margin for a reversal trade.

        Returns the effective fiat_order_size, or None to skip autotrade.
        Contract count is derived downstream from this margin and current
        price, so a higher price simply means fewer contracts at the same
        committed cash.
        """
        if price <= 0:
            logging.info(
                "Skipping futures autotrade margin check because signal price is missing."
            )
            return fiat_order_size

        if stop_loss <= 0:
            logging.info(
                "Skipping futures autotrade because stop loss is not configured."
            )
            return None

        contract = self.futures_api.get_contract_spec(self._exchange_symbol(symbol))

        multiplier = contract.multiplier
        taker_fee_rate = contract.taker_fee_rate or 0
        # The smallest order is one lot, or on Hyperliquid 10 USDC of value.
        # Orders are whole lots, so the minimum value rounds up to one.
        lot = Decimal(str(contract.lot_size))
        minimum_value_lots = (
            Decimal(str(contract.min_notional))
            / (Decimal(str(price)) * Decimal(str(multiplier)))
            / lot
        ).to_integral_value(rounding=ROUND_CEILING)
        smallest_order = float(max(lot, minimum_value_lots * lot))

        min_step_margin = self._required_margin_for_contracts(
            smallest_order,
            price,
            multiplier,
            futures_leverage,
            taker_fee_rate,
        )
        if min_step_margin <= 0:
            logging.info(
                "Skipping futures autotrade because lot margin is non-positive."
            )
            return None

        reversal_reserve = min_step_margin + self.FUTURES_REVERSAL_BUFFER
        spendable_balance = available_balance - reversal_reserve
        if spendable_balance < min_step_margin:
            logging.info(
                "Not enough funds to autotrade futures bot. "
                "One-lot margin %s plus reversal reserve %s exceeds available balance %s.",
                min_step_margin,
                reversal_reserve,
                available_balance,
            )
            return None

        if fiat_order_size < min_step_margin:
            logging.info(
                "Skipping futures autotrade because requested fiat_order_size %s "
                "is below one-lot margin %s for %s.",
                fiat_order_size,
                min_step_margin,
                symbol,
            )
            return None

        effective_margin = min(fiat_order_size, spendable_balance)

        if effective_margin < fiat_order_size:
            logging.info(
                "Scaling futures fiat_order_size from %s to %s to fit available balance %s.",
                fiat_order_size,
                effective_margin,
                available_balance,
            )

        return round_numbers(effective_margin, 8)

    def futures_reliable_candles_available(
        self, symbol: str, interval: BinanceKlineIntervals
    ) -> bool:
        """
        Return whether KuCoin has the current and completed candles needed
        for futures entry. This mirrors binbot's execution-time reliability
        check so strategies can defer emission and retry on their next tick.
        """
        kucoin_interval = BinanceKlineIntervals(interval).to_kucoin_interval()
        try:
            klines = self.futures_api.get_ui_klines(
                symbol=self._exchange_symbol(symbol),
                interval=kucoin_interval,
                limit=self.FUTURES_ENTRY_RELIABILITY_KLINES_LIMIT,
            )
        except Exception:
            logging.exception(
                "Skipping futures autotrade for %s: unable to load reliable candle data.",
                symbol,
            )
            return False

        completed_candles, current_candle = Candles.partition_closed_candles(
            klines,
            now_ms=int(time() * 1000),
        )
        if not completed_candles or current_candle is None:
            logging.info(
                "Skipping futures autotrade for %s: reliable current and "
                "completed candles are unavailable for futures entry.",
                symbol,
            )
            return False

        return True

    def reached_max_active_autobots(self) -> bool:
        """Keep the configured limit on concurrently active autotrade bots."""
        self.active_bots = self.binbot_api.get_active_pairs()
        return (
            len(self.active_bots) >= self.autotrade_settings.max_active_autotrade_bots
        )

    def _kucoin_market(self) -> FuturesMarket:
        """A KuCoin client, also after autotrade moved to another exchange."""
        if self.exchange == ExchangeId.KUCOIN:
            return self.futures_api
        if self._kucoin_futures is None:
            self._kucoin_futures = KucoinFutures(
                key=self.config.kucoin_key,
                secret=self.config.kucoin_secret,
                passphrase=self.config.kucoin_passphrase,
            )
        return self._kucoin_futures

    def _futures_contract_multiplier(
        self, symbol: str, exchange: ExchangeId
    ) -> float | None:
        """The multiplier on the exchange the bot traded on.

        KuCoin records `filled_size` as a contract count, so it must be scaled
        by the per-symbol multiplier to get a quote-currency PnL (XBTUSDTM is
        0.001). Hyperliquid sizes are in the unit its price quotes, so its
        multiplier is always 1. Returns None on lookup failure so the caller
        can exclude the bot rather than guess.
        """
        if exchange == ExchangeId.HYPERLIQUID:
            return 1.0
        if symbol in self._futures_multiplier_cache:
            return self._futures_multiplier_cache[symbol]
        try:
            multiplier = self._kucoin_market().get_contract_spec(symbol).multiplier
        except Exception:
            logging.exception(
                "Failed to fetch futures contract multiplier for %s; "
                "excluding this bot from today's estimated realized PnL",
                symbol,
            )
            return None
        self._futures_multiplier_cache[symbol] = multiplier
        return multiplier

    def _bot_realized_pnl_quote(self, bot: BotModel) -> float:
        """Estimate a closed bot's realized PnL in quote currency."""
        deal = bot.deal
        if not deal.opening_price or not deal.closing_price or not deal.opening_qty:
            return 0.0
        if str(bot.market_type) == MarketType.FUTURES.value:
            multiplier = self._futures_contract_multiplier(bot.pair, bot.exchange_id)
            if multiplier is None:
                return 0.0
        else:
            # Spot/margin qty is already base-asset-denominated.
            multiplier = 1.0
        direction = 1.0 if str(bot.position) == Position.long.value else -1.0
        gross = (
            (float(deal.closing_price) - float(deal.opening_price))
            * float(deal.opening_qty)
            * multiplier
            * direction
        )
        return (
            gross
            - float(deal.total_commissions or 0)
            - float(deal.total_interests or 0)
        )

    def estimated_daily_realized_pnl(self, collection_name: str = "bots") -> float:
        """Sum estimated realized PnL of bots closed since UTC midnight today."""
        now = datetime.now(UTC)
        start_of_day = now.replace(hour=0, minute=0, second=0, microsecond=0)
        start_date = int(start_of_day.timestamp() * 1000)
        end_date = int(now.timestamp() * 1000)
        closed_today = self.binbot_api.get_bots_by_status(
            start_date=start_date,
            end_date=end_date,
            collection_name=collection_name,
            status=Status.completed,
        )
        return sum(self._bot_realized_pnl_quote(bot) for bot in closed_today)

    def daily_loss_limit_reached(self) -> bool:
        """Circuit breaker: block new real autotrade opens (bots and grid
        ladders alike) once today's estimated realized PnL breaches
        DAILY_LOSS_LIMIT_QUOTE. Resets naturally at UTC midnight. Does not
        apply when autotrade is disabled.

        Deliberately scoped to the `bots` collection only — grid ladders
        are treated as a separately-risk-managed pool (bounded margin per
        ladder, single-active-side guard, stale-ladder panic close) and are
        not folded into this total by design."""
        estimated_pnl = self.estimated_daily_realized_pnl()
        if estimated_pnl <= self.DAILY_LOSS_LIMIT_QUOTE:
            logging.warning(
                "Daily loss limit reached: estimated realized PnL %.4f <= "
                "limit %.4f — blocking new real autotrade opens for the "
                "rest of the UTC day",
                estimated_pnl,
                self.DAILY_LOSS_LIMIT_QUOTE,
            )
            return True
        return False

    @staticmethod
    def _record_value(record: Any, field_name: str) -> Any:
        if isinstance(record, dict):
            return record.get(field_name)
        return getattr(record, field_name, None)

    def _has_active_grid_ladder(
        self, symbol: str, market_type: MarketType | str | None = None
    ) -> bool:
        self.active_grid_ladders = self.binbot_api.get_active_grid_ladders()
        for ladder in self.active_grid_ladders:
            if self._record_value(ladder, "symbol") != symbol:
                continue
            ladder_market_type = self._record_value(ladder, "market_type")
            if market_type is None or ladder_market_type is None:
                return True
            if MarketType(ladder_market_type) == MarketType(market_type):
                return True
        return False

    @staticmethod
    def _grid_ladder_attempt_key(
        params: GridDeploymentRequest,
    ) -> tuple[str, str, str, str]:
        return (
            ExchangeId(params.exchange).value,
            MarketType(params.market_type).value,
            params.symbol,
            params.algorithm_name,
        )

    @staticmethod
    def _grid_ladder_attempt_timestamp(params: GridDeploymentRequest) -> float:
        generated_at = params.generated_at
        if not isinstance(generated_at, datetime):
            return datetime.now(UTC).timestamp()
        if generated_at.tzinfo is None:
            generated_at = generated_at.replace(tzinfo=UTC)
        return generated_at.timestamp()

    def _grid_ladder_attempted_recently(self, params: GridDeploymentRequest) -> bool:
        key = self._grid_ladder_attempt_key(params)
        attempt_ts = self._grid_ladder_attempt_timestamp(params)
        last_attempt_ts = self.grid_ladder_attempts.get(key)
        if last_attempt_ts is None:
            return False

        elapsed = attempt_ts - last_attempt_ts
        if 0 <= elapsed < self.GRID_DEPLOYMENT_ATTEMPT_COOLDOWN_SECONDS:
            logging.info(
                "grid_ladder skipped: recent create attempt for %s within %ss",
                params.symbol,
                self.GRID_DEPLOYMENT_ATTEMPT_COOLDOWN_SECONDS,
            )
            return True

        return False

    def _record_grid_ladder_attempt(self, params: GridDeploymentRequest) -> None:
        key = self._grid_ladder_attempt_key(params)
        self.grid_ladder_attempts[key] = self._grid_ladder_attempt_timestamp(params)

    async def process_grid_deployment(self, data: SignalsConsumer) -> None:
        if not self.autotrade_settings.enable_grid_ladders:
            logging.info("grid_ladder skipped: enable_grid_ladders_disabled")
            return
        params = data.grid_params
        autotrade = data.autotrade and self.autotrade_settings.autotrade
        if not params or not autotrade:
            logging.info("grid_ladder skipped: missing params or autotrade is false")
            return
        if self._grid_ladder_attempted_recently(params):
            return
        if self.daily_loss_limit_reached():
            logging.warning(
                "grid_ladder skipped: daily loss limit reached (symbol=%s)",
                params.symbol,
            )
            return

        symbol = params.symbol
        self.active_bots = self.binbot_api.get_active_pairs(collection_name="bots")
        if symbol in self.active_bots:
            logging.info(
                "grid_ladder skipped: active production bot already owns %s", symbol
            )
            return

        self.active_grid_ladders = self.binbot_api.get_active_grid_ladders()
        grid_allocation_pct = params.allocation_pct
        cash_reserve_pct = params.cash_reserve_pct
        max_active = self.autotrade_settings.grid_max_active_ladders
        if (
            len(self.active_grid_ladders) >= max_active
            or any(
                self._record_value(ladder, "symbol") == symbol
                for ladder in self.active_grid_ladders
            )
            or grid_allocation_pct is None
            or cash_reserve_pct is None
        ):
            logging.info(
                "grid_ladder skipped: active_ladder_limit or symbol_already_active or missing_allocation_params"
            )
            return

        payload = params.model_dump(mode="json")

        try:
            self.binbot_api.calculate_grid_levels(payload)
        except BinbotErrors as e:
            logging.info(e.message)
            return
        except Exception:
            logging.exception(
                "calculate_grid_levels failed for %s; skipping grid ladder create.",
                payload.get("symbol"),
            )
            return

        self._record_grid_ladder_attempt(params)

        try:
            # Two binquant workers can both pass the active-ladder check between
            # the GET and POST, so the POST may 400 against binbot's partial
            # unique index. Log and move on instead of bubbling the exception
            # into the strategy pipeline.
            self.binbot_api.create_grid_ladder(payload)
        except BinbotErrors as e:
            logging.info(e.message)
        except Exception:
            logging.exception(
                "create_grid_ladder failed for %s; another worker may have raced.",
                payload.get("symbol"),
            )

    async def process_autotrade_restrictions(
        self,
        result: SignalsConsumer,
        *,
        futures_entry_candles_validated: bool = False,
    ):
        """
        Refactored autotrade conditions.
        Previously part of process_kline_stream

        1. Checks if we have balance to trade
        2. Check if we need to update websockets
        3. Check if autotrade is enabled
        4. Check if test algorithms (autotrade = False)
        5. Check active strategy
        """
        if result.signal_kind == "grid_deploy":
            await self.process_grid_deployment(result)
            return
        bot_params = result.bot_params
        if bot_params is None:
            logging.info(
                "Skipping autotrade processing because signal is missing bot_params."
            )
            return

        symbol = bot_params.pair
        algorithm_name = bot_params.name
        if algorithm_name in self.DISABLED_STRATEGIES:
            logging.info("Skipping disabled strategy: %s", algorithm_name)
            return

        fiat = self._signal_value(bot_params, "fiat", self.autotrade_settings.fiat)
        requested_fiat_order_size = self._signal_value(
            bot_params,
            "fiat_order_size",
            self.autotrade_settings.base_order_size,
        )
        stop_loss = self._signal_value(
            bot_params, "stop_loss", self.autotrade_settings.stop_loss
        )
        market_type = bot_params.market_type or MarketType.FUTURES

        # enable_grid_ladders is the master switch: when grid ladders are off
        # the grid-only policy must never block standard bots, whatever the
        # breadth reads. This supersedes the temporary staging-only bypass,
        # which existed only to stop the policy starving momentum strategies
        # before the toggle gave us a proper off-switch.
        grid_only_active = (
            self.autotrade_settings.enable_grid_ladders
            and self.grid_only_policy.block_standard_bots
        )

        if grid_only_active and result.autotrade:
            logging.info(
                "Skipping autotrade: grid_only_block (%s)",
                self.grid_only_policy.reason,
            )
            return

        conditional_entry = bot_params.entry_mode == EntryMode.conditional_limit
        if not conditional_entry:
            # Check balance to avoid failed autotrades
            balance_check = self.binbot_api.get_available_fiat(
                exchange=self.exchange, fiat=fiat
            )
            if market_type != MarketType.FUTURES and balance_check < float(
                requested_fiat_order_size
            ):
                logging.info("Not enough funds to autotrade [bots].")
                return

            if (
                ExchangeId(self.exchange) in (ExchangeId.KUCOIN, ExchangeId.HYPERLIQUID)
                and market_type == MarketType.FUTURES
            ):
                candlestick_interval = self._signal_value(
                    bot_params,
                    "candlestick_interval",
                    BinanceKlineIntervals.fifteen_minutes,
                )
                if (
                    not futures_entry_candles_validated
                    and not self.futures_reliable_candles_available(
                        symbol, candlestick_interval
                    )
                ):
                    return

                if "futures_leverage" not in bot_params.model_fields_set:
                    symbol_row = self.binbot_api.get_single_symbol(symbol)
                    bot_params.futures_leverage = cap_leverage(
                        symbol_row.futures_leverage, symbol_row
                    )
                effective_fiat_order_size = self._resolve_futures_order_size(
                    symbol=symbol,
                    price=float(result.current_price),
                    stop_loss=float(stop_loss),
                    fiat_order_size=float(requested_fiat_order_size),
                    available_balance=float(balance_check),
                    futures_leverage=bot_params.futures_leverage,
                )
                if effective_fiat_order_size is None:
                    return
                # Propagate the (possibly scaled) margin to the bot via signal
                # overrides so downstream sizing matches what the gate approved.
                bot_params.fiat_order_size = effective_fiat_order_size

        """
        Real autotrade starts
        """
        if self.autotrade_settings.autotrade and result.autotrade:
            if self.reached_max_active_autobots():
                logging.info(
                    "Reached maximum number of active bots set in controller settings"
                )
            elif self.daily_loss_limit_reached():
                logging.warning(
                    "Skipping autotrade: daily loss limit reached "
                    "(symbol=%s, algorithm=%s)",
                    symbol,
                    algorithm_name,
                )
            elif self._has_active_grid_ladder(symbol, market_type):
                logging.info(
                    "Skipping autotrade: active grid ladder already owns %s", symbol
                )
            elif symbol in self.active_bots:
                logging.info(
                    "Skipping autotrade: active bot already exists for %s", symbol
                )
            else:
                autotrade = Autotrade(
                    pair=symbol,
                    settings=self.autotrade_settings,
                    algorithm_name=algorithm_name,
                    binbot_api=self.binbot_api,
                )
                await autotrade.activate_autotrade(result)
