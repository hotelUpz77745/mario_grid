# Path: MarioGridBot/CORE/runtime.py
# Role: Главный оркестратор рантайма MarioGridBot (прогрев 220д, WS цен + UserDataStream, 0.1s SL-лупа, REST-аудит, TG)

from __future__ import annotations

import asyncio
import contextlib
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from MarioGridBot.ANALYTICS.grid_analytics import GridAnalyticsManager
from MarioGridBot.API.BINANCE.rest_client import BinanceFuturesAsyncClient
from MarioGridBot.API.BINANCE.user_data_stream import BinanceUserDataStream
from MarioGridBot.API.BINANCE.ws_price_stream import BinanceHotPriceStream, PriceTick
from MarioGridBot.API.env_loader import load_dotenv_file
from MarioGridBot.c_log import UnifiedLogger, configure_file_logging
from MarioGridBot.CORE.candle_aggregator import CandleAggregator, timeframe_to_ms
from MarioGridBot.CORE.config_loader import (
    BinanceFuturesConfig,
    StrategyPassport,
    StrictConfigLoader,
    UserDataStreamConfig,
    WsPriceStreamConfig,
)
from MarioGridBot.CORE.FSM.lifecycle_fsm import PositionLifecycleFSM
from MarioGridBot.CORE.FSM.reconciler import ExchangeReconciler
from MarioGridBot.CORE.GRID.grid_builder import GridBuilderFactory, GridCapitalSizer
from MarioGridBot.CORE.GRID.grid_validator import GridValidator
from MarioGridBot.CORE.GRID.topology_healer import GridTopologyHealer
from MarioGridBot.CORE.GRID.zone_ratio_resolver import ZoneRatioResolverFactory
from MarioGridBot.CORE.MARKOV.signal_engine import MarkovSignalEngine
from MarioGridBot.CORE.models import Candle
from MarioGridBot.CORE.runtime_state_store import RuntimeStateStore, atomic_write_json
from MarioGridBot.CORE.spec_manager import SpecManager
from MarioGridBot.TG.tg_adapter import TelegramAdapter, resolve_tg_token_from_env
from MarioGridBot.TG.tg_receiver import MarioGridTelegramReceiver


@dataclass
class GridStrategySlot:
    """Один изолированный торговый слот MarioGrid (свой API-клиент, Марков, FSM, Reconciler, UDS, Analytics)."""

    passport: StrategyPassport
    client: Any
    aggregator: CandleAggregator
    markov_engine: MarkovSignalEngine
    fsm: PositionLifecycleFSM
    reconciler: ExchangeReconciler
    analytics: GridAnalyticsManager
    user_stream: BinanceUserDataStream


class MarioGridRuntime:
    """
    Оркестратор боевого сеточного бота MarioGridBot:
    - собирает все слоты из app.json['active_strategies'];
    - прогревает 220д 4H свечей для Маркова, VPVR и локальных экстремумов;
    - запускает WS цен, UserDataStream (ACCOUNT_UPDATE + ORDER_TRADE_UPDATE), 0.1s SL-лупу, REST-аудит и TG.
    """

    def __init__(
        self,
        app_cfg: Dict[str, Any],
        app_cfg_path: Path,
        bot_dir: Path,
        bf_cfg: BinanceFuturesConfig,
        spec_manager: SpecManager,
        runtime_store: RuntimeStateStore,
        slots: List[GridStrategySlot],
        price_stream: BinanceHotPriceStream,
        public_client: BinanceFuturesAsyncClient,
        tg_adapter: Optional[TelegramAdapter],
        tg_receiver: Optional[MarioGridTelegramReceiver],
    ):
        self.logger = UnifiedLogger("MarioGridRuntime")
        self.app_cfg = app_cfg
        self.app_cfg_path = Path(app_cfg_path)
        self.bot_dir = Path(bot_dir)
        self.bf_cfg = bf_cfg
        self.spec_manager = spec_manager
        self.runtime_store = runtime_store
        self.slots = slots
        self.price_stream = price_stream
        self.public_client = public_client
        self.tg_adapter = tg_adapter
        self.tg_receiver = tg_receiver

        app_sec = app_cfg["app"]
        self.game_loop_interval_sec: float = float(app_sec["game_loop_interval_sec"])
        self.rest_failsafe_sec: float = float(app_sec["rest_failsafe_sec"])
        tg_enabled = bool(app_cfg["telegram"]["enabled"])
        auto_start = bool(app_sec["auto_start"])
        self.is_paused: bool = (not auto_start) if tg_enabled else False
        self.is_running: bool = False
        self._alert_loop: Optional[asyncio.AbstractEventLoop] = None

    def _dispatch_tg_alert(self, html_text: str) -> None:
        if self.tg_adapter is None or not self.tg_adapter.token:
            return
        try:
            loop = self._alert_loop or asyncio.get_running_loop()
            loop.create_task(self.tg_adapter.send_alert(html_text))
        except RuntimeError:
            pass

    def start_trading(self, persist_app_cfg: bool = True) -> bool:
        if not self.is_paused:
            return False
        self.is_paused = False
        for slot in self.slots:
            slot.fsm.set_trading_enabled(True)
        if persist_app_cfg:
            self._persist_auto_start(True)
        self.logger.info("Trading state switched -> RUNNING")
        return True

    def stop_trading(self, persist_app_cfg: bool = True) -> bool:
        if self.is_paused:
            return False
        self.is_paused = True
        for slot in self.slots:
            slot.fsm.set_trading_enabled(False)
        if persist_app_cfg:
            self._persist_auto_start(False)
        self.logger.info("Trading state switched -> PAUSED (open grids, Ping-Pong & SL still monitored)")
        return True

    def _persist_auto_start(self, value: bool) -> None:
        try:
            self.app_cfg["app"]["auto_start"] = bool(value)
            atomic_write_json(self.app_cfg_path, self.app_cfg)
        except Exception as exc:
            self.logger.warning(f"Failed to persist app.auto_start={value}: {exc}")

    @classmethod
    def from_app_config(
        cls,
        app_cfg_path: Path,
        bot_dir: Path,
        client_factory: Optional[Callable[[BinanceFuturesConfig, str, str], Any]] = None,
        configure_logs: bool = True,
    ) -> "MarioGridRuntime":
        cfg_path = Path(app_cfg_path).resolve()
        b_dir = Path(bot_dir).resolve()
        load_dotenv_file(b_dir.parent / ".env")
        app_cfg = StrictConfigLoader.read_json(cfg_path)

        logs_dir = (b_dir / str(app_cfg["paths"]["logs_dir"])).resolve()
        if configure_logs:
            lc = app_cfg["logging"]
            configure_file_logging(
                logs_dir=logs_dir,
                level=str(lc["level"]),
                max_log_lines=int(lc["max_log_lines"]),
                backup_count=int(lc["backup_count"]),
                log_to_console=bool(lc["log_to_console"]),
                log_to_file=bool(lc["log_to_file"]),
            )

        bf_cfg = BinanceFuturesConfig.from_dict(app_cfg["binance_futures"])
        ws_cfg = WsPriceStreamConfig.from_dict(app_cfg["ws_price_stream"])
        uds_cfg = UserDataStreamConfig.from_dict(app_cfg["user_data_stream"])
        an_cfg = app_cfg["analytics"]

        sc = app_cfg["specs_cache"]
        spec_manager = SpecManager(
            cache_path=(b_dir / str(sc["path"])).resolve(),
            ttl_sec=float(sc["ttl_sec"]),
        )
        spec_manager.load_from_cache_if_exists()

        runtime_store = RuntimeStateStore(runtime_dir=(b_dir / str(app_cfg["paths"]["runtime_dir"])).resolve())
        analytics_dir = (b_dir / str(app_cfg["paths"]["analytics_dir"])).resolve()

        tg_cfg = app_cfg["telegram"]
        tg_enabled = bool(tg_cfg["enabled"])
        allowed_users = [int(u) for u in tg_cfg["allowed_users"]]
        tg_token = resolve_tg_token_from_env("TG_TOKEN") if tg_enabled else ""
        tg_adapter = TelegramAdapter(token=tg_token, chat_ids=allowed_users) if (tg_enabled and tg_token) else None

        passports = StrictConfigLoader.load_enabled_slots(b_dir, app_cfg)
        runtime_ref: List[Optional["MarioGridRuntime"]] = [None]

        def _on_alert(text: str) -> None:
            if runtime_ref[0] is not None:
                runtime_ref[0]._dispatch_tg_alert(text)

        slots: List[GridStrategySlot] = []
        all_symbols: set[str] = set()
        used_by_account: Dict[str, set[str]] = {}

        for p in passports:
            acc_set = used_by_account.setdefault(p.api_key_name, set())
            dups = acc_set.intersection(p.symbols)
            if dups:
                raise ValueError(f"Duplicate symbols {sorted(dups)} on account '{p.api_key_name}'")
            acc_set.update(p.symbols)
            all_symbols.update(p.symbols)

            client = (
                client_factory(bf_cfg, p.api_key_name, p.api_secret_name)
                if client_factory is not None
                else BinanceFuturesAsyncClient(bf_cfg, p.api_key_name, p.api_secret_name)
            )
            analytics = GridAnalyticsManager(
                slot_id=p.slot_id,
                strategy_id=p.strategy_id,
                start_balance_usd=p.start_balance_usd,
                storage_dir=analytics_dir,
                symbols=p.symbols,
                snapshot_interval_sec=int(an_cfg["snapshot_interval_sec"]),
                snapshot_retention_days=float(an_cfg["snapshot_retention_days"]),
                extrema_flush_sec=float(an_cfg["extrema_flush_sec"]),
            )
            hist_len = max(p.zone_ratio.vpvr_lookback_candles, p.zone_ratio.extremes_lookback_candles, 150) + 50
            aggregator = CandleAggregator(p.markov.candle_timeframe, history_maxlen=hist_len)
            markov_engine = MarkovSignalEngine(p.markov, p.symbols)
            zone_resolver = ZoneRatioResolverFactory.create(p.zone_ratio)
            sizer = GridCapitalSizer(p.sizing)
            grid_builder = GridBuilderFactory.create(p.grid, sizer, spec_manager)
            grid_validator = GridValidator(spec_manager, bf_cfg.min_notional_safety_ratio)
            healer = GridTopologyHealer(
                spec_manager=spec_manager,
                rebuy_on_unload_fill=p.grid.rebuy_on_unload_fill,
                min_notional_safety_ratio=bf_cfg.min_notional_safety_ratio,
                qty_zero_epsilon=bf_cfg.qty_zero_epsilon,
            )
            fsm = PositionLifecycleFSM(
                passport=p,
                client=client,
                spec_manager=spec_manager,
                runtime_store=runtime_store,
                zone_resolver=zone_resolver,
                grid_builder=grid_builder,
                grid_validator=grid_validator,
                topology_healer=healer,
                analytics=analytics,
                qty_zero_epsilon=bf_cfg.qty_zero_epsilon,
                taker_fee_rate=bf_cfg.taker_fee_rate,
                on_alert=_on_alert,
            )
            reconciler = ExchangeReconciler(fsm)

            async def _on_uds_connected(rec: ExchangeReconciler = reconciler) -> None:
                await rec.reconcile_all()

            user_stream = BinanceUserDataStream(
                api_key=getattr(client, "api_key", ""),
                rest_base_url=bf_cfg.base_url,
                ws_base_url=bf_cfg.ws_base_url,
                cfg=uds_cfg,
                target_symbols=p.symbols,
                on_position_update=fsm.on_position_update,
                on_order_update=fsm.on_order_trade_update,
                on_connected=_on_uds_connected,
            )
            slots.append(
                GridStrategySlot(
                    passport=p,
                    client=client,
                    aggregator=aggregator,
                    markov_engine=markov_engine,
                    fsm=fsm,
                    reconciler=reconciler,
                    analytics=analytics,
                    user_stream=user_stream,
                )
            )

        price_stream = BinanceHotPriceStream(sorted(all_symbols), bf_cfg.ws_base_url, ws_cfg)
        public_client = BinanceFuturesAsyncClient(bf_cfg, "PUBLIC", "PUBLIC", api_key="", api_secret="")

        rt = cls(
            app_cfg=app_cfg,
            app_cfg_path=cfg_path,
            bot_dir=b_dir,
            bf_cfg=bf_cfg,
            spec_manager=spec_manager,
            runtime_store=runtime_store,
            slots=slots,
            price_stream=price_stream,
            public_client=public_client,
            tg_adapter=tg_adapter,
            tg_receiver=None,
        )
        runtime_ref[0] = rt
        if tg_enabled:
            rt.tg_receiver = MarioGridTelegramReceiver(
                runtime=rt, token=tg_token, allowed_users=allowed_users, logs_dir=logs_dir
            )
        return rt

    async def _fetch_klines_range(
        self,
        symbol: str,
        interval: str,
        tf_ms: int,
        start_ms: int,
        end_ms: int,
    ) -> List[Candle]:
        out: List[Candle] = []
        cursor = int(start_ms)
        sym = symbol.upper().strip()
        while cursor < end_ms:
            rows = await self.public_client.get_klines(sym, interval, start_time_ms=cursor, end_time_ms=end_ms, limit=1500)
            if not rows:
                break
            last_open = cursor
            for r in rows:
                open_ms = int(r[0])
                close_ms = int(r[6]) + 1
                if close_ms > end_ms:
                    continue
                out.append(Candle(sym, open_ms, close_ms, float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[5])))
                last_open = open_ms
            nxt = last_open + tf_ms
            if nxt <= cursor or len(rows) < 1500:
                break
            cursor = nxt
        return out

    async def warmup_and_reconcile(self) -> int:
        """Обновляет спецификации, прогревает 220д 4H свечей для Маркова/VPVR и выполняет стартовый REST-аудит."""
        if self.spec_manager.is_cache_stale():
            try:
                cnt = await self.spec_manager.refresh_from_exchange_async(self.public_client.get_exchange_info)
                self.logger.info(f"Specifications refreshed from Binance exchangeInfo ({cnt} symbols)")
            except Exception as exc:
                self.logger.warning(f"Spec refresh skipped: {exc}")

        ref_now = int(time.time() * 1000)
        total_bars = 0

        for slot in self.slots:
            tf = slot.passport.markov.candle_timeframe
            tf_ms = timeframe_to_ms(tf)
            closed_end_ms = (ref_now // tf_ms) * tf_ms
            start_ms = closed_end_ms - (self.bf_cfg.warmup_days * 86_400_000)

            slot.fsm.set_trading_enabled(False)
            for sym in slot.passport.symbols:
                bars = await self._fetch_klines_range(sym, tf, tf_ms, start_ms, closed_end_ms)
                for c in bars:
                    slot.aggregator.record_closed_candle(c)
                    slot.markov_engine.update_and_evaluate(sym, c)
                    total_bars += 1
                if bars:
                    slot.fsm.on_price_tick(sym, bars[-1].close)

            # Актуализируем свежие цены перед стартовой реконсиляцией
            bulk_px = await self.public_client.get_prices_bulk(slot.passport.symbols)
            for sym, px in bulk_px.items():
                slot.fsm.on_price_tick(sym, px)

            rec_stats = await slot.reconciler.reconcile_all()
            slot.fsm.set_trading_enabled(not self.is_paused)
            slot.analytics.update_active_grids(
                slot.fsm.get_active_states(), slot.fsm.last_prices, slot.fsm.get_equity_usd()
            )
            slot.analytics.flush()
            self.logger.info(
                f"[{slot.passport.slot_id}] Warmup+Reconcile done ({total_bars} bars, {self.bf_cfg.warmup_days}d) "
                f"| stats={rec_stats} | state={'PAUSED' if self.is_paused else 'RUNNING'}"
            )
        return total_bars

    async def on_price_tick(self, tick: PriceTick) -> None:
        sym = tick.symbol
        for slot in self.slots:
            if sym not in slot.passport.symbols:
                continue
            slot.fsm.on_price_tick(sym, tick.price)
            closed_bar = slot.aggregator.push_tick(sym, tick.price, tick.event_time_ms)
            if closed_bar is not None:
                signal = slot.markov_engine.update_and_evaluate(sym, closed_bar)
                if signal is not None:
                    recent = slot.aggregator.get_recent_candles(sym)
                    await slot.fsm.handle_markov_signal(signal, recent)

    async def _game_loop(self) -> None:
        last_reconcile = time.monotonic()
        while self.is_running:
            try:
                for slot in self.slots:
                    await slot.fsm.check_stop_losses()
                    slot.analytics.on_live_tick(
                        slot.fsm.get_equity_usd(),
                        has_active_grids=(slot.fsm.count_active_grids() > 0),
                    )
                now_m = time.monotonic()
                if (now_m - last_reconcile) >= self.rest_failsafe_sec:
                    last_reconcile = now_m
                    for slot in self.slots:
                        await slot.reconciler.reconcile_all()
                        slot.analytics.update_active_grids(
                            slot.fsm.get_active_states(), slot.fsm.last_prices, slot.fsm.get_equity_usd()
                        )
                        slot.analytics.flush()
            except Exception as exc:
                self.logger.error(f"Game loop error: {exc}")
            await asyncio.sleep(self.game_loop_interval_sec)

    async def run_forever(self) -> None:
        self._alert_loop = asyncio.get_running_loop()
        self.is_running = True
        await self.warmup_and_reconcile()

        tasks: List[asyncio.Task[Any]] = [
            asyncio.create_task(self.price_stream.run(self.on_price_tick), name="mg_price_ws"),
            asyncio.create_task(self._game_loop(), name="mg_game_loop"),
        ]
        for slot in self.slots:
            tasks.append(asyncio.create_task(slot.user_stream.run(), name=f"mg_uds_{slot.passport.slot_id}"))
        if self.tg_receiver is not None and self.tg_receiver.token:
            tasks.append(asyncio.create_task(self.tg_receiver.start(), name="mg_tg_receiver"))

        try:
            await asyncio.gather(*tasks)
        finally:
            self.is_running = False
            self.price_stream.stop()
            for slot in self.slots:
                slot.user_stream.stop()
                await slot.client.shutdown()
            await self.public_client.shutdown()
            if self.tg_receiver is not None:
                await self.tg_receiver.stop()
            if self.tg_adapter is not None:
                await self.tg_adapter.aclose()
            for t in tasks:
                if not t.done():
                    t.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await t
