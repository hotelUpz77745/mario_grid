# Path: MarioGridBot/runtime.py
# Role: Composition Root MarioGridBot — единственное место склейки CORE, STORAGE, API, ANALYTICS и TG

from __future__ import annotations

import asyncio
import contextlib
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from MarioGridBot.ANALYTICS.grid_analytics import GridAnalyticsManager
from MarioGridBot.ANALYTICS.plotter import generate_equity_curve
from MarioGridBot.API.BINANCE.income_collector import IncomeCollector
from MarioGridBot.API.BINANCE.rest_client import BinanceFuturesAsyncClient
from MarioGridBot.API.BINANCE.runtime_sync import (
    catchup_closed_candles,
    fetch_klines_range,
    refresh_funding_rates,
    run_exchange_preflight,
    run_periodic_sync_loop,
)
from MarioGridBot.API.BINANCE.user_data_stream import BinanceUserDataStream
from MarioGridBot.API.BINANCE.ws_price_stream import BinanceHotPriceStream
from MarioGridBot.API.env_loader import load_dotenv_file
from MarioGridBot.c_log import UnifiedLogger, configure_file_logging
from MarioGridBot.CORE.candle_aggregator import CandleAggregator, timeframe_to_ms
from MarioGridBot.CORE.config_loader import (
    BinanceFuturesConfig,
    OrderPlacementConfig,
    StrategyPassport,
    StrictConfigLoader,
    UserDataStreamConfig,
    WatchdogConfig,
    WsPriceStreamConfig,
)
from MarioGridBot.CORE.events import DomainEvent, PriceTick, StatusSnapshot
from MarioGridBot.CORE.watchdog import MarioGridWatchdog
from MarioGridBot.CORE.FSM.lifecycle_fsm import PositionLifecycleFSM
from MarioGridBot.CORE.FSM.reconciler import ExchangeReconciler
from MarioGridBot.CORE.GRID.grid_builder import GridBuilderFactory, GridCapitalSizer
from MarioGridBot.CORE.GRID.grid_rebuilder import GridRangeRebuilder
from MarioGridBot.CORE.GRID.grid_validator import GridValidator
from MarioGridBot.CORE.GRID.topology_healer import GridTopologyHealer, build_active_grid_brief
from MarioGridBot.CORE.MARKOV.market_sentinel import MarketSentinel
from MarioGridBot.CORE.MARKOV.portfolio_risk_guard import PortfolioRiskGuard
from MarioGridBot.CORE.MARKOV.replay_helper import build_slot_scan_telemetry, replay_today_signals_for_slots
from MarioGridBot.CORE.MARKOV.signal_engine import MarkovSignalEngine
from MarioGridBot.CORE.models import Candle
from MarioGridBot.CORE.ports import BackupExportPort
from MarioGridBot.CORE.spec_manager import SpecManager
from MarioGridBot.STORAGE.analytics_store import JsonCsvAnalyticsStore
from MarioGridBot.STORAGE.json_io import atomic_write_json
from MarioGridBot.STORAGE.runtime_store import RuntimeStateStore
from MarioGridBot.STORAGE.sizing_bootstrap import PerSymbolSizingBootstrap
from MarioGridBot.STORAGE.spec_cache_store import JsonSpecCacheStore
from MarioGridBot.TG.alert_formatter import format_domain_event_html
from MarioGridBot.TG.tg_adapter import TelegramAdapter, create_tg_heartbeat_callback, resolve_tg_token_from_env
from MarioGridBot.TG.tg_receiver import MarioGridTelegramReceiver


@dataclass
class GridStrategySlot:
    """Один изолированный торговый слот MarioGrid (свой API, Марков, FSM, Reconciler, UDS, Analytics)."""

    passport: StrategyPassport
    client: Any
    aggregator: CandleAggregator
    markov_engine: MarkovSignalEngine
    market_sentinel: MarketSentinel
    portfolio_risk_guard: PortfolioRiskGuard
    fsm: PositionLifecycleFSM
    reconciler: ExchangeReconciler
    analytics: GridAnalyticsManager
    user_stream: BinanceUserDataStream


class MarioGridRuntime:
    """
    Composition Root боевого сеточного бота (реализует RuntimeControlPort для Telegram UI):
    - собирает все слои (CORE + STORAGE + API + ANALYTICS + TG);
    - преобразует доменные события ядра (DomainEvent) в HTML-алерты через TG/alert_formatter.py;
    - управляет прогревом 220д 4H, стримами, 0.1s SL-лупой и фоновым REST-аудитом.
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
        watchdog: Optional[MarioGridWatchdog] = None,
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
        self.watchdog = watchdog

        app_sec = app_cfg["app"]
        self.game_loop_interval_sec: float = float(app_sec["game_loop_interval_sec"])
        self.rest_failsafe_sec: float = float(app_sec["rest_failsafe_sec"])
        tg_enabled = bool(app_cfg["telegram"]["enabled"])
        auto_start = bool(app_sec["auto_start"])
        self.catchup_today_signal_on_start: bool = bool(app_sec["catchup_today_signal_on_start"])
        self.is_paused: bool = (not auto_start) if tg_enabled else False
        self.is_running: bool = False
        self._warming_up: bool = False
        self._alert_loop: Optional[asyncio.AbstractEventLoop] = None
        self._replay_task: Optional[asyncio.Task[Any]] = None

    def _on_domain_event(self, event: DomainEvent) -> None:
        if self.tg_adapter is None or not self.tg_adapter.token:
            return
        html = format_domain_event_html(event)
        if not html:
            return
        try:
            loop = self._alert_loop or asyncio.get_running_loop()
            loop.create_task(self.tg_adapter.send_alert(html))
        except RuntimeError:
            pass

    # -------------------- RuntimeControlPort (для TG UI) --------------------

    def start_trading(self, persist_app_cfg: bool = True) -> bool:
        if not self.is_paused:
            return False
        self.is_paused = False
        if not self._warming_up:
            for slot in self.slots:
                slot.fsm.set_trading_enabled(True)
            if self.catchup_today_signal_on_start:
                with contextlib.suppress(RuntimeError):
                    self._replay_task = asyncio.get_running_loop().create_task(
                        replay_today_signals_for_slots(self.slots, self.is_paused, self.catchup_today_signal_on_start)
                    )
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

    def get_backup_exporter(self) -> Optional[BackupExportPort]:
        return self.runtime_store

    def get_status_snapshot(self) -> StatusSnapshot:
        price_ok = bool(self.price_stream.ready.is_set())
        wd_on, wd_loop, wd_ws = MarioGridWatchdog.snapshot_metrics(self.watchdog)
        if not self.slots:
            return StatusSnapshot(
                self.is_paused, price_ok, self.game_loop_interval_sec,
                watchdog_enabled=wd_on, watchdog_loop_age_sec=wd_loop, watchdog_ws_silence_sec=wd_ws,
            )
        slot = self.slots[0]
        p = slot.passport
        briefs = [
            build_active_grid_brief(
                gs,
                slot.fsm.last_prices.get(gs.symbol),
                p.grid.max_active_limit_orders_per_side,
                p.grid.rebuy_on_unload_fill,
            )
            for gs in slot.fsm.get_active_states()
        ]
        last_c_ms, scan_sum = build_slot_scan_telemetry(slot)
        return StatusSnapshot(
            is_paused=self.is_paused,
            price_ws_ready=price_ok,
            game_loop_interval_sec=self.game_loop_interval_sec,
            slot_id=p.slot_id,
            strategy_id=p.strategy_id,
            uds_connected=bool(slot.user_stream.is_connected),
            grid_mode=p.grid.mode,
            atr_cap_mode=p.grid.atr_cap_mode,
            hedge_mode=p.hedge_mode,
            sizing_mode=p.sizing.mode,
            symbols_count=len(p.symbols),
            equity_usd=slot.fsm.get_equity_usd(),
            max_open_grids=p.max_open_grids,
            active_grids=briefs,
            watchdog_enabled=wd_on,
            watchdog_loop_age_sec=wd_loop,
            watchdog_ws_silence_sec=wd_ws,
            last_candle_ts_ms=last_c_ms,
            last_scan_summary=scan_sum,
        )

    def get_primary_analytics_state(self) -> Optional[Dict[str, Any]]:
        if not self.slots:
            return None
        slot = self.slots[0]
        slot.analytics.update_active_grids(
            slot.fsm.get_active_states(), slot.fsm.last_prices, slot.fsm.get_equity_usd()
        )
        return dict(slot.analytics.state)

    def get_primary_ledger_path(self) -> Optional[Path]:
        if not self.slots:
            return None
        slot = self.slots[0]
        slot.analytics.flush()
        return slot.analytics.ledger_path

    def generate_primary_equity_chart(self) -> Optional[Path]:
        if not self.slots:
            return None
        slot = self.slots[0]
        slot.analytics.update_active_grids(
            slot.fsm.get_active_states(), slot.fsm.last_prices, slot.fsm.get_equity_usd()
        )
        slot.analytics.flush()
        return generate_equity_curve(slot.analytics)

    def _persist_auto_start(self, value: bool) -> None:
        try:
            self.app_cfg["app"]["auto_start"] = bool(value)
            atomic_write_json(self.app_cfg_path, self.app_cfg)
        except Exception as exc:
            self.logger.warning(f"Failed to persist app.auto_start={value}: {exc}")

    # -------------------- Composition Factory --------------------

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
        placement_cfg = OrderPlacementConfig.from_dict(app_cfg["order_placement"])
        ws_cfg = WsPriceStreamConfig.from_dict(app_cfg["ws_price_stream"])
        uds_cfg = UserDataStreamConfig.from_dict(app_cfg["user_data_stream"])
        an_cfg = app_cfg["analytics"]

        sc = app_cfg["specs_cache"]
        spec_cache_store = JsonSpecCacheStore(cache_path=(b_dir / str(sc["path"])).resolve(), ttl_sec=float(sc["ttl_sec"]))
        spec_manager = SpecManager(cache_store=spec_cache_store)
        spec_manager.load_from_cache_if_exists()

        runtime_store = RuntimeStateStore(runtime_dir=(b_dir / str(app_cfg["paths"]["runtime_dir"])).resolve())
        analytics_dir = (b_dir / str(app_cfg["paths"]["analytics_dir"])).resolve()

        wd_cfg = WatchdogConfig.from_dict(app_cfg["watchdog"])
        tg_cfg = app_cfg["telegram"]
        tg_enabled = bool(tg_cfg["enabled"])
        allowed_users = [int(u) for u in tg_cfg["allowed_users"]]
        tg_token = resolve_tg_token_from_env("TG_TOKEN") if tg_enabled else ""
        tg_adapter = TelegramAdapter(token=tg_token, chat_ids=allowed_users) if (tg_enabled and tg_token) else None

        passports = PerSymbolSizingBootstrap.load_enabled_slots_with_sizing(b_dir, app_cfg)
        runtime_ref: List[Optional["MarioGridRuntime"]] = [None]

        def _sink(ev: DomainEvent) -> None:
            if runtime_ref[0] is not None:
                runtime_ref[0]._on_domain_event(ev)

        hb_cb = create_tg_heartbeat_callback(
            tg_adapter, str(app_cfg["app"]["name"]), wd_cfg.heartbeat_autodelete_sec,
            lambda: runtime_ref[0].get_status_snapshot() if runtime_ref[0] is not None else None,
        )
        watchdog = MarioGridWatchdog(wd_cfg, on_event=_sink, on_heartbeat=hb_cb)

        slots: List[GridStrategySlot] = []
        all_symbols: set[str] = set()
        used_by_account: Dict[str, set[str]] = {}
        income_collector = IncomeCollector()

        for p in passports:
            acc_set = used_by_account.setdefault(p.api_key_name, set())
            dups = acc_set.intersection(p.symbols)
            if dups:
                raise ValueError(f"Duplicate symbols {sorted(dups)} on account '{p.api_key_name}'")
            acc_set.update(p.symbols)
            all_symbols.update(p.symbols)
            if p.market_sentinel.enabled and p.market_sentinel.btc_sentiment_enabled:
                all_symbols.add(p.market_sentinel.benchmark_symbol)

            client = (
                client_factory(bf_cfg, p.api_key_name, p.api_secret_name)
                if client_factory is not None
                else BinanceFuturesAsyncClient(bf_cfg, p.api_key_name, p.api_secret_name)
            )
            analytics_store = JsonCsvAnalyticsStore(
                slot_id=p.slot_id,
                storage_dir=analytics_dir,
                snapshot_interval_sec=int(an_cfg["snapshot_interval_sec"]),
                snapshot_retention_days=float(an_cfg["snapshot_retention_days"]),
            )
            analytics = GridAnalyticsManager(
                slot_id=p.slot_id,
                strategy_id=p.strategy_id,
                start_balance_usd=p.start_balance_usd,
                symbols=p.symbols,
                store=analytics_store,
                extrema_flush_sec=float(an_cfg["extrema_flush_sec"]),
                maker_fee_rate=bf_cfg.maker_fee_rate,
            )
            aggregator = CandleAggregator(p.markov.candle_timeframe, history_maxlen=200)
            markov_engine = MarkovSignalEngine(p.markov, p.symbols)
            market_sentinel = MarketSentinel(p.market_sentinel, p.symbols)
            portfolio_risk_guard = PortfolioRiskGuard(p.portfolio_risk, p.start_balance_usd)
            grid_builder = GridBuilderFactory.create(
                p.grid, GridCapitalSizer(p.sizing, p.symbol_sizing), spec_manager, bf_cfg.min_notional_safety_ratio
            )
            grid_rebuilder = GridRangeRebuilder(
                p.grid, spec_manager, bf_cfg.min_notional_safety_ratio, bf_cfg.qty_zero_epsilon
            )
            grid_validator = GridValidator(spec_manager, bf_cfg.min_notional_safety_ratio)
            healer = GridTopologyHealer(
                spec_manager=spec_manager,
                rebuy_on_unload_fill=p.grid.rebuy_on_unload_fill,
                min_notional_safety_ratio=bf_cfg.min_notional_safety_ratio,
                qty_zero_epsilon=bf_cfg.qty_zero_epsilon,
                max_active_limit_orders_per_side=p.grid.max_active_limit_orders_per_side,
            )
            fsm = PositionLifecycleFSM(
                passport=p,
                broker=client,
                spec_manager=spec_manager,
                runtime_store=runtime_store,
                grid_builder=grid_builder,
                grid_validator=grid_validator,
                topology_healer=healer,
                analytics=analytics,
                qty_zero_epsilon=bf_cfg.qty_zero_epsilon,
                taker_fee_rate=bf_cfg.taker_fee_rate,
                income_collector=income_collector,
                on_event=_sink,
                market_sentinel=market_sentinel,
                portfolio_risk_guard=portfolio_risk_guard,
                grid_rebuilder=grid_rebuilder,
                order_placement_cfg=placement_cfg,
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
                    p, client, aggregator, markov_engine, market_sentinel, portfolio_risk_guard, fsm, reconciler, analytics, user_stream
                )
            )

        kline_intervals = sorted({s.passport.markov.candle_timeframe for s in slots})
        price_stream = BinanceHotPriceStream(
            sorted(all_symbols), bf_cfg.ws_base_url, ws_cfg, kline_intervals=kline_intervals
        )
        public_client = BinanceFuturesAsyncClient(bf_cfg, "PUBLIC", "PUBLIC", api_key="", api_secret="")

        rt = cls(
            app_cfg, cfg_path, b_dir, bf_cfg, spec_manager, runtime_store, slots, price_stream, public_client, tg_adapter, None, watchdog=watchdog
        )
        runtime_ref[0] = rt
        if tg_enabled:
            rt.tg_receiver = MarioGridTelegramReceiver(
                runtime=rt, token=tg_token, allowed_users=allowed_users, logs_dir=logs_dir
            )
        return rt

    # -------------------- Warmup & Async Event Loops --------------------

    async def warmup_and_reconcile(self) -> int:
        alert_fn = self.tg_adapter.send_alert if self.tg_adapter is not None else None
        await run_exchange_preflight(self.bf_cfg, self.public_client, self.slots, on_critical_alert=alert_fn)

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
            if slot.passport.market_sentinel.enabled and slot.passport.market_sentinel.btc_sentiment_enabled:
                bench_sym = slot.passport.market_sentinel.benchmark_symbol
                bench_bars = await fetch_klines_range(self.public_client, bench_sym, tf, tf_ms, start_ms, closed_end_ms)
                for bc in bench_bars:
                    slot.aggregator.record_closed_candle(bc)
                    slot.market_sentinel.update_benchmark(bc)
                    total_bars += 1
            for sym in slot.passport.symbols:
                bars = await fetch_klines_range(self.public_client, sym, tf, tf_ms, start_ms, closed_end_ms)
                for c in bars:
                    slot.aggregator.record_closed_candle(c)
                    slot.markov_engine.update_and_evaluate(sym, c, emit_scan_log=False)
                    total_bars += 1
                if bars:
                    slot.fsm.on_price_tick(sym, bars[-1].close)
                await asyncio.sleep(0)

            bulk_px = await self.public_client.get_prices_bulk(slot.passport.symbols)
            for sym, px in bulk_px.items():
                slot.fsm.on_price_tick(sym, px)

            rec_stats = await slot.reconciler.reconcile_all()
            slot.fsm.set_trading_enabled(not self.is_paused)
            slot.markov_engine.log_warmup_scan_summary(slot.passport.slot_id)
            slot.analytics.update_active_grids(
                slot.fsm.get_active_states(), slot.fsm.last_prices, slot.fsm.get_equity_usd()
            )
            slot.analytics.flush()
            self.logger.info(
                f"[{slot.passport.slot_id}] Warmup+Reconcile done ({total_bars} bars) "
                f"| stats={rec_stats} | state={'PAUSED' if self.is_paused else 'RUNNING'}"
            )
        await refresh_funding_rates(self.public_client, self.slots)
        return total_bars

    def _on_raw_price_tick(self, tick: PriceTick) -> None:
        if self.watchdog is not None:
            self.watchdog.record_price_tick()
        for slot in self.slots:
            if tick.symbol in slot.passport.symbols:
                slot.fsm.on_price_tick(tick.symbol, tick.price)

    async def on_price_tick(self, tick: PriceTick) -> None:
        self._on_raw_price_tick(tick)

    async def on_closed_candle(self, interval: str, candle: Candle) -> None:
        """Принимает официальную закрытую биржевую OHLCV-свечу (<sym>@kline_<tf> или REST-догонялка)."""
        iv = interval.lower().strip()
        sym = candle.symbol.upper().strip()
        for slot in self.slots:
            if slot.passport.markov.candle_timeframe != iv:
                continue
            ms_cfg = slot.passport.market_sentinel
            if ms_cfg.enabled and ms_cfg.btc_sentiment_enabled and sym == ms_cfg.benchmark_symbol:
                if slot.aggregator.record_closed_candle(candle):
                    slot.market_sentinel.update_benchmark(candle)
            if sym not in slot.passport.symbols:
                continue
            if not slot.aggregator.record_closed_candle(candle):
                continue
            slot.fsm.on_price_tick(sym, candle.close)
            signal = slot.markov_engine.update_and_evaluate(sym, candle)
            await slot.fsm.maybe_rebuild_grids(sym, slot.markov_engine.get_atr(sym), candle.close, candle.close_ts_ms)
            if signal is not None:
                await slot.fsm.handle_markov_signal(signal, slot.aggregator.get_recent_candles(sym))

    async def _catchup_closed_candles_on_reconnect(self) -> None:
        """Догружает пропущенные закрытые свечи через REST при реконнекте Price WS."""
        await catchup_closed_candles(self.public_client, self.slots, self.on_closed_candle)

    async def _game_loop(self) -> None:
        last_reconcile = time.monotonic()
        while self.is_running:
            if self.watchdog is not None:
                self.watchdog.beat_game_loop()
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
        self._warming_up = True
        tasks: List[asyncio.Task[Any]] = []
        sync_task: Optional[asyncio.Task[Any]] = None

        try:
            if self.tg_receiver is not None and self.tg_receiver.token:
                tasks.append(asyncio.create_task(self.tg_receiver.start(), name="mg_tg_receiver"))
            await self.warmup_and_reconcile()
            self._warming_up = False
            if self.watchdog is not None:
                await self.watchdog.start()
            sync_task = asyncio.create_task(
                run_periodic_sync_loop(
                    lambda: self.is_running, self.bf_cfg, self.public_client, self.slots, on_closed_candle=self.on_closed_candle
                ),
                name="mg_periodic_sync",
            )
            for slot in self.slots:
                slot.fsm.set_trading_enabled(not self.is_paused)
            await replay_today_signals_for_slots(self.slots, self.is_paused, self.catchup_today_signal_on_start)
            tasks.extend(
                [
                    asyncio.create_task(
                        self.price_stream.run(
                            self.on_price_tick,
                            on_closed_candle=self.on_closed_candle,
                            on_reconnected=self._catchup_closed_candles_on_reconnect,
                            on_raw_tick=self._on_raw_price_tick,
                        ),
                        name="mg_price_ws",
                    ),
                    asyncio.create_task(self._game_loop(), name="mg_game_loop"),
                ]
            )
            for slot in self.slots:
                tasks.append(asyncio.create_task(slot.user_stream.run(), name=f"mg_uds_{slot.passport.slot_id}"))
            await asyncio.gather(*tasks)
        finally:
            self._warming_up = False
            self.is_running = False
            if sync_task is not None and not sync_task.done():
                sync_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await sync_task
            if self.watchdog is not None:
                await self.watchdog.stop()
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
