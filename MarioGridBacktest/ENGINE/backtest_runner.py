# Path: MarioGridBacktest/ENGINE/backtest_runner.py
# Role: Lockstep потиковый раннер MarioGridBacktest поверх общего ядра (Markov + BTC MarketSentinel + PortfolioRiskGuard + Numba JIT)

from __future__ import annotations

import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np

from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.candle_aggregator import CandleAggregator
from MarioGridBot.CORE.config_loader import OrderPlacementConfig, StrategyPassport, StrictConfigLoader
from MarioGridBot.CORE.FSM.lifecycle_fsm import PositionLifecycleFSM
from MarioGridBot.CORE.GRID.grid_builder import GridBuilderFactory, GridCapitalSizer
from MarioGridBot.CORE.GRID.grid_rebuilder import GridRangeRebuilder
from MarioGridBot.CORE.GRID.grid_validator import GridValidator
from MarioGridBot.CORE.GRID.topology_healer import GridTopologyHealer
from MarioGridBot.CORE.MARKOV.market_sentinel import MarketSentinel
from MarioGridBot.CORE.MARKOV.portfolio_risk_guard import PortfolioRiskGuard
from MarioGridBot.CORE.MARKOV.signal_engine import MarkovSignalEngine
from MarioGridBot.CORE.models import Candle, MarkovSignalEvent, PositionLifecycleState
from MarioGridBot.CORE.spec_manager import SpecManager
from MarioGridBot.STORAGE.sizing_bootstrap import PerSymbolSizingBootstrap
from MarioGridBacktest.DATA.trade_source import (
    DAY_MS,
    DayTickBatch,
    ReadOnlyTradeRepository,
    build_date_range,
    date_to_utc_start_ms,
    load_benchmark_4h_from_1m_cache,
    load_day_ticks_polars,
    load_funding_rates,
    load_specs_from_exchange_info_file,
    load_warmup_4h_from_1m_cache,
)
from MarioGridBacktest.ENGINE.backtest_metrics import BacktestMetricsCollector, InMemoryRuntimeStore
from MarioGridBacktest.ENGINE.corridor_scanner import HAS_NUMBA, scan_next_event
from MarioGridBacktest.ENGINE.precompiler import (
    CausalGridPrecompiler,
    PrecompiledBacktestContext,
    compute_context_fingerprint,
)
from MarioGridBacktest.ENGINE.sim_broker import BacktestSimBroker, SimExecutionConfig


@dataclass
class StrategySimSlot:
    """Изолированный экземпляр одного паспорта стратегии для Lockstep-прогона на сырых тиках."""

    passport: StrategyPassport
    broker: BacktestSimBroker
    aggregator: CandleAggregator
    markov_engine: MarkovSignalEngine
    market_sentinel: MarketSentinel
    portfolio_risk_guard: PortfolioRiskGuard
    fsm: PositionLifecycleFSM
    metrics: BacktestMetricsCollector
    low_trigger: np.ndarray
    high_trigger: np.ndarray
    event_ticks: int = 0
    signals_seen: int = 0
    entries_opened: int = 0

    def refresh_triggers(self, symbols: Sequence[str], sym_idx: Optional[int] = None) -> None:
        idxs = (sym_idx,) if sym_idx is not None else range(len(symbols))
        for k in idxs:
            sym = symbols[k]
            lo, hi = self.broker.get_symbol_trigger_bounds(sym, self.fsm.states[sym])
            self.low_trigger[k] = lo
            self.high_trigger[k] = hi


@dataclass
class BacktestRunOutput:
    """Полный результат прогона бэктеста по всем паспортам."""

    start_date: str
    end_date: str
    days: int
    total_ticks_scanned: int
    elapsed_sec: float
    used_precompiled_cache: bool
    precompiled_cache_path: Optional[Path]
    summaries: List[Dict[str, Any]]
    equity_series: Dict[str, List[Tuple[int, float]]] = field(default_factory=dict)


def _group_funding_by_day(
    symbols: Sequence[str],
    test_start_ms: int,
    test_end_ms: int,
    ctx: Optional[PrecompiledBacktestContext],
    raw_funding: Optional[Dict[str, Tuple[np.ndarray, np.ndarray]]],
) -> Dict[int, List[Tuple[int, np.ndarray]]]:
    by_day: Dict[int, List[Tuple[int, np.ndarray]]] = {}
    if ctx is not None:
        for i in range(int(ctx.funding_ts_ms.shape[0])):
            f_ts = int(ctx.funding_ts_ms[i])
            by_day.setdefault((f_ts // DAY_MS) * DAY_MS, []).append((f_ts, ctx.funding_rates[i]))
        return by_day
    if raw_funding is None:
        return by_day
    f_map: Dict[int, np.ndarray] = {}
    for col, sym in enumerate(symbols):
        fts, frt = raw_funding[sym]
        for ts_v, rt_v in zip(fts.tolist(), frt.tolist()):
            if test_start_ms <= ts_v <= test_end_ms:
                aligned = (int(ts_v) // 3_600_000) * 3_600_000
                row = f_map.setdefault(aligned, np.zeros(len(symbols), dtype=np.float64))
                row[col] = float(rt_v)
    for f_ts in sorted(f_map.keys()):
        by_day.setdefault((f_ts // DAY_MS) * DAY_MS, []).append((f_ts, f_map[f_ts]))
    return by_day


class TickBacktestRunner:
    """
    Потиковый Lockstep-бэктестер MarioGridBacktest:
    - прогоняет 1..N паспортов одновременно за один потоковый проход по суточным aggTrades (0 дублирования тиков);
    - включает полный входной контур Mario: Markov 3x3 + ATR% vol-скейлинг + BTCUSDT MarketSentinel + PortfolioRiskGuard;
    - поддерживает эталонный RAW-режим (`raw_mode=True`) и Numba JIT коридорный режим (`use_jit=True`) с $0.00 паритетом.
    """

    def __init__(self, bt_dir: Path, cfg_path: Optional[Path] = None):
        self.bt_dir = Path(bt_dir).resolve()
        self.cfg_path = Path(cfg_path).resolve() if cfg_path else (self.bt_dir / "CFG" / "backtest.json")
        self.cfg = StrictConfigLoader.read_json(self.cfg_path)
        self.logger = UnifiedLogger("TickBacktestRunner")

    def build_passports(self, passport_filter: Optional[Sequence[str]] = None) -> List[StrategyPassport]:
        strat_dir = (self.bt_dir / str(self.cfg["paths"]["strategies_dir"])).resolve()
        ex_cfg = self.cfg["execution"]
        symbols = [str(s).upper().strip() for s in self.cfg["symbols"]]
        sizing_dir = (self.bt_dir / str(self.cfg["paths"]["sizing_dir"])).resolve()
        slot_template = {
            "enabled": True, "api_key_name": "BT", "api_secret_name": "BT",
            "start_balance_usd": float(ex_cfg["start_balance_usd"]), "max_open_grids": int(ex_cfg["max_open_grids"]),
            "sizing": self.cfg["sizing"], "per_symbol_sizing": self.cfg["per_symbol_sizing"], "symbols": symbols,
        }
        sym_sizing = PerSymbolSizingBootstrap.bootstrap_and_load_for_slot(sizing_dir, slot_template, symbols, create_missing=True)
        names = list(self.cfg["passports"])
        if passport_filter:
            wanted = {w.strip().lower() for w in passport_filter if w.strip()}
            names = [n for n in names if n.lower() in wanted or Path(n).stem.lower() in wanted]
        return [StrictConfigLoader.load_strategy_passport(strat_dir / fn, f"bt_{Path(fn).stem}", slot_template, sym_sizing) for fn in names]

    def _build_slot(
        self,
        passport: StrategyPassport,
        sim_cfg: SimExecutionConfig,
        specs: SpecManager,
        min_notional_safety_ratio: float,
    ) -> StrategySimSlot:
        n_syms = len(passport.symbols)
        broker = BacktestSimBroker(passport.slot_id, sim_cfg, specs)
        store = InMemoryRuntimeStore()
        metrics = BacktestMetricsCollector(
            passport.slot_id, passport.strategy_id, passport.start_balance_usd, passport.symbols
        )
        aggregator = CandleAggregator(passport.markov.candle_timeframe, history_maxlen=200)
        markov_engine = MarkovSignalEngine(passport.markov, passport.symbols)
        market_sentinel = MarketSentinel(passport.market_sentinel, passport.symbols)
        portfolio_risk_guard = PortfolioRiskGuard(passport.portfolio_risk, passport.start_balance_usd)
        grid_builder = GridBuilderFactory.create(
            passport.grid, GridCapitalSizer(passport.sizing, passport.symbol_sizing), specs, min_notional_safety_ratio
        )
        grid_rebuilder = GridRangeRebuilder(
            passport.grid, specs, min_notional_safety_ratio, sim_cfg.qty_zero_epsilon
        )
        grid_validator = GridValidator(specs, min_notional_safety_ratio)
        healer = GridTopologyHealer(
            spec_manager=specs,
            rebuy_on_unload_fill=passport.grid.rebuy_on_unload_fill,
            min_notional_safety_ratio=min_notional_safety_ratio,
            qty_zero_epsilon=sim_cfg.qty_zero_epsilon,
            max_active_limit_orders_per_side=passport.grid.max_active_limit_orders_per_side,
        )
        fsm = PositionLifecycleFSM(
            passport=passport,
            broker=broker,
            spec_manager=specs,
            runtime_store=store,
            grid_builder=grid_builder,
            grid_validator=grid_validator,
            topology_healer=healer,
            analytics=metrics,
            qty_zero_epsilon=sim_cfg.qty_zero_epsilon,
            taker_fee_rate=sim_cfg.taker_fee_rate,
            income_collector=broker,
            liquidation_retry_delay_sec=0.0,
            clock_ms=broker.clock_ms,
            market_sentinel=market_sentinel,
            portfolio_risk_guard=portfolio_risk_guard,
            grid_rebuilder=grid_rebuilder,
            order_placement_cfg=OrderPlacementConfig.instant(),
        )
        broker.set_stream_callbacks(fsm.on_position_update, fsm.on_order_trade_update)
        fsm.set_trading_enabled(True)
        return StrategySimSlot(
            passport=passport,
            broker=broker,
            aggregator=aggregator,
            markov_engine=markov_engine,
            market_sentinel=market_sentinel,
            portfolio_risk_guard=portfolio_risk_guard,
            fsm=fsm,
            metrics=metrics,
            low_trigger=np.full(n_syms, float("-inf"), dtype=np.float64),
            high_trigger=np.full(n_syms, float("inf"), dtype=np.float64),
        )

    @staticmethod
    async def _handle_symbol_tick(
        slot: StrategySimSlot, sym: str, sym_idx: int, px: float, ts_ms: int, symbols: Sequence[str]
    ) -> None:
        slot.broker.sim_now_ms = ts_ms
        slot.broker.update_price(sym, px)
        slot.fsm.on_price_tick(sym, px)
        await slot.broker.process_tick_for_symbol(sym, px, ts_ms)
        pair = slot.fsm.states[sym]
        for side in ("LONG", "SHORT"):
            st = pair[side]  # type: ignore[index]
            if st.lifecycle == PositionLifecycleState.ACTIVE and st.stop_loss_price is not None:
                breached = (px <= st.stop_loss_price) if side == "LONG" else (px >= st.stop_loss_price)
                if breached:
                    await slot.fsm.check_stop_losses()
                    break
        slot.refresh_triggers(symbols, sym_idx)

    @staticmethod
    def _flush_last_prices(
        slots: Sequence[StrategySimSlot], symbols: Sequence[str], last_prices_arr: np.ndarray, ts_ms: int
    ) -> None:
        for slot in slots:
            slot.broker.sim_now_ms = max(slot.broker.sim_now_ms, int(ts_ms))
            for k, sym in enumerate(symbols):
                lp = float(last_prices_arr[k])
                if lp > 0.0:
                    slot.broker.update_price(sym, lp)
                    slot.fsm.on_price_tick(sym, lp)

    @staticmethod
    async def _fire_scheduled_events_up_to(
        slots: Sequence[StrategySimSlot],
        symbols: Sequence[str],
        last_prices_arr: np.ndarray,
        sched_events: List[Tuple[int, str, Any]],
        sched_ptr: int,
        limit_ts_ms: int,
        precompiled_signals: Optional[Dict[int, List[MarkovSignalEvent]]],
        bench_bars_by_close: Optional[Dict[int, Candle]],
    ) -> int:
        while sched_ptr < len(sched_events) and sched_events[sched_ptr][0] <= limit_ts_ms:
            ev_ts, ev_kind, payload = sched_events[sched_ptr]
            sched_ptr += 1
            TickBacktestRunner._flush_last_prices(slots, symbols, last_prices_arr, ev_ts)

            if ev_kind == "FUNDING":
                rates_row: np.ndarray = payload
                for slot in slots:
                    for k, sym in enumerate(symbols):
                        rt = float(rates_row[k])
                        lp = float(last_prices_arr[k])
                        slot.portfolio_risk_guard.update_funding_rate(sym, rt)
                        if rt != 0.0 and lp > 0.0:
                            slot.broker.apply_funding_event(sym, rt, lp, ev_ts)
            elif ev_kind == "BAR_4H":
                bar_list: List[Candle] = payload
                bench_bar = bench_bars_by_close.get(ev_ts) if bench_bars_by_close else None
                if bench_bar is not None:
                    for slot in slots:
                        slot.market_sentinel.update_benchmark(bench_bar)

                if precompiled_signals is not None:
                    sigs_for_ts = precompiled_signals.get(ev_ts, [])
                    for slot in slots:
                        for c in bar_list:
                            slot.aggregator.record_closed_candle(c)
                            atr = slot.markov_engine.update_atr_only(c.symbol, c)
                            rebuilt = await slot.fsm.maybe_rebuild_grids(c.symbol, atr, c.close, ev_ts)
                            if rebuilt > 0:
                                await slot.broker.flush_pending_events()
                                slot.refresh_triggers(symbols, symbols.index(c.symbol))
                        for sig in sigs_for_ts:
                            slot.signals_seen += 1
                            if await slot.fsm.handle_markov_signal(sig, slot.aggregator.get_recent_candles(sig.symbol)):
                                slot.entries_opened += 1
                                await slot.broker.flush_pending_events()
                                slot.refresh_triggers(symbols, symbols.index(sig.symbol))
                else:
                    for slot in slots:
                        for c in bar_list:
                            slot.aggregator.record_closed_candle(c)
                            sig = slot.markov_engine.update_and_evaluate(c.symbol, c)
                            rebuilt = await slot.fsm.maybe_rebuild_grids(
                                c.symbol, slot.markov_engine.get_atr(c.symbol), c.close, ev_ts
                            )
                            if rebuilt > 0:
                                await slot.broker.flush_pending_events()
                                slot.refresh_triggers(symbols, symbols.index(c.symbol))
                            if sig is not None:
                                slot.signals_seen += 1
                                if await slot.fsm.handle_markov_signal(sig, slot.aggregator.get_recent_candles(sig.symbol)):
                                    slot.entries_opened += 1
                                    await slot.broker.flush_pending_events()
                                    slot.refresh_triggers(symbols, symbols.index(sig.symbol))
        return sched_ptr

    async def process_day_batch(
        self,
        batch: DayTickBatch,
        slots: Sequence[StrategySimSlot],
        last_prices_arr: np.ndarray,
        day_funding_events: List[Tuple[int, np.ndarray]],
        precompiled_signals: Optional[Dict[int, List[MarkovSignalEvent]]] = None,
        bench_bars_by_close: Optional[Dict[int, Candle]] = None,
        use_jit: bool = True,
        raw_mode: bool = False,
    ) -> int:
        """Прогоняет 1 UTC-сутки тиков по всем стратегиям в Lockstep (общий цикл для RAW и JIT)."""
        symbols = batch.symbols
        n_syms = len(symbols)
        sym_idx_arr, ts_arr, price_arr = batch.sym_idx, batch.ts_ms, batch.price
        n_ticks = int(ts_arr.shape[0])

        bars_by_close: Dict[int, List[Candle]] = {}
        for sym in symbols:
            for c in batch.bars_4h.get(sym, []):
                bars_by_close.setdefault(int(c.close_ts_ms), []).append(c)

        sched_events: List[Tuple[int, str, Any]] = [(int(f_ts), "FUNDING", f_row) for f_ts, f_row in day_funding_events]
        for c_ts in sorted(bars_by_close.keys()):
            sched_events.append((c_ts, "BAR_4H", bars_by_close[c_ts]))
        sched_events.sort(key=lambda item: (item[0], 0 if item[1] == "FUNDING" else 1))
        sched_ptr = 0

        global_low = np.full(n_syms, float("-inf"), dtype=np.float64)
        global_high = np.full(n_syms, float("inf"), dtype=np.float64)

        def _sync_global(sym_k: Optional[int] = None) -> None:
            for k in ((sym_k,) if sym_k is not None else range(n_syms)):
                global_low[k] = max(sl.low_trigger[k] for sl in slots)
                global_high[k] = min(sl.high_trigger[k] for sl in slots)

        for sl in slots:
            sl.refresh_triggers(symbols)
        _sync_global()

        if raw_mode:
            for i in range(n_ticks):
                t_ms = int(ts_arr[i])
                if sched_ptr < len(sched_events) and sched_events[sched_ptr][0] <= t_ms:
                    sched_ptr = await self._fire_scheduled_events_up_to(
                        slots, symbols, last_prices_arr, sched_events, sched_ptr, t_ms, precompiled_signals, bench_bars_by_close
                    )
                    _sync_global()
                s_k, px = int(sym_idx_arr[i]), float(price_arr[i])
                last_prices_arr[s_k] = px
                sym = symbols[s_k]
                for sl in slots:
                    sl.broker.sim_now_ms = t_ms
                    sl.broker.update_price(sym, px)
                    sl.fsm.on_price_tick(sym, px)
                    if px <= float(sl.low_trigger[s_k]) or px >= float(sl.high_trigger[s_k]):
                        await self._handle_symbol_tick(sl, sym, s_k, px, t_ms, symbols)
                        sl.event_ticks += 1
                _sync_global(s_k)
        else:
            cursor = 0
            while cursor < n_ticks:
                next_sched = sched_events[sched_ptr][0] if sched_ptr < len(sched_events) else (batch.day_end_ms + 1)
                if int(ts_arr[cursor]) >= next_sched:
                    sched_ptr = await self._fire_scheduled_events_up_to(
                        slots, symbols, last_prices_arr, sched_events, sched_ptr, int(ts_arr[cursor]), precompiled_signals, bench_bars_by_close
                    )
                    _sync_global()
                    continue
                hit = scan_next_event(
                    cursor, n_ticks, sym_idx_arr, ts_arr, price_arr, global_low, global_high, last_prices_arr, next_sched, use_jit=use_jit
                )
                if hit >= n_ticks:
                    break
                t_ms = int(ts_arr[hit])
                if t_ms >= next_sched:
                    sched_ptr = await self._fire_scheduled_events_up_to(
                        slots, symbols, last_prices_arr, sched_events, sched_ptr, t_ms, precompiled_signals, bench_bars_by_close
                    )
                    _sync_global()
                    cursor = hit
                    continue
                s_k, px = int(sym_idx_arr[hit]), float(price_arr[hit])
                sym = symbols[s_k]
                for sl in slots:
                    if px <= float(sl.low_trigger[s_k]) or px >= float(sl.high_trigger[s_k]):
                        await self._handle_symbol_tick(sl, sym, s_k, px, t_ms, symbols)
                        sl.event_ticks += 1
                _sync_global(s_k)
                cursor = hit + 1

        if sched_ptr < len(sched_events):
            await self._fire_scheduled_events_up_to(
                slots, symbols, last_prices_arr, sched_events, sched_ptr, batch.day_end_ms, precompiled_signals, bench_bars_by_close
            )
            _sync_global()
        if not raw_mode and n_ticks > 0:
            self._flush_last_prices(slots, symbols, last_prices_arr, int(ts_arr[-1]))
        for sl in slots:
            sl.metrics.record_equity_point(batch.day_end_ms, sl.fsm.get_equity_usd())
        return n_ticks

    async def _close_open_grids_end_of_sim(self, slots: Sequence[StrategySimSlot], end_ts_ms: int) -> None:
        for sl in slots:
            sl.broker.sim_now_ms = end_ts_ms
            for st in sl.fsm.get_active_states():
                px = sl.fsm.last_prices.get(st.symbol, st.avg_entry_price or st.entry_price or 0.0)
                rec = await sl.fsm.finalizer.execute_liquidation(st, px, "END_OF_SIM", "Mark-to-market close at end of backtest")
                if rec is not None:
                    sl.fsm._commit_finalized_record_locked(st, rec)

    async def run(
        self,
        *,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        passport_filter: Optional[Sequence[str]] = None,
        custom_passports: Optional[List[StrategyPassport]] = None,
        use_jit: bool = True,
        raw_mode: bool = False,
        force_recompile: bool = False,
        precompile_only: bool = False,
    ) -> BacktestRunOutput:
        t0 = time.perf_counter()
        period = self.cfg["period"]
        s_date = start_date or str(period["start_date"])
        e_date = end_date or str(period["end_date"])
        warmup_days = int(period["warmup_days"])

        ds = self.cfg["data_sources"]
        ex_cfg = self.cfg["execution"]
        sim_cfg = SimExecutionConfig.from_dict(ex_cfg)
        min_notional_safety = float(ex_cfg["min_notional_safety_pct"]) / 100.0
        io_workers = int(ex_cfg["io_workers"])

        passports = list(custom_passports) if custom_passports is not None else self.build_passports(passport_filter)
        if not passports:
            raise ValueError("No strategy passports selected for backtest")
        symbols = list(passports[0].symbols)
        bench_sym = passports[0].market_sentinel.benchmark_symbol

        repo = ReadOnlyTradeRepository(ds["trades_dirs"])
        cov = repo.audit_coverage(symbols, s_date, e_date)
        if cov["missing_count"] > 0:
            raise FileNotFoundError(f"Incomplete aggTrades coverage ({cov['missing_count']} missing): {cov['missing'][:5]}")

        specs = load_specs_from_exchange_info_file(ds["specs_file"])
        test_start_ms = date_to_utc_start_ms(s_date)
        test_end_ms = date_to_utc_start_ms(e_date) + DAY_MS
        warmup_start_ms = test_start_ms - warmup_days * DAY_MS
        all_same_markov = len({p.markov for p in passports}) == 1

        fp = compute_context_fingerprint(symbols, s_date, e_date, warmup_days, passports[0].markov, cov["total_zip_bytes"], bench_sym)
        cache_dir = (self.bt_dir / str(self.cfg["paths"]["cache_dir"])).resolve()
        cache_path = cache_dir / f"precompiled_4h_{s_date}_{e_date}.npz"

        ctx: Optional[PrecompiledBacktestContext] = None
        used_cache = False
        if not force_recompile and cache_path.exists():
            try:
                loaded = PrecompiledBacktestContext.load_npz(cache_path)
                if loaded.fingerprint == fp:
                    ctx = loaded
                    used_cache = True
                    self.logger.info(f"Loaded precompiled 4H+BTC+Markov cache: {cache_path.name} ({len(ctx.signals)} signals)")
            except Exception as exc:
                self.logger.warning(f"Precompiled cache unreadable, rebuilding ({exc})")

        dates = build_date_range(s_date, e_date)
        if precompile_only:
            if ctx is None:
                warmup_bars = load_warmup_4h_from_1m_cache(ds["warmup_1m_dirs"], symbols, warmup_start_ms, test_start_ms)
                bench_bars = load_benchmark_4h_from_1m_cache(ds["warmup_1m_dirs"], bench_sym, warmup_start_ms, test_end_ms)
                raw_funding = load_funding_rates(ds["funding_dir"], symbols, test_start_ms, test_end_ms)
                test_bars_acc: Dict[str, List[Candle]] = {s: [] for s in symbols}
                for d_str in dates:
                    b = load_day_ticks_polars(repo, symbols, d_str, max_workers=io_workers)
                    for s in symbols:
                        test_bars_acc[s].extend(b.bars_4h[s])
                ctx = CausalGridPrecompiler.compile_from_bars(
                    fingerprint=fp, symbols=symbols, start_date=s_date, end_date=e_date,
                    test_start_ms=test_start_ms, test_end_ms=test_end_ms, warmup_bars_4h=warmup_bars,
                    test_bars_4h=test_bars_acc, raw_funding=raw_funding, markov_cfg=passports[0].markov,
                    benchmark_symbol=bench_sym, benchmark_bars_4h=bench_bars,
                )
                ctx.save_npz(cache_path)
            return BacktestRunOutput(s_date, e_date, len(dates), 0, time.perf_counter() - t0, used_cache, cache_path, [])

        slots = [self._build_slot(p, sim_cfg, specs, min_notional_safety) for p in passports]
        warmup_bars = ctx.get_warmup_candles() if ctx is not None else load_warmup_4h_from_1m_cache(
            ds["warmup_1m_dirs"], symbols, warmup_start_ms, test_start_ms
        )
        raw_funding = None if ctx is not None else load_funding_rates(ds["funding_dir"], symbols, test_start_ms, test_end_ms)
        funding_by_day = _group_funding_by_day(symbols, test_start_ms, test_end_ms, ctx, raw_funding)

        bench_all: Optional[List[Candle]] = None
        if ctx is not None and ctx.bench_open_ts_ms is not None and ctx.bench_open_ts_ms.shape[0] > 0:
            bench_warmup, bench_test_map = ctx.get_benchmark_warmup_and_test()
        else:
            bench_all = load_benchmark_4h_from_1m_cache(ds["warmup_1m_dirs"], bench_sym, warmup_start_ms, test_end_ms)
            bench_warmup = [c for c in bench_all if c.close_ts_ms <= test_start_ms]
            bench_test_map = {int(c.close_ts_ms): c for c in bench_all if c.close_ts_ms > test_start_ms}

        # Прогрев барометра BTCUSDT и всех 14 монет строго <= test_start_ms
        use_precomp_signals = (ctx is not None) and all_same_markov
        for sl in slots:
            for bc in bench_warmup:
                sl.market_sentinel.update_benchmark(bc)

        last_prices_arr = np.zeros(len(symbols), dtype=np.float64)
        for col, sym in enumerate(symbols):
            w_list = warmup_bars.get(sym, [])
            if w_list:
                last_prices_arr[col] = float(w_list[-1].close)
            for sl in slots:
                for c in w_list:
                    sl.aggregator.record_closed_candle(c)
                    if use_precomp_signals:
                        sl.markov_engine.update_atr_only(sym, c)
                    else:
                        sl.markov_engine.update_and_evaluate(sym, c)
                if w_list:
                    sl.broker.update_price(sym, w_list[-1].close)
                    sl.fsm.on_price_tick(sym, w_list[-1].close)
        for sl in slots:
            sl.metrics.record_equity_point(test_start_ms, sl.fsm.get_equity_usd())

        precomp_signals = ctx.get_signals_by_close_ts() if use_precomp_signals else None
        collected_test_bars: Dict[str, List[Candle]] = {s: [] for s in symbols}
        total_ticks = 0

        self.logger.info(
            f"Starting tick backtest {s_date}..{e_date} ({len(dates)}d, {len(symbols)} symbols, "
            f"{len(slots)} variants, btc_bars={len(bench_warmup)}+{len(bench_test_map)}, jit={use_jit and HAS_NUMBA}, cache={used_cache})"
        )

        for idx_d, d_str in enumerate(dates, start=1):
            batch = load_day_ticks_polars(repo, symbols, d_str, max_workers=io_workers)
            if ctx is None and all_same_markov:
                for s in symbols:
                    collected_test_bars[s].extend(batch.bars_4h[s])
            n_t = await self.process_day_batch(
                batch=batch, slots=slots, last_prices_arr=last_prices_arr,
                day_funding_events=funding_by_day.get(batch.day_start_ms, []),
                precompiled_signals=precomp_signals, bench_bars_by_close=bench_test_map, use_jit=use_jit, raw_mode=raw_mode,
            )
            total_ticks += n_t
            if idx_d == 1 or idx_d % 30 == 0 or idx_d == len(dates):
                lead = max(slots, key=lambda s: s.fsm.get_equity_usd())
                self.logger.info(
                    f"Day {idx_d:3d}/{len(dates)} ({d_str}) | ticks={total_ticks:,} | "
                    f"leader={lead.passport.strategy_id} eq=${lead.fsm.get_equity_usd():.2f} "
                    f"(dd={lead.metrics.max_dd_pct:.1f}%, cyc={len(lead.metrics.cycles)}) | {time.perf_counter()-t0:.1f}s"
                )

        if ctx is None and all_same_markov and raw_funding is not None:
            CausalGridPrecompiler.compile_from_bars(
                fingerprint=fp, symbols=symbols, start_date=s_date, end_date=e_date, test_start_ms=test_start_ms, test_end_ms=test_end_ms,
                warmup_bars_4h=warmup_bars, test_bars_4h=collected_test_bars, raw_funding=raw_funding, markov_cfg=passports[0].markov,
                benchmark_symbol=bench_sym, benchmark_bars_4h=bench_all,
            ).save_npz(cache_path)

        open_before_close = {sl.passport.strategy_id: sl.fsm.count_active_grids() for sl in slots}
        await self._close_open_grids_end_of_sim(slots, test_end_ms)

        summaries: List[Dict[str, Any]] = []
        eq_series: Dict[str, List[Tuple[int, float]]] = {}
        for sl in slots:
            sl.metrics.record_equity_point(test_end_ms, sl.fsm.get_equity_usd())
            summaries.append(sl.metrics.build_summary(
                end_equity_usd=sl.fsm.get_equity_usd(), realized_balance_usd=sl.fsm.realized_balance_usd,
                open_grids_count=open_before_close[sl.passport.strategy_id], total_ticks_scanned=total_ticks,
                event_ticks_processed=sl.event_ticks, period_days=len(dates),
            ))
            eq_series[sl.passport.strategy_id] = list(sl.metrics.equity_points)

        return BacktestRunOutput(
            s_date, e_date, len(dates), total_ticks, round(time.perf_counter() - t0, 2), used_cache, cache_path, summaries, eq_series
        )
