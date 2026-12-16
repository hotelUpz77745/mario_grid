# Path: MarioGridBacktest/tests/test_backtest_integrity.py
# Role: Тесты целостности бэктеста ($0.00 паритет JIT vs RAW, 0 look-ahead прекомпилятора, паритет с PaperBroker, валидация Cocand и Mario)

from __future__ import annotations

import dataclasses
import math
import os
import tempfile
import unittest
from pathlib import Path
from typing import Dict, List, Tuple

import numpy as np

os.environ["MARIOGRID_SILENT"] = "1"

from MarioGridBot.CORE.config_loader import StrictConfigLoader
from MarioGridBot.CORE.FSM.lifecycle_fsm import PositionLifecycleFSM
from MarioGridBot.CORE.GRID.grid_builder import GridBuilderFactory, GridCapitalSizer
from MarioGridBot.CORE.GRID.grid_validator import GridValidator
from MarioGridBot.CORE.GRID.topology_healer import GridTopologyHealer
from MarioGridBot.CORE.MARKOV.signal_engine import MarkovSignalEngine
from MarioGridBot.CORE.models import Candle, MarkovSignalEvent, PositionLifecycleState
from MarioGridBot.CORE.spec_manager import SpecManager
from MarioGridBot.STORAGE.runtime_store import RuntimeStateStore
from MarioGridPaper.BROKER.paper_broker import PaperBrokerConfig, PaperGridBroker
from MarioGridPaper.STORAGE.paper_broker_store import PaperBrokerStore
from MarioGridBacktest.DATA.trade_source import (
    DAY_MS,
    FOUR_H_MS,
    DayTickBatch,
    ReadOnlyTradeRepository,
    date_to_utc_start_ms,
    load_benchmark_4h_from_1m_cache,
    load_day_ticks_polars,
    load_specs_from_exchange_info_file,
)
from MarioGridBacktest.ENGINE.backtest_runner import TickBacktestRunner
from MarioGridBacktest.ENGINE.precompiler import CausalGridPrecompiler, PrecompiledBacktestContext
from MarioGridBacktest.ENGINE.report_builder import load_mario_6m_benchmarks
from MarioGridBacktest.ENGINE.sim_broker import BacktestSimBroker, InMemoryRuntimeStore, SimExecutionConfig


ROOT_DIR = Path(__file__).resolve().parent.parent.parent
BT_DIR = ROOT_DIR / "MarioGridBacktest"
STRATEGIES_DIR = ROOT_DIR / "MarioGridBot" / "CFG" / "strategies"


def _make_synthetic_day_batch(
    date_str: str,
    symbols: Tuple[str, ...],
    price_paths: Dict[str, List[float]],
) -> DayTickBatch:
    day_start = date_to_utc_start_ms(date_str)
    day_end = day_start + DAY_MS
    sym_parts, ts_parts, p_parts = [], [], []
    bars_4h: Dict[str, List[Candle]] = {}

    for s_idx, sym in enumerate(symbols):
        pts = price_paths[sym]
        n = len(pts)
        step_ms = max(1, (DAY_MS - 1000) // max(1, n))
        ts = np.asarray([day_start + 500 + i * step_ms for i in range(n)], dtype=np.int64)
        p = np.asarray(pts, dtype=np.float64)
        sym_parts.append(np.full(n, s_idx, dtype=np.int32))
        ts_parts.append(ts)
        p_parts.append(p)

        bars: List[Candle] = []
        buckets = (ts - day_start) // FOUR_H_MS
        for b in range(6):
            m = buckets == b
            if not np.any(m):
                continue
            pb = p[m]
            b_open = day_start + b * FOUR_H_MS
            bars.append(
                Candle(sym, b_open, b_open + FOUR_H_MS, float(pb[0]), float(np.max(pb)), float(np.min(pb)), float(pb[-1]), float(len(pb) * 10.0))
            )
        bars_4h[sym] = bars

    all_s = np.concatenate(sym_parts)
    all_t = np.concatenate(ts_parts)
    all_p = np.concatenate(p_parts)
    order = np.argsort(all_t, kind="mergesort")
    return DayTickBatch(date_str, day_start, day_end, symbols, all_s[order], all_t[order], all_p[order], bars_4h, len(all_t))


class TestBacktestIntegrityAndParity(unittest.IsolatedAsyncioTestCase):
    def _build_test_specs(self) -> SpecManager:
        return SpecManager(
            specs_cfg={
                "SOLUSDT": {"tick_size": "0.01", "step_size": "0.01", "min_qty": "0.01", "min_notional_usd": 5.0},
                "ADAUSDT": {"tick_size": "0.0001", "step_size": "1", "min_qty": "1", "min_notional_usd": 5.0},
            }
        )

    async def test_jit_corridor_vs_raw_tick_by_tick_zero_dollar_parity(self) -> None:
        """Доказывает $0.000000 паритет между Numba коридорным сканером и полным RAW-прогоном (включая 3-дневный ATR-ребилд)."""
        runner = TickBacktestRunner(BT_DIR)
        base_passport = runner.build_passports(["atr_grid_5x30_curpx_r3d"])[0]
        passport = dataclasses.replace(base_passport, symbols=["SOLUSDT", "ADAUSDT"], hedge_mode=True)
        sim_cfg = SimExecutionConfig(0.0001, 0.0002, 0.0005, fill_on_touch=True, include_funding=True, qty_zero_epsilon=1e-8)
        specs = self._build_test_specs()

        # 4 дня: на 3-й день срабатывает плановый ATR-ребилд по SOLUSDT, затем выход в EDGE_TP; ADAUSDT бьёт STOP_LOSS
        sol_d1 = [100.0 + 1.8 * math.sin(i / 18.0) for i in range(240)]
        sol_d2 = [101.0 + 2.0 * math.sin(i / 16.0) for i in range(240)]
        sol_d3 = [102.0 + 1.8 * math.cos(i / 16.0) for i in range(240)]
        sol_d4 = [102.5 + (i / 239.0) * 16.0 + 1.2 * math.sin(i / 10.0) for i in range(240)]  # уход в EDGE_TP
        ada_d1 = [1.000 + 0.015 * math.cos(i / 20.0) for i in range(240)]
        ada_d2 = [1.000 - (i / 239.0) * 0.14 for i in range(240)]  # пробой STOP_LOSS
        ada_d3 = [0.900 + 0.01 * math.sin(i / 20.0) for i in range(240)]
        ada_d4 = [0.900 + 0.01 * math.cos(i / 20.0) for i in range(240)]

        batches = [
            _make_synthetic_day_batch("2026-06-08", ("SOLUSDT", "ADAUSDT"), {"SOLUSDT": sol_d1, "ADAUSDT": ada_d1}),
            _make_synthetic_day_batch("2026-06-09", ("SOLUSDT", "ADAUSDT"), {"SOLUSDT": sol_d2, "ADAUSDT": ada_d2}),
            _make_synthetic_day_batch("2026-06-10", ("SOLUSDT", "ADAUSDT"), {"SOLUSDT": sol_d3, "ADAUSDT": ada_d3}),
            _make_synthetic_day_batch("2026-06-11", ("SOLUSDT", "ADAUSDT"), {"SOLUSDT": sol_d4, "ADAUSDT": ada_d4}),
        ]
        b1, b4 = batches[0], batches[-1]

        # Прогреваем ATR на 20 4H-барах до старта, чтобы на 3-й день ATR был готов для ребилда
        warm_candles: List[Candle] = []
        w_ts = b1.day_start_ms - 20 * FOUR_H_MS
        for k in range(20):
            warm_candles.append(Candle("SOLUSDT", w_ts, w_ts + FOUR_H_MS, 100.0, 102.0, 98.0, 100.5, 500.0))
            warm_candles.append(Candle("ADAUSDT", w_ts, w_ts + FOUR_H_MS, 1.0, 1.03, 0.97, 1.0, 500.0))
            w_ts += FOUR_H_MS

        sig_ts1 = b1.day_start_ms + FOUR_H_MS
        precomp_signals: Dict[int, List[MarkovSignalEvent]] = {
            sig_ts1: [
                MarkovSignalEvent("SOLUSDT", "LONG", sig_ts1, sol_d1[40], "BULL", 0.55, 0.85, 1.0, 2.5, 0.35),
                MarkovSignalEvent("ADAUSDT", "LONG", sig_ts1, ada_d1[40], "BULL", 0.45, 0.80, 1.0, 0.03, 0.30),
            ]
        }

        async def _run_mode(raw: bool):
            slot = runner._build_slot(passport, sim_cfg, specs, min_notional_safety_ratio=0.05)
            for wc in warm_candles:
                slot.markov_engine.update_atr_only(wc.symbol, wc)
            lp = np.asarray([100.0, 1.0], dtype=np.float64)
            for idx_b, bt in enumerate(batches):
                f_ev = [(bt.day_start_ms + 8 * 3_600_000, np.asarray([0.0003, -0.0002], dtype=np.float64))]
                await runner.process_day_batch(bt, [slot], lp, f_ev, precompiled_signals=precomp_signals, use_jit=not raw, raw_mode=raw)
            await runner._close_open_grids_end_of_sim([slot], b4.day_end_ms)
            return slot

        slot_raw = await _run_mode(raw=True)
        slot_jit = await _run_mode(raw=False)

        self.assertGreaterEqual(len(slot_raw.metrics.cycles), 2)
        self.assertEqual(len(slot_jit.metrics.cycles), len(slot_raw.metrics.cycles))
        self.assertAlmostEqual(slot_jit.fsm.get_equity_usd(), slot_raw.fsm.get_equity_usd(), places=8)
        self.assertAlmostEqual(slot_jit.fsm.realized_balance_usd, slot_raw.fsm.realized_balance_usd, places=8)
        # Убеждаемся, что 3-дневный ATR-ребилд реально сработал на SOLUSDT и идентичен в JIT и RAW
        self.assertGreaterEqual(sum(c.rebuilds_count for c in slot_jit.metrics.cycles), 1)

        sm = slot_jit.metrics.build_summary(
            end_equity_usd=slot_jit.fsm.get_equity_usd(), realized_balance_usd=slot_jit.fsm.realized_balance_usd,
            open_grids_count=0, total_ticks_scanned=100, event_ticks_processed=10, period_days=4,
        )
        self.assertIn("avg_cycle_pnl_usd", sm)
        self.assertIn("avg_r_multiple", sm)
        self.assertIn("net_pingpong_alpha_usd", sm)
        self.assertGreaterEqual(sm["rebuilds_total"], 1)

        for c_jit, c_raw in zip(slot_jit.metrics.cycles, slot_raw.metrics.cycles):
            self.assertEqual(c_jit.cycle_id, c_raw.cycle_id)
            self.assertEqual(c_jit.exit_reason, c_raw.exit_reason)
            self.assertEqual(c_jit.rebuilds_count, c_raw.rebuilds_count)
            self.assertEqual(c_jit.opened_ts_ms, c_raw.opened_ts_ms)
            self.assertEqual(c_jit.closed_ts_ms, c_raw.closed_ts_ms)
            self.assertEqual(c_jit.grid_fills_count, c_raw.grid_fills_count)
            self.assertAlmostEqual(c_jit.entry_price, c_raw.entry_price, places=8)
            self.assertAlmostEqual(c_jit.exit_price, c_raw.exit_price, places=8)
            self.assertAlmostEqual(c_jit.net_pnl_usd, c_raw.net_pnl_usd, places=8)
            self.assertAlmostEqual(c_jit.funding_usd, c_raw.funding_usd, places=8)
            # Проверяем исторические часы (НЕ wall-clock time.time()!)
            self.assertGreaterEqual(c_jit.opened_ts_ms, b1.day_start_ms)
            self.assertLessEqual(c_jit.closed_ts_ms, b4.day_end_ms)

    async def test_jit_vs_raw_parity_on_incomplete_final_day(self) -> None:
        """Регрессия: на неполном последнем дне (без 4H-закрытия в конце) JIT обязан сбросить финальные цены до END_OF_SIM ($0.00 паритет с RAW)."""
        runner = TickBacktestRunner(BT_DIR)
        base_passport = runner.build_passports(["atr_grid_5x30_curpx_r3d"])[0]
        passport = dataclasses.replace(base_passport, symbols=["SOLUSDT"], hedge_mode=True)
        sim_cfg = SimExecutionConfig(0.0002, 0.0002, 0.0005, fill_on_touch=True, include_funding=False, qty_zero_epsilon=1e-8)
        specs = self._build_test_specs()

        day1 = _make_synthetic_day_batch("2026-12-14", ("SOLUSDT",), {"SOLUSDT": [100.0] * 240})
        # Неполный 2-й день: 13 часов тиков без закрытия 4H-бара в 13:00 UTC, последний тик уходит внутрь коридора (99.45)
        d2_start = date_to_utc_start_ms("2026-12-15")
        n_part = 130
        ts2 = np.asarray([d2_start + i * 360_000 for i in range(n_part)], dtype=np.int64)
        px2 = np.asarray([100.0 - (i / (n_part - 1)) * 0.55 for i in range(n_part)], dtype=np.float64)
        bars2 = [
            Candle("SOLUSDT", d2_start + b * FOUR_H_MS, d2_start + (b + 1) * FOUR_H_MS, 100.0, 100.1, 99.6, 99.8, 100.0)
            for b in range(3)  # закрытия 04:00, 08:00, 12:00 UTC — между 12:00 и 12:54 бар ещё не закрыт!
        ]
        day2 = DayTickBatch(
            "2026-12-15", d2_start, d2_start + 13 * 3_600_000, ("SOLUSDT",),
            np.zeros(n_part, dtype=np.int32), ts2, px2, {"SOLUSDT": bars2}, n_part,
        )
        warm = [
            Candle("SOLUSDT", day1.day_start_ms - (20 - k) * FOUR_H_MS, day1.day_start_ms - (19 - k) * FOUR_H_MS, 100.0, 102.0, 98.0, 100.0, 500.0)
            for k in range(20)
        ]
        sig_ts = day1.day_start_ms + FOUR_H_MS
        sigs = {sig_ts: [MarkovSignalEvent("SOLUSDT", "SHORT", sig_ts, 100.0, "BEAR", 0.55, 0.85, 1.0, 2.5, 0.35)]}

        async def _run(raw: bool):
            sl = runner._build_slot(passport, sim_cfg, specs, 0.05)
            for wc in warm:
                sl.markov_engine.update_atr_only("SOLUSDT", wc)
            lp = np.asarray([100.0], dtype=np.float64)
            for bt in (day1, day2):
                await runner.process_day_batch(bt, [sl], lp, [], precompiled_signals=sigs, use_jit=not raw, raw_mode=raw)
            await runner._close_open_grids_end_of_sim([sl], day2.day_end_ms)
            return sl

        s_raw = await _run(raw=True)
        s_jit = await _run(raw=False)
        self.assertEqual(len(s_jit.metrics.cycles), 1)
        self.assertAlmostEqual(s_jit.metrics.cycles[0].exit_price, s_raw.metrics.cycles[0].exit_price, places=8)
        self.assertAlmostEqual(s_jit.fsm.get_equity_usd(), s_raw.fsm.get_equity_usd(), places=8)

    def test_precompiler_zero_lookahead_and_exact_markov_parity(self) -> None:
        """Доказывает 0 look-ahead: усечение будущих 15 дней не меняет ни одного сигнала первых 15 дней."""
        runner = TickBacktestRunner(BT_DIR)
        markov_cfg = runner.build_passports(["atr_grid_5x30_curpx_r3d"])[0].markov
        test_start = date_to_utc_start_ms("2026-06-08")
        warmup_start = test_start - 220 * DAY_MS

        # 220 дней прогрева + 30 дней теста с трендовыми фазами
        all_candles: List[Candle] = []
        px = 100.0
        for b in range((220 + 30) * 6):
            o_ts = warmup_start + b * FOUR_H_MS
            c_ts = o_ts + FOUR_H_MS
            drift = 0.0025 if (b // 90) % 2 == 0 else -0.0020
            nxt = max(10.0, px * (1.0 + drift + 0.003 * math.sin(b / 5.0)))
            all_candles.append(Candle("SOLUSDT", o_ts, c_ts, px, max(px, nxt) * 1.004, min(px, nxt) * 0.996, nxt, 1000.0))
            px = nxt

        warmup_bars = {"SOLUSDT": [c for c in all_candles if c.close_ts_ms <= test_start]}
        test_30d = {"SOLUSDT": [c for c in all_candles if c.open_ts_ms >= test_start]}
        mid_ts = test_start + 15 * DAY_MS
        test_15d = {"SOLUSDT": [c for c in test_30d["SOLUSDT"] if c.close_ts_ms <= mid_ts]}

        ctx_full = CausalGridPrecompiler.compile_from_bars(
            fingerprint="fp_full",
            symbols=["SOLUSDT"],
            start_date="2026-06-08",
            end_date="2026-07-07",
            test_start_ms=test_start,
            test_end_ms=test_start + 30 * DAY_MS,
            warmup_bars_4h=warmup_bars,
            test_bars_4h=test_30d,
            raw_funding={},
            markov_cfg=markov_cfg,
        )
        ctx_trunc = CausalGridPrecompiler.compile_from_bars(
            fingerprint="fp_trunc",
            symbols=["SOLUSDT"],
            start_date="2026-06-08",
            end_date="2026-06-22",
            test_start_ms=test_start,
            test_end_ms=mid_ts,
            warmup_bars_4h=warmup_bars,
            test_bars_4h=test_15d,
            raw_funding={},
            markov_cfg=markov_cfg,
        )

        # Round-trip через .npz и сравнение усечённого и полного прогонов
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "ctx.npz"
            ctx_full.save_npz(p)
            ctx_reloaded = PrecompiledBacktestContext.load_npz(p)

        full_first_15 = [s for s in ctx_reloaded.signals if s.signal_ts_ms <= mid_ts]
        self.assertGreater(len(full_first_15), 0)
        self.assertEqual(len(full_first_15), len(ctx_trunc.signals))
        for s1, s2 in zip(full_first_15, ctx_trunc.signals):
            self.assertEqual(s1.signal_ts_ms, s2.signal_ts_ms)
            self.assertEqual(s1.side, s2.side)
            self.assertAlmostEqual(s1.net_score_ratio, s2.net_score_ratio, places=12)
            self.assertAlmostEqual(s1.confidence_multiplier, s2.confidence_multiplier, places=12)

        # Проверка паритета с живым инкрементальным MarkovSignalEngine
        live_eng = MarkovSignalEngine(markov_cfg, ["SOLUSDT"])
        live_sigs = []
        for c in all_candles:
            sig = live_eng.update_and_evaluate("SOLUSDT", c)
            if sig is not None and c.close_ts_ms >= test_start:
                live_sigs.append(sig)
        self.assertEqual(len(live_sigs), len(ctx_reloaded.signals))

        # Защита от протечки прогрева в тестовое окно обязана бросать ValueError
        bad_warmup = {"SOLUSDT": warmup_bars["SOLUSDT"] + [test_30d["SOLUSDT"][0]]}
        with self.assertRaises(ValueError):
            CausalGridPrecompiler.compile_from_bars(
                fingerprint="bad",
                symbols=["SOLUSDT"],
                start_date="2026-06-08",
                end_date="2026-06-22",
                test_start_ms=test_start,
                test_end_ms=mid_ts,
                warmup_bars_4h=bad_warmup,
                test_bars_4h=test_15d,
                raw_funding={},
                markov_cfg=markov_cfg,
            )

    async def test_sim_broker_matches_paper_broker_and_funding_sign(self) -> None:
        """Сверяет точный математический паритет BacktestSimBroker vs PaperGridBroker и знаки 8h Funding."""
        specs = self._build_test_specs()
        runner = TickBacktestRunner(BT_DIR)
        passport = dataclasses.replace(
            runner.build_passports(["atr_grid_5x30_curpx_r3d"])[0], symbols=["SOLUSDT"], hedge_mode=False
        )
        with tempfile.TemporaryDirectory() as td:
            p_cfg = PaperBrokerConfig(0.0001, 0.0002, 0.0005, fill_on_touch=True)
            paper_b = PaperGridBroker("p", p_cfg, specs, PaperBrokerStore(Path(td) / "pb"), 1e-8)
            paper_fsm = PositionLifecycleFSM(
                passport, paper_b, specs, RuntimeStateStore(Path(td) / "rt"),
                GridBuilderFactory.create(passport.grid, GridCapitalSizer(passport.sizing), specs, 0.05),
                GridValidator(specs, 0.05),
                GridTopologyHealer(
                    specs, True, 0.05, 1e-8, max_active_limit_orders_per_side=passport.grid.max_active_limit_orders_per_side
                ),
                None, 1e-8, 0.0005, income_collector=paper_b, liquidation_retry_delay_sec=0.0,
            )
            paper_b.set_stream_callbacks(paper_fsm.on_position_update, paper_fsm.on_order_trade_update)
            paper_fsm.set_trading_enabled(True)
            paper_fsm.on_price_tick("SOLUSDT", 100.0)
            paper_b.update_price("SOLUSDT", 100.0)

            sim_cfg = SimExecutionConfig(0.0001, 0.0002, 0.0005, fill_on_touch=True, include_funding=False, qty_zero_epsilon=1e-8)
            sim_b = BacktestSimBroker("s", sim_cfg, specs)
            sim_b.sim_now_ms = 1_780_876_800_000
            sim_fsm = PositionLifecycleFSM(
                passport, sim_b, specs, InMemoryRuntimeStore(),
                GridBuilderFactory.create(passport.grid, GridCapitalSizer(passport.sizing), specs, 0.05),
                GridValidator(specs, 0.05),
                GridTopologyHealer(
                    specs, True, 0.05, 1e-8, max_active_limit_orders_per_side=passport.grid.max_active_limit_orders_per_side
                ),
                None, 1e-8, 0.0005, income_collector=sim_b, liquidation_retry_delay_sec=0.0, clock_ms=sim_b.clock_ms,
            )
            sim_b.set_stream_callbacks(sim_fsm.on_position_update, sim_fsm.on_order_trade_update)
            sim_fsm.set_trading_enabled(True)
            sim_fsm.on_price_tick("SOLUSDT", 100.0)
            sim_b.update_price("SOLUSDT", 100.0)

            sig = MarkovSignalEvent("SOLUSDT", "LONG", 1_780_876_800_000, 100.0, "BULL", 0.5, 0.85, 1.0, 2.0, 0.35)
            await paper_fsm.handle_markov_signal(sig, [])
            await sim_fsm.handle_markov_signal(sig, [])

            st_p = paper_fsm.states["SOLUSDT"]["LONG"]
            st_s = sim_fsm.states["SOLUSDT"]["LONG"]
            assert st_p.cur_grid_index is not None
            buy_px = st_p.levels[st_p.cur_grid_index - 1].price
            edge_px = st_p.levels[st_p.final_unload_edge_index() or 0].price + 1.0

            import time as _t
            now_p = int(_t.time() * 1000) + 500
            paper_fsm.on_price_tick("SOLUSDT", buy_px)
            await paper_b.on_price_tick("SOLUSDT", buy_px, now_p)
            paper_fsm.on_price_tick("SOLUSDT", edge_px)
            await paper_b.on_price_tick("SOLUSDT", edge_px, now_p + 1000)

            sim_fsm.on_price_tick("SOLUSDT", buy_px)
            await sim_b.process_tick_for_symbol("SOLUSDT", buy_px, sim_b.sim_now_ms + 500)
            sim_fsm.on_price_tick("SOLUSDT", edge_px)
            await sim_b.process_tick_for_symbol("SOLUSDT", edge_px, sim_b.sim_now_ms + 1500)

            self.assertEqual(st_p.lifecycle, PositionLifecycleState.IDLE)
            self.assertEqual(st_s.lifecycle, PositionLifecycleState.IDLE)
            self.assertAlmostEqual(sim_fsm.realized_balance_usd, paper_fsm.realized_balance_usd, places=5)

            # Проверка знаков 8h Funding: rate > 0 списывается с LONG и начисляется на SHORT
            f_broker = BacktestSimBroker("f", SimExecutionConfig(0.0, 0.0, 0.0, True, True, 1e-8), specs)
            f_broker.sim_now_ms = 1000
            f_broker.update_price("SOLUSDT", 100.0)
            await f_broker.make_order("SOLUSDT", 10.0, "BUY", "LONG", "MARKET")
            await f_broker.make_order("SOLUSDT", 5.0, "SELL", "SHORT", "MARKET")
            cf = f_broker.apply_funding_event("SOLUSDT", rate=0.001, mark_price=100.0, ts_ms=2000)
            # LONG (-1000 * 0.001 = -1.0) + SHORT (+500 * 0.001 = +0.5) = -0.5
            self.assertAlmostEqual(cf, -0.5, places=6)

    def test_real_cocand_coverage_and_mario_benchmark_loading(self) -> None:
        """Проверяет реальные внешние данные Cocand/HRON_3 (100% покрытие) и чтение эталонных отчётов Mario."""
        runner = TickBacktestRunner(BT_DIR)
        ds = runner.cfg["data_sources"]
        symbols = list(runner.cfg["symbols"])
        repo = ReadOnlyTradeRepository(ds["trades_dirs"])
        cov = repo.audit_coverage(symbols, "2026-06-08", "2026-12-08")
        self.assertEqual(cov["missing_count"], 0)
        self.assertEqual(cov["found_total"], 184 * len(symbols))

        day_batch = load_day_ticks_polars(repo, ["SOLUSDT", "AVAXUSDT"], "2026-06-08", max_workers=2)
        self.assertGreater(len(day_batch.ts_ms), 100_000)
        self.assertTrue(bool(np.all(day_batch.ts_ms[1:] >= day_batch.ts_ms[:-1])))
        self.assertTrue(bool(np.all(day_batch.price > 0.0)))
        for sym in ("SOLUSDT", "AVAXUSDT"):
            self.assertEqual(len(day_batch.bars_4h[sym]), 6)
            for bar in day_batch.bars_4h[sym]:
                self.assertLessEqual(bar.low, bar.open)
                self.assertLessEqual(bar.low, bar.close)
                self.assertGreaterEqual(bar.high, bar.open)
                self.assertGreaterEqual(bar.high, bar.close)
                self.assertGreater(bar.volume, 0.0)

        bench = load_mario_6m_benchmarks(ds["mario_reports_dir"])
        self.assertGreaterEqual(len(bench), 3)
        names = {b["name"] for b in bench}
        self.assertTrue(any("V2_PROFIT_TRAIL10" in n for n in names))
        self.assertTrue(any("Alpha14" in n for n in names))

        specs = load_specs_from_exchange_info_file(ds["specs_file"])
        for sym in symbols:
            self.assertTrue(specs.has_spec(sym), f"Missing spec for {sym}")

        # Проверка реального барометра BTCUSDT на прогрев + тестовое окно (220d + 184d)
        t_start = date_to_utc_start_ms("2026-06-08")
        t_end = date_to_utc_start_ms("2026-12-08") + DAY_MS
        btc_bars = load_benchmark_4h_from_1m_cache(ds["warmup_1m_dirs"], "BTCUSDT", t_start - 220 * DAY_MS, t_end)
        btc_warm = [c for c in btc_bars if c.close_ts_ms <= t_start]
        btc_test = [c for c in btc_bars if c.close_ts_ms > t_start]
        self.assertGreaterEqual(len(btc_warm), 1000)
        self.assertGreaterEqual(len(btc_test), 1000)

    async def test_jit_vs_raw_parity_with_sentinel_and_portfolio_risk_guard(self) -> None:
        """Доказывает $0.000000 паритет JIT vs RAW при включённых MarketSentinel(BTC) и PortfolioRiskGuard."""
        runner = TickBacktestRunner(BT_DIR)
        base_p = runner.build_passports(["atr_grid_5x30_curpx_r3d"])[0]
        pr_on = dataclasses.replace(base_p.portfolio_risk, enabled=True, max_same_side_grids=1, dd_throttle_enabled=True, funding_guard_enabled=True)
        ms_on = dataclasses.replace(base_p.market_sentinel, enabled=True, btc_sentiment_enabled=True, btc_ema_period=10)
        passport = dataclasses.replace(base_p, symbols=["SOLUSDT", "ADAUSDT"], hedge_mode=False, portfolio_risk=pr_on, market_sentinel=ms_on)
        sim_cfg = SimExecutionConfig(0.0001, 0.0002, 0.0005, fill_on_touch=True, include_funding=True, qty_zero_epsilon=1e-8)
        specs = self._build_test_specs()

        sol_d1 = [100.0 + 2.0 * math.sin(i / 16.0) for i in range(240)]
        ada_d1 = [1.000 - (i / 239.0) * 0.08 for i in range(240)]
        b1 = _make_synthetic_day_batch("2026-06-08", ("SOLUSDT", "ADAUSDT"), {"SOLUSDT": sol_d1, "ADAUSDT": ada_d1})

        # Прогреваем BTCUSDT падающим трендом -> BTC BEAR
        btc_warm: List[Candle] = []
        ts = b1.day_start_ms - 35 * DAY_MS
        px = 60_000.0
        for _ in range(35 * 6):
            nxt = px * 0.9985
            btc_warm.append(Candle("BTCUSDT", ts, ts + FOUR_H_MS, px, max(px, nxt) * 1.002, min(px, nxt) * 0.998, nxt, 1000.0))
            px = nxt
            ts += FOUR_H_MS
        btc_test_map = {b1.day_start_ms + FOUR_H_MS: Candle("BTCUSDT", b1.day_start_ms, b1.day_start_ms + FOUR_H_MS, px, px * 1.002, px * 0.997, px * 0.998, 1000.0)}

        sig_ts = b1.day_start_ms + FOUR_H_MS
        precomp_signals: Dict[int, List[MarkovSignalEvent]] = {
            sig_ts: [
                MarkovSignalEvent("SOLUSDT", "LONG", sig_ts, sol_d1[40], "BULL", 0.50, 0.85, 1.2, 2.5, 0.32, volatility_multiplier=0.80),
                MarkovSignalEvent("ADAUSDT", "LONG", sig_ts, ada_d1[40], "BULL", 0.45, 0.80, 1.0, 0.03, 0.30, volatility_multiplier=0.90),
            ]
        }
        fund_d1 = [(b1.day_start_ms, np.asarray([0.0008, 0.0001], dtype=np.float64))]

        async def _run(raw: bool):
            slot = runner._build_slot(passport, sim_cfg, specs, min_notional_safety_ratio=0.05)
            for bc in btc_warm:
                slot.market_sentinel.update_benchmark(bc)
            lp = np.asarray([100.0, 1.0], dtype=np.float64)
            await runner.process_day_batch(
                b1, [slot], lp, fund_d1, precompiled_signals=precomp_signals, bench_bars_by_close=btc_test_map, use_jit=not raw, raw_mode=raw
            )
            await runner._close_open_grids_end_of_sim([slot], b1.day_end_ms)
            return slot

        s_raw = await _run(raw=True)
        s_jit = await _run(raw=False)
        # max_same_side_grids=1 обязан пропустить только SOLUSDT и заблокировать ADAUSDT
        self.assertEqual(s_raw.entries_opened, 1)
        self.assertEqual(s_jit.entries_opened, 1)
        self.assertAlmostEqual(s_jit.fsm.get_equity_usd(), s_raw.fsm.get_equity_usd(), places=8)
        self.assertAlmostEqual(s_jit.fsm.realized_balance_usd, s_raw.fsm.realized_balance_usd, places=8)

    def test_fiveyear_1m_4pt_expansion_and_mario_5y_benchmarks(self) -> None:
        """Проверяет порядок консервативных 4pt-тиков из 1m-свечей и загрузку эталонов Mario 5Y."""
        from MarioGridBacktest.run_fiveyear_1m import _expand_1m_to_4pt_ticks, load_mario_5y_benchmarks

        ts = np.asarray([60_000, 120_000], dtype=np.int64)
        # 1-я свеча зелёная (O=100, H=105, L=98, C=104) -> O, L, H, C
        # 2-я свеча красная (O=104, H=106, L=99, C=101) -> O, H, L, C
        oh = np.asarray([[100.0, 105.0, 98.0, 104.0, 10.0], [104.0, 106.0, 99.0, 101.0, 12.0]], dtype=np.float64)
        t4, p4 = _expand_1m_to_4pt_ticks(ts, oh)
        self.assertEqual(p4.tolist(), [100.0, 98.0, 105.0, 104.0, 104.0, 106.0, 99.0, 101.0])
        self.assertTrue(bool(np.all(t4[1:] > t4[:-1])))

        runner = TickBacktestRunner(BT_DIR)
        b5 = load_mario_5y_benchmarks(runner.cfg["data_sources"]["mario_reports_dir"])
        self.assertEqual(len(b5), 3)
        self.assertTrue(any("ratchet5_1h" in b["name"] for b in b5))


if __name__ == "__main__":
    unittest.main()
