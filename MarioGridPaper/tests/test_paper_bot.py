# Path: MarioGridPaper/tests/test_paper_bot.py
# Role: E2E-тесты бумажного бота MarioGridPaper (живые тики, Ping-Pong, HEDGE+SL, персистенция/рестарт, точный PnL и график)

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any, Tuple
from unittest.mock import AsyncMock, patch

os.environ["MARIOGRID_SILENT"] = "1"

from MarioGridBot.ANALYTICS.grid_analytics import GridAnalyticsManager
from MarioGridBot.ANALYTICS.plotter import MATPLOTLIB_AVAILABLE, generate_equity_curve
from MarioGridBot.CORE.config_loader import StrictConfigLoader
from MarioGridBot.CORE.FSM.lifecycle_fsm import PositionLifecycleFSM
from MarioGridBot.CORE.FSM.reconciler import ExchangeReconciler
from MarioGridBot.CORE.GRID.grid_builder import GridBuilderFactory, GridCapitalSizer
from MarioGridBot.CORE.GRID.grid_validator import GridValidator
from MarioGridBot.CORE.GRID.topology_healer import GridTopologyHealer
from MarioGridBot.CORE.models import MarkovSignalEvent, PositionLifecycleState, SideType
from MarioGridBot.CORE.spec_manager import SpecManager
from MarioGridBot.STORAGE.analytics_store import JsonCsvAnalyticsStore
from MarioGridBot.STORAGE.runtime_store import RuntimeStateStore
from MarioGridBot.TG.alert_formatter import format_status_snapshot_html
from MarioGridPaper.BROKER.paper_broker import PaperBrokerConfig, PaperGridBroker
from MarioGridPaper.runtime import MarioGridPaperRuntime
from MarioGridPaper.STORAGE.paper_broker_store import PaperBrokerStore


ROOT_DIR = Path(__file__).resolve().parent.parent.parent
PAPER_DIR = ROOT_DIR / "MarioGridPaper"
PAPER_CFG_PATH = PAPER_DIR / "CFG" / "app_paper.json"
STRATEGIES_DIR = ROOT_DIR / "MarioGridBot" / "CFG" / "strategies"


class TestMarioGridPaperBot(unittest.IsolatedAsyncioTestCase):
    def _build_paper_stack(
        self,
        tmp_dir: Path,
        hedge_mode: bool = False,
        slippage_pct: float = 0.02,
    ) -> Tuple[PositionLifecycleFSM, ExchangeReconciler, PaperGridBroker, GridAnalyticsManager]:
        app_cfg = StrictConfigLoader.read_json(PAPER_CFG_PATH)
        slot_cfg = dict(app_cfg["active_strategies"]["markov_grid_paper"])
        slot_cfg["symbols"] = ["SOLUSDT"]
        passport = StrictConfigLoader.load_strategy_passport(
            STRATEGIES_DIR / "atr_grid_5x30_curpx_r3d.json", "paper_test_slot", slot_cfg
        )
        passport = dataclasses.replace(passport, hedge_mode=hedge_mode)

        specs = SpecManager(
            specs_cfg={"SOLUSDT": {"tick_size": "0.01", "step_size": "0.01", "min_qty": "0.01", "min_notional_usd": 5.0}}
        )
        p_cfg = PaperBrokerConfig(
            market_slippage_rate=slippage_pct / 100.0,
            maker_fee_rate=0.0002,
            taker_fee_rate=0.0005,
            fill_on_touch=True,
        )
        broker_store = PaperBrokerStore(tmp_dir / "paper_broker")
        broker = PaperGridBroker("paper_test_slot", p_cfg, specs, broker_store, qty_zero_epsilon=1e-8)
        runtime_store = RuntimeStateStore(tmp_dir / "runtime")
        an_store = JsonCsvAnalyticsStore("paper_test_slot", tmp_dir / "analytics", 300, 30.0)
        analytics = GridAnalyticsManager("paper_test_slot", passport.strategy_id, 1000.0, passport.symbols, an_store, 0.0)

        fsm = PositionLifecycleFSM(
            passport=passport,
            broker=broker,
            spec_manager=specs,
            runtime_store=runtime_store,
            grid_builder=GridBuilderFactory.create(passport.grid, GridCapitalSizer(passport.sizing), specs, 0.05),
            grid_validator=GridValidator(specs, min_notional_safety_ratio=0.05),
            topology_healer=GridTopologyHealer(
                specs,
                True,
                0.05,
                1e-8,
                max_active_limit_orders_per_side=passport.grid.max_active_limit_orders_per_side,
            ),
            analytics=analytics,
            qty_zero_epsilon=1e-8,
            taker_fee_rate=p_cfg.taker_fee_rate,
            income_collector=broker,
            liquidation_retry_delay_sec=0.0,
        )
        broker.set_stream_callbacks(fsm.on_position_update, fsm.on_order_trade_update)
        fsm.set_trading_enabled(True)
        fsm.on_price_tick("SOLUSDT", 100.0)
        broker.update_price("SOLUSDT", 100.0)
        reconciler = ExchangeReconciler(fsm)
        return fsm, reconciler, broker, analytics

    @staticmethod
    def _sig(side: SideType = "LONG", px: float = 100.0) -> MarkovSignalEvent:
        now_ms = int(time.time() * 1000)
        return MarkovSignalEvent(
            "SOLUSDT", side, now_ms, px, "BULL" if side == "LONG" else "BEAR", 0.5 if side == "LONG" else -0.5, 0.85, 1.0, 2.0, 0.35
        )

    def test_paper_runtime_config_wiring_and_status_badge(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp_paper = Path(td)
            raw_cfg = StrictConfigLoader.read_json(PAPER_CFG_PATH)
            raw_cfg["paths"]["strategies_dir"] = str(STRATEGIES_DIR)
            cfg_copy = tmp_paper / "app_paper.json"
            cfg_copy.write_text(json.dumps(raw_cfg, indent=2), encoding="utf-8")

            rt = MarioGridPaperRuntime.from_app_config(cfg_copy, tmp_paper, configure_logs=False)
            self.assertEqual(len(rt.slots), 1)
            self.assertEqual(rt.slots[0].passport.slot_id, "markov_grid_paper")
            self.assertEqual(rt.slots[0].fsm.healer.max_active_limit_orders_per_side, 5)
            self.assertIsNotNone(rt.slots[0].fsm.executor.placement_cfg)
            assert rt.slots[0].fsm.executor.placement_cfg is not None
            self.assertEqual(rt.slots[0].fsm.executor.placement_cfg.batch_chunk_size, 1)
            self.assertAlmostEqual(rt.slots[0].fsm.executor.placement_cfg.rate_limit_retry_delay_sec, 0.02, places=6)
            self.assertEqual(rt.is_paused, not bool(raw_cfg["app"]["auto_start"]))
            self.assertTrue(rt.catchup_today_signal_on_start)

            snap = rt.get_status_snapshot()
            self.assertEqual(snap.mode_badge, "PAPER HEDGE")
            self.assertTrue(snap.uds_connected)
            html = format_status_snapshot_html(snap)
            self.assertIn("PAPER HEDGE", html)

            self.assertTrue(rt.stop_trading(persist_app_cfg=True))
            self.assertTrue(rt.is_paused)
            self.assertFalse(rt.slots[0].fsm.trading_enabled)
            self.assertTrue(rt.start_trading(persist_app_cfg=True))
            self.assertFalse(rt.is_paused)
            self.assertTrue(rt.slots[0].fsm.trading_enabled)

    async def test_full_ping_pong_cycle_on_live_ticks_with_exact_paper_pnl(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fsm, _, broker, analytics = self._build_paper_stack(Path(td), hedge_mode=False, slippage_pct=0.02)
            self.assertTrue(await fsm.handle_markov_signal(self._sig("LONG", 100.0), []))
            st = fsm.states["SOLUSDT"]["LONG"]
            self.assertEqual(st.lifecycle, PositionLifecycleState.ACTIVE)
            # Вход с 0.02% проскальзыванием (100.00 -> 100.02)
            self.assertAlmostEqual(st.entry_price or 0.0, 100.02, places=4)
            anchor = st.cur_grid_index
            assert anchor is not None

            # 1. Живой тик падает до L[anchor-1] -> виртуальный BUY исполняется, ставится контр-SELL на anchor
            now_ms = int(time.time() * 1000) + 1000
            buy_px = st.levels[anchor - 1].price
            fsm.on_price_tick("SOLUSDT", buy_px)
            fills1 = await broker.on_price_tick("SOLUSDT", buy_px, now_ms)
            self.assertEqual(fills1, 1)
            self.assertEqual(st.cur_grid_index, anchor - 1)
            self.assertEqual(st.levels[anchor].order_side, "SELL")
            self.assertEqual(st.levels[anchor].status, "OPEN")

            # 2. Живой тик отскакивает к anchor -> контр-SELL исполняется с профитом, ставится контр-BUY на anchor-1
            sell_px = st.levels[anchor].price
            fsm.on_price_tick("SOLUSDT", sell_px)
            fills2 = await broker.on_price_tick("SOLUSDT", sell_px, now_ms + 1000)
            self.assertEqual(fills2, 1)
            self.assertEqual(st.cur_grid_index, anchor)
            self.assertEqual(st.levels[anchor - 1].order_side, "BUY")
            self.assertEqual(st.levels[anchor - 1].status, "OPEN")

            # 3. Ралли выше крайнего уровня разгрузки -> пошагово исполняет верхние SELL и закрывает сетку
            edge_idx = st.final_unload_edge_index()
            assert edge_idx is not None
            edge_px = st.levels[edge_idx].price + 0.5
            fsm.on_price_tick("SOLUSDT", edge_px)
            await broker.on_price_tick("SOLUSDT", edge_px, now_ms + 2000)

            self.assertEqual(st.lifecycle, PositionLifecycleState.IDLE)
            self.assertEqual(await broker.fetch_open_orders("SOLUSDT"), [])
            self.assertEqual(await broker.fetch_positions("SOLUSDT"), [])
            self.assertEqual(analytics.state["cycles_total"], 1)
            self.assertGreater(analytics.state["net_pnl_usd"], 0.0)
            if MATPLOTLIB_AVAILABLE:
                png = generate_equity_curve(analytics)
                self.assertIsNotNone(png)
                assert png is not None
                self.assertTrue(png.exists())

    async def test_paper_hedge_mode_and_stop_loss_isolation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fsm, _, broker, analytics = self._build_paper_stack(Path(td), hedge_mode=True, slippage_pct=0.0)
            self.assertTrue(await fsm.handle_markov_signal(self._sig("LONG", 100.0), []))
            self.assertTrue(await fsm.handle_markov_signal(self._sig("SHORT", 100.0), []))
            self.assertEqual(fsm.count_active_grids(), 2)

            st_long = fsm.states["SOLUSDT"]["LONG"]
            st_short = fsm.states["SOLUSDT"]["SHORT"]
            assert st_long.stop_loss_price is not None

            # Пробиваем только SL для LONG -> LONG ликвидируется, SHORT остаётся ACTIVE со своей позой и ордерами
            sl_tick = st_long.stop_loss_price - 0.1
            fsm.on_price_tick("SOLUSDT", sl_tick)
            broker.update_price("SOLUSDT", sl_tick)
            triggered = await fsm.check_stop_losses()
            self.assertEqual(triggered, 1)
            self.assertEqual(st_long.lifecycle, PositionLifecycleState.IDLE)
            self.assertEqual(st_short.lifecycle, PositionLifecycleState.ACTIVE)
            live_pos = await broker.fetch_positions("SOLUSDT")
            assert live_pos is not None
            self.assertEqual(len(live_pos), 1)
            self.assertEqual(live_pos[0]["positionSide"], "SHORT")
            self.assertEqual(analytics.state["exit_reasons"].get("STOP_LOSS"), 1)

    async def test_paper_broker_persistence_and_restart_gap_healing(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fsm1, _, broker1, _ = self._build_paper_stack(root, hedge_mode=False, slippage_pct=0.0)
            await fsm1.handle_markov_signal(self._sig("LONG", 100.0), [])
            st1 = fsm1.states["SOLUSDT"]["LONG"]
            anchor = st1.cur_grid_index
            assert anchor is not None
            buy_px = st1.levels[anchor - 1].price

            # Имитируем офлайн-сработку закупки (FSM не слушал коллбек во время перезагрузки)
            broker1.set_stream_callbacks(None, None)
            fills = await broker1.on_price_tick("SOLUSDT", buy_px, int(time.time() * 1000) + 1000)
            self.assertEqual(fills, 1)
            await broker1.shutdown()

            # Поднимаем новый стек с диска (и PaperBrokerStore, и RuntimeStateStore!)
            fsm2, recon2, broker2, _ = self._build_paper_stack(root, hedge_mode=False, slippage_pct=0.0)
            rebound_px = buy_px + 0.4
            fsm2.on_price_tick("SOLUSDT", rebound_px)
            broker2.update_price("SOLUSDT", rebound_px)
            stats = await recon2.reconcile_all()

            st2 = fsm2.states["SOLUSDT"]["LONG"]
            self.assertEqual(st2.cur_grid_index, anchor - 1)
            expected_placed = 2 if anchor > 5 else 1
            self.assertEqual(stats["healed_orders_placed"], expected_placed)
            self.assertEqual(st2.levels[anchor].order_side, "SELL")
            self.assertEqual(st2.levels[anchor].status, "OPEN")
            if anchor > 5:
                self.assertEqual(st2.levels[0].order_side, "BUY")
                self.assertEqual(st2.levels[0].status, "OPEN")
            self.assertAlmostEqual(st2.levels[anchor].price, st1.levels[anchor].price, places=6)

    async def test_marketable_unload_limit_fills_immediately_without_deadlock(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fsm, _, broker, _ = self._build_paper_stack(Path(td), hedge_mode=False, slippage_pct=0.0)
            await fsm.handle_markov_signal(self._sig("LONG", 100.0), [])
            st = fsm.states["SOLUSDT"]["LONG"]
            # Двигаем цену выше разгрузочного уровня и выставляем SELL ниже рынка -> мгновенное исполнение без дедлока
            broker.update_price("SOLUSDT", 103.0)
            res = await broker.make_order(
                symbol="SOLUSDT",
                qty=0.5,
                side="SELL",
                position_side="LONG",
                order_type="LIMIT",
                price=101.0,
            )
            self.assertTrue(res.success)
            self.assertEqual(res.data["status"], "FILLED")
            self.assertAlmostEqual(float(res.data["avgPrice"]), 103.0, places=4)
            delivered = await broker.flush_pending_events()
            self.assertGreaterEqual(delivered, 0)
            self.assertEqual(st.lifecycle, PositionLifecycleState.ACTIVE)

    async def test_run_forever_starts_tg_before_warmup_completes(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp_paper = Path(td)
            raw_cfg = StrictConfigLoader.read_json(PAPER_CFG_PATH)
            raw_cfg["app"]["auto_start"] = False
            raw_cfg["paths"]["strategies_dir"] = str(STRATEGIES_DIR)
            cfg_copy = tmp_paper / "app_paper.json"
            cfg_copy.write_text(json.dumps(raw_cfg, indent=2), encoding="utf-8")

            rt = MarioGridPaperRuntime.from_app_config(cfg_copy, tmp_paper, configure_logs=False)
            assert rt.tg_receiver is not None
            rt.tg_receiver.token = "123456:TEST_TOKEN"

            tg_started = asyncio.Event()
            release_warmup = asyncio.Event()
            release_ws = asyncio.Event()
            warmup_saw_tg = False

            async def fake_tg_start() -> None:
                tg_started.set()
                await release_ws.wait()

            async def slow_warmup() -> None:
                nonlocal warmup_saw_tg
                await asyncio.wait_for(tg_started.wait(), timeout=2.0)
                warmup_saw_tg = True
                await release_warmup.wait()

            async def fake_stream_or_loop(*args: Any, **kwargs: Any) -> None:
                await release_ws.wait()

            with (
                patch.object(rt.tg_receiver, "start", side_effect=fake_tg_start),
                patch.object(rt.tg_receiver, "stop", new=AsyncMock(return_value=None)),
                patch.object(rt, "warmup_and_reconcile", side_effect=slow_warmup),
                patch.object(rt.price_stream, "run", side_effect=fake_stream_or_loop),
                patch.object(rt, "_game_loop", side_effect=fake_stream_or_loop),
            ):
                run_task = asyncio.create_task(rt.run_forever())
                await asyncio.wait_for(tg_started.wait(), timeout=2.0)
                await asyncio.sleep(0.02)

                # Во время долгого warmup команда start_trading из TG отвечает сразу,
                # но торговля в FSM включается только после завершения прогрева/реконсила.
                self.assertTrue(rt.start_trading(persist_app_cfg=False))
                self.assertFalse(rt.is_paused)
                self.assertFalse(rt.slots[0].fsm.trading_enabled)

                release_warmup.set()
                await asyncio.sleep(0.05)
                self.assertTrue(warmup_saw_tg)
                self.assertTrue(rt.slots[0].fsm.trading_enabled)

                release_ws.set()
                await asyncio.wait_for(run_task, timeout=2.0)

    async def test_same_day_signal_replay_guard_and_analytics_dedup(self) -> None:
        from MarioGridBot.CORE.MARKOV.replay_helper import replay_today_signals_for_slots
        from MarioGridBot.CORE.models import Candle, CycleRecord

        with tempfile.TemporaryDirectory() as td:
            fsm, _, broker, analytics = self._build_paper_stack(Path(td), hedge_mode=True, slippage_pct=0.0)
            now_ms = int(time.time() * 1000)
            day_start_ms = ((now_ms - 1) // 86_400_000) * 86_400_000
            sig_ts_ms = day_start_ms + 14_400_000  # 04:00 UTC текущего дня

            class _FakeMark:
                def __init__(self, sig: MarkovSignalEvent) -> None:
                    self._sig = sig

                def get_last_daily_signal(self, sym: str) -> Any:
                    return self._sig if sym == "SOLUSDT" else None

                def format_scan_summary(self) -> str:
                    return "today: 1 PASS / 0 SKIP"

            class _FakeAgg:
                def __init__(self, bars: list[Candle]) -> None:
                    self._bars = bars

                def get_recent_candles(self, sym: str) -> list[Candle]:
                    return list(self._bars) if sym == "SOLUSDT" else []

                def get_last_close_ts_ms(self, sym: str) -> Any:
                    return self._bars[-1].close_ts_ms if self._bars else None

            sig_today = MarkovSignalEvent("SOLUSDT", "SHORT", sig_ts_ms, 100.0, "BEAR", -0.85, 0.9, 1.0, 2.0, 0.35)
            bar_ok = Candle("SOLUSDT", sig_ts_ms, sig_ts_ms + 14_400_000, 100.0, 103.0, 99.0, 101.0, 100.0)
            slot = dataclasses.make_dataclass(
                "S",
                [("passport", Any), ("fsm", Any), ("analytics", Any), ("markov_engine", Any), ("aggregator", Any)],
            )(fsm.passport, fsm, analytics, _FakeMark(sig_today), _FakeAgg([bar_ok]))

            # 1. Если после 04:00 уже успели пробить 5*ATR SL (100 + 5*2 = 110) -> реплей запрещён
            slot.aggregator = _FakeAgg(
                [Candle("SOLUSDT", sig_ts_ms, sig_ts_ms + 14_400_000, 100.0, 111.0, 99.5, 102.0, 100.0)]
            )
            self.assertEqual(await replay_today_signals_for_slots([slot], is_paused=False, enabled=True), 0)

            # 2. Если свечи не пробивали SL/TP и цена в норме -> сетка открывается догонялкой
            slot.aggregator = _FakeAgg([bar_ok])
            fsm.on_price_tick("SOLUSDT", 100.5)
            broker.update_price("SOLUSDT", 100.5)
            self.assertEqual(await replay_today_signals_for_slots([slot], is_paused=False, enabled=True), 1)
            self.assertEqual(fsm.count_active_grids(), 1)

            # 3. Если цикл сегодня уже закрыт -> повторный реплей в этот же день не открывает дубль
            fsm.states["SOLUSDT"]["SHORT"].reset_to_default(now_ts_ms=sig_ts_ms + 1000)
            rec = CycleRecord(
                cycle_id=f"SOLUSDT_SHORT_{sig_ts_ms + 500}",
                symbol="SOLUSDT",
                side="SHORT",
                opened_ts_ms=sig_ts_ms + 500,
                closed_ts_ms=sig_ts_ms + 1000,
                entry_price=100.5,
                exit_price=99.0,
                allocated_notional_usd=200.0,
                grid_mode="atr_range",
                atr_cap_mode="cap_sl_pct",
                grid_fills_count=1,
                gross_pnl_usd=2.0,
                fees_usd=0.1,
                funding_usd=0.0,
                net_pnl_usd=1.9,
                exit_reason="EDGE_TP",
            )
            analytics.record_completed_cycle(rec, 1001.9)
            self.assertEqual(await replay_today_signals_for_slots([slot], is_paused=False, enabled=True), 0)

    async def test_paper_ping_pong_multi_oscillation_short_and_restart_zero_holes(self) -> None:
        """Сквозной тест SHORT + PERCENT_PRICE(1.05/0.95): после каждого добора, пиллинга и рестарта окно 5+5 без дыр."""
        from MarioGridBot.CORE.GRID.topology_healer import select_active_window_indices
        from MarioGridBot.CORE.capital_profile import compute_state_capital_profile

        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            app_cfg = StrictConfigLoader.read_json(PAPER_CFG_PATH)
            slot_cfg = dict(app_cfg["active_strategies"]["markov_grid_paper"])
            slot_cfg["symbols"] = ["XRPUSDT"]
            passport = StrictConfigLoader.load_strategy_passport(STRATEGIES_DIR / "atr_grid_5x30_curpx_r3d.json", "xrp_slot", slot_cfg)
            specs = SpecManager(
                specs_cfg={
                    "XRPUSDT": {
                        "tick_size": "0.0001", "step_size": "0.1", "min_qty": "0.1",
                        "min_notional_usd": 5.0, "multiplier_up": 1.05, "multiplier_down": 0.95,
                    }
                }
            )
            p_cfg = PaperBrokerConfig(0.0, 0.0002, 0.0005, fill_on_touch=True)
            b_store = PaperBrokerStore(tmp / "broker")
            r_store = RuntimeStateStore(tmp / "rt")
            an = GridAnalyticsManager("xrp_slot", passport.strategy_id, 1000.0, ("XRPUSDT",), JsonCsvAnalyticsStore("xrp_slot", tmp / "an", 300, 30.0), 0.0)
            broker = PaperGridBroker("xrp_slot", p_cfg, specs, b_store, 1e-8)
            fsm = PositionLifecycleFSM(
                passport, broker, specs, r_store,
                GridBuilderFactory.create(passport.grid, GridCapitalSizer(passport.sizing), specs, 0.005),
                GridValidator(specs, 0.005),
                GridTopologyHealer(specs, True, 0.005, 1e-8, max_active_limit_orders_per_side=5),
                an, 1e-8, p_cfg.taker_fee_rate, income_collector=broker, liquidation_retry_delay_sec=0.0,
            )
            broker.set_stream_callbacks(fsm.on_position_update, fsm.on_order_trade_update)
            fsm.set_trading_enabled(True)
            fsm.on_price_tick("XRPUSDT", 0.7438)
            broker.update_price("XRPUSDT", 0.7438)
            sig = MarkovSignalEvent("XRPUSDT", "SHORT", int(time.time() * 1000), 0.7438, "BEAR", -0.85, 0.9, 1.75, 0.0153725, 0.30)
            self.assertTrue(await fsm.handle_markov_signal(sig, []))
            st = fsm.states["XRPUSDT"]["SHORT"]
            anchor = st.cur_grid_index
            assert anchor is not None

            def _assert_zero_window_holes(cur_st: Any, cur_px: float) -> None:
                c_idx = cur_st.cur_grid_index
                assert c_idx is not None
                t_acc, t_unl = select_active_window_indices(cur_st, c_idx, 5, True)
                self.assertEqual([i for i in t_acc if cur_st.levels[i].status != "OPEN"], [])
                self.assertEqual([i for i in t_unl if cur_st.levels[i].status != "OPEN"], [])
                prof = compute_state_capital_profile(cur_st, cur_px)
                self.assertEqual(prof["open_acc_count"], len(t_acc))
                self.assertEqual(prof["open_unload_count"], len(t_unl))

            _assert_zero_window_holes(st, 0.7438)
            now_ms = int(time.time() * 1000) + 1000
            # Шаг 1: добор L[anchor+1] и L[anchor+2] -> окно 5+5 без единой дыры (включая L35!)
            for step, lvl_idx in enumerate((anchor + 1, anchor + 2), start=1):
                px = st.levels[lvl_idx].price
                fsm.on_price_tick("XRPUSDT", px)
                self.assertEqual(await broker.on_price_tick("XRPUSDT", px, now_ms + step * 1000), 1)
                self.assertEqual(st.cur_grid_index, lvl_idx)
                _assert_zero_window_holes(st, px)

            # Шаг 2: откат вниз по разгрузке L[anchor+1], затем L[anchor], затем L[anchor-1] -> после каждого пиллинга ставится контр-SELL
            for step, lvl_idx in enumerate((anchor + 1, anchor, anchor - 1), start=1):
                px = st.levels[lvl_idx].price
                fsm.on_price_tick("XRPUSDT", px)
                self.assertEqual(await broker.on_price_tick("XRPUSDT", px, now_ms + 5000 + step * 1000), 1)
                self.assertEqual(st.cur_grid_index, lvl_idx)
                self.assertEqual(st.peels_count, step)
                _assert_zero_window_holes(st, px)

            # Шаг 3: перезагрузка рантайма и REST-сверка после внешней потери одной лимитки
            broker2 = PaperGridBroker("xrp_slot", p_cfg, specs, b_store, 1e-8)
            dead_oid = st.levels[st.cur_grid_index + 1].order_id
            assert dead_oid is not None
            broker2._open_orders.pop(dead_oid, None)
            fsm2 = PositionLifecycleFSM(
                passport, broker2, specs, r_store,
                GridBuilderFactory.create(passport.grid, GridCapitalSizer(passport.sizing), specs, 0.005),
                GridValidator(specs, 0.005), GridTopologyHealer(specs, True, 0.005, 1e-8, 5),
                an, 1e-8, p_cfg.taker_fee_rate, income_collector=broker2, liquidation_retry_delay_sec=0.0,
            )
            fsm2.set_trading_enabled(True)
            last_px = st.levels[st.cur_grid_index].price
            fsm2.on_price_tick("XRPUSDT", last_px)
            rec2 = ExchangeReconciler(fsm2)
            r_stats = await rec2.reconcile_all()
            self.assertEqual(r_stats["healed_orders_placed"], 1)
            _assert_zero_window_holes(fsm2.states["XRPUSDT"]["SHORT"], last_px)


if __name__ == "__main__":
    unittest.main()
