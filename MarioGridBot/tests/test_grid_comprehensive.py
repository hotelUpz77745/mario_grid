# Path: MarioGridBot/tests/test_grid_comprehensive.py
# Role: Всесторонние тесты движка сетки (1–2% Tail Merging, 25+ пинг-понг циклов, Edge 1–4, WS/Paper router, per-side аналитика)

from __future__ import annotations

import asyncio
import copy
import os
import tempfile
import time
import unittest
from pathlib import Path

os.environ["MARIOGRID_SILENT"] = "1"

from MarioGridBot.ANALYTICS.formatters import format_active_grids_html, format_analytics_dashboard_html
from MarioGridBot.ANALYTICS.grid_analytics import GridAnalyticsManager
from MarioGridBot.API.BINANCE.ws_price_stream import BinanceHotPriceStream
from MarioGridBot.CORE.config_loader import OrderPlacementConfig, StrictConfigLoader, WsPriceStreamConfig
from MarioGridBot.CORE.events import PriceTick, StatusSnapshot
from MarioGridBot.CORE.FSM.lifecycle_fsm import PositionLifecycleFSM
from MarioGridBot.CORE.GRID.grid_builder import GridBuilderFactory, GridCapitalSizer
from MarioGridBot.CORE.GRID.grid_rebuilder import GridRangeRebuilder
from MarioGridBot.CORE.GRID.grid_validator import GridValidator
from MarioGridBot.CORE.GRID.topology_healer import GridTopologyHealer, build_active_grid_brief
from MarioGridBot.CORE.models import GridLevelState, GridPositionState, MarkovSignalEvent, PositionLifecycleState
from MarioGridBot.CORE.spec_manager import SpecManager
from MarioGridBot.STORAGE.analytics_store import JsonCsvAnalyticsStore
from MarioGridBot.STORAGE.runtime_store import RuntimeStateStore
from MarioGridBot.tests.test_fsm_streams_and_reconcile import MockBinanceExchange
from MarioGridBot.TG.alert_formatter import format_status_snapshot_html
from MarioGridBacktest.ENGINE.sim_broker import BacktestSimBroker, SimExecutionConfig
from MarioGridPaper.BROKER.paper_broker import PaperBrokerConfig, PaperGridBroker
from MarioGridPaper.STORAGE.paper_broker_store import PaperBrokerStore
from MarioGridPaper.tick_router import PaperTickRouter

BOT_DIR = Path(__file__).resolve().parent.parent
APP_CFG_PATH = BOT_DIR / "CFG" / "app.json"
STRATEGIES_DIR = BOT_DIR / "CFG" / "strategies"


def _make_specs() -> SpecManager:
    return SpecManager(
        specs_cfg={
            "SOLUSDT": {"tick_size": "0.01", "step_size": "0.01", "min_qty": "0.01", "min_notional_usd": 5.0},
            "ADAUSDT": {"tick_size": "0.0001", "step_size": "1", "min_qty": "1", "min_notional_usd": 5.0},
        }
    )


class TestGridComprehensiveV2(unittest.IsolatedAsyncioTestCase):
    def test_bounded_step_and_tail_merge_long_short_volume_conservation(self) -> None:
        app_cfg = StrictConfigLoader.read_json(APP_CFG_PATH)
        slot_cfg = copy.deepcopy(app_cfg["active_strategies"]["markov_grid_main"])
        slot_cfg["symbols"] = ["SOLUSDT", "ADAUSDT"]
        passport = StrictConfigLoader.load_strategy_passport(
            STRATEGIES_DIR / "atr_grid_5x30_curpx_r3d.json", "t_slot", slot_cfg
        )
        specs = _make_specs()
        builder = GridBuilderFactory.create(passport.grid, GridCapitalSizer(passport.sizing), specs, 0.05)
        validator = GridValidator(specs, 0.05)

        for sym, px, atr in [("SOLUSDT", 100.0, 2.0), ("ADAUSDT", 0.1200, 0.0030)]:
            for side in ("LONG", "SHORT"):
                bp = builder.build(sym, side, px, atr, 1000.0, 1.0)
                assert bp is not None
                res = validator.validate(bp)
                self.assertTrue(res.ok, msg=f"{sym} {side}: {res.errors}")
                self.assertEqual(len(bp.interval_qtys), len(bp.levels) - 1)
                unl_sum = sum(l.order_qty for l in bp.levels if l.role == "UNLOAD")
                self.assertAlmostEqual(unl_sum, bp.initial_entry_qty, places=6)

                # Плотный шаг у текущей цены (в [1.0%, 2.0%] либо мягкое укрупнение при малом $5.25 бюджете)
                a_idx = bp.anchor_index
                unl_edge = bp.levels[a_idx + 1] if side == "LONG" else bp.levels[a_idx - 1]
                near_step_pct = abs(unl_edge.price - bp.levels[a_idx].price) / bp.levels[a_idx].price * 100.0
                self.assertGreaterEqual(near_step_pct, 0.9)
                self.assertLessEqual(near_step_pct, 4.0)

        # На повышенном бюджете (mult=1.75) или умеренном ATR шаг попадает строго в [1.0% .. 2.0%] с Tail Merging!
        dense_bp = builder.build("SOLUSDT", "SHORT", 100.0, 2.0, 1000.0, 1.75)
        assert dense_bp is not None
        dense_step_pct = abs(dense_bp.levels[dense_bp.anchor_index - 1].price - dense_bp.entry_price) / dense_bp.entry_price * 100.0
        self.assertGreaterEqual(dense_step_pct, 1.0)
        self.assertLessEqual(dense_step_pct, 2.1)

        # Проверка Tail Merging именно на глубоком SHORT 30*ATR
        short_bp = builder.build("SOLUSDT", "SHORT", 100.0, 2.0, 1000.0, 1.0)
        assert short_bp is not None
        self.assertGreaterEqual(short_bp.anchor_index, 10)
        self.assertGreaterEqual(dense_bp.anchor_index, 15)
        # Проверка Edge: суммарный UNLOAD объём во всех положениях ползунка совпадает с interval_qtys
        st = GridPositionState(symbol="SOLUSDT", side="SHORT")
        st.apply_opened_grid(
            fill_px=short_bp.entry_price, fill_qty=short_bp.initial_entry_qty,
            allocated_notional_usd=short_bp.allocated_notional_usd, grid_mode=short_bp.grid_mode,
            atr_cap_mode=short_bp.atr_cap_mode, entry_atr=2.0, initial_sl_risk_usd=short_bp.initial_sl_risk_usd,
            lower_price=short_bp.lower_price, upper_price=short_bp.upper_price,
            stop_loss_price=short_bp.stop_loss_price, anchor_index=short_bp.anchor_index,
            single_level_qty=short_bp.single_level_qty, levels=short_bp.levels,
            interval_qtys=short_bp.interval_qtys, entry_fee_usd=0.05, opened_ts_ms=1000,
        )
        for k in range(1, len(st.levels) - 1):
            st.cur_grid_index = k
            expected = sum(st.interval_qty_for_level(i) for i in range(0, k))
            self.assertAlmostEqual(expected, sum(st.interval_qtys[:k]), places=6)

    async def test_25_ping_pong_bounces_with_tail_merged_intervals_zero_drift(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            specs = SpecManager(
                specs_cfg={"SOLUSDT": {"tick_size": "0.01", "step_size": "0.01", "min_qty": "0.01", "min_notional_usd": 5.0}}
            )
            store = PaperBrokerStore(Path(td) / "broker")
            broker = PaperGridBroker("pp25", PaperBrokerConfig(0.0, 0.0002, 0.0005, True), specs, store, 1e-8)
            st = GridPositionState(symbol="SOLUSDT", side="SHORT", lifecycle=PositionLifecycleState.ACTIVE, in_position=True)
            # Глубокий SHORT с Tail-Merged дальним краем 2x = 0.20 на L0..L1 и 1x = 0.10 у рынка L1..L4
            prices = [50.0, 80.0, 99.0, 100.0, 102.0, 104.0]
            iqs = [0.20, 0.10, 0.10, 0.10, 0.10]
            levels = [
                GridLevelState(0, 50.0, "UNLOAD", "BUY", 0.10, 0.20),
                GridLevelState(1, 80.0, "UNLOAD", "BUY", 0.10, 0.10),
                GridLevelState(2, 99.0, "UNLOAD", "BUY", 0.10, 0.10),
                GridLevelState(3, 100.0, "ANCHOR", None, 0.10, 0.0),
                GridLevelState(4, 102.0, "ACCUMULATE", "SELL", 0.10, 0.10),
                GridLevelState(5, 104.0, "ACCUMULATE", "SELL", 0.10, 0.10),
            ]
            st.apply_opened_grid(
                fill_px=100.0, fill_qty=0.40, allocated_notional_usd=60.0, grid_mode="atr_range",
                atr_cap_mode="cap_sl_pct", entry_atr=2.0, initial_sl_risk_usd=10.0,
                lower_price=50.0, upper_price=104.0, stop_loss_price=110.0,
                anchor_index=3, single_level_qty=0.10, levels=levels, interval_qtys=iqs,
                entry_fee_usd=0.02, opened_ts_ms=1_700_000_000_000,
            )
            st.lifecycle = PositionLifecycleState.ACTIVE
            healer = GridTopologyHealer(specs, True, 0.05, 1e-8, max_active_limit_orders_per_side=5)
            cur_px = 100.0
            broker.update_price("SOLUSDT", cur_px)
            await broker.make_order("SOLUSDT", 0.40, "SELL", "SHORT", "MARKET")

            async def _sync_with_healer(px: float) -> None:
                open_orders = await broker.fetch_open_orders("SOLUSDT")
                pos = await broker.fetch_positions("SOLUSDT")
                live_q = pos[0]["positionAmt"] if pos else 0.0
                st.position_qty = abs(float(live_q))
                plan = healer.plan_repair(st, open_orders, px, st.position_qty)
                if plan.orders_to_cancel:
                    await broker.cancel_limit_orders("SOLUSDT", plan.orders_to_cancel)
                for p in plan.orders_to_place:
                    res = await broker.make_order("SOLUSDT", p.qty, p.order_side, "SHORT", "LIMIT", p.price)
                    st.levels[p.level_index].order_id = int(res.data["orderId"])
                    st.levels[p.level_index].order_qty = p.qty
                    st.levels[p.level_index].status = "OPEN"

            await _sync_with_healer(cur_px)
            # 25 циклов туда-сюда (включая заход в Tail-Merged 80.0 и обратный добор 99.0/102.0)
            path = [99.0, 80.0, 99.0, 100.0, 102.0, 100.0] * 5
            for step_i, target_px in enumerate(path):
                fills = await broker.on_price_tick("SOLUSDT", target_px, 1_700_000_001_000 + step_i * 1000)
                if fills > 0:
                    for lvl in st.levels:
                        if lvl.status == "OPEN" and all(int(o["orderId"]) != lvl.order_id for o in await broker.fetch_open_orders("SOLUSDT")):
                            is_unl = st.expected_role_for_index(lvl.index) == "UNLOAD"
                            st.record_level_fill(lvl, lvl.order_qty, lvl.price, is_unload=is_unl, realized_pnl_usd=0.5, fee_amount=0.01)
                            await _sync_with_healer(target_px)
                open_orders = await broker.fetch_open_orders("SOLUSDT")
                unl_sum = sum(float(o["origQty"]) for o in open_orders if o["side"] == "BUY")
                self.assertAlmostEqual(unl_sum, st.position_qty, places=6, msg=f"Drift at step {step_i}")

    def test_edge1_and_edge2_rebuilder_tail_edge_and_cost_basis(self) -> None:
        app_cfg = StrictConfigLoader.read_json(APP_CFG_PATH)
        slot_cfg = copy.deepcopy(app_cfg["active_strategies"]["markov_grid_main"])
        slot_cfg["symbols"] = ["SOLUSDT"]
        passport = StrictConfigLoader.load_strategy_passport(
            STRATEGIES_DIR / "atr_grid_5x30_curpx_r3d.json", "edge_slot", slot_cfg
        )
        specs = _make_specs()
        rebuilder = GridRangeRebuilder(passport.grid, specs, 0.05, 1e-8)

        # Edge 1: малый остаток SHORT (помещается только 1 UNLOAD) обязан встать на TP-край (idx 0), а НЕ у рынка
        st_small = GridPositionState(
            symbol="SOLUSDT", side="SHORT", lifecycle=PositionLifecycleState.ACTIVE,
            in_position=True, entry_price=100.0, avg_entry_price=100.0, position_qty=0.15,
            allocated_notional_usd=200.0, initial_sl_risk_usd=20.0, stop_loss_price=110.0,
            opened_ts_ms=1_000_000, last_rebuild_ts_ms=1_000_000,
        )
        plan1 = rebuilder.plan_rebuild(st_small, 90.0, 2.0, 1_000_000 + 3 * 86_400_000)
        self.assertEqual(plan1.action, "REBUILD")
        unl_lvls = [l for l in plan1.levels if l.role == "UNLOAD"]
        self.assertGreaterEqual(len(unl_lvls), 1)
        self.assertEqual(unl_lvls[0].index, 0)  # TP-край на самой низкой цене (30*ATR)
        self.assertAlmostEqual(sum(l.order_qty for l in unl_lvls), 0.15, places=6)

        # Edge 2: глубокая прибыль SHORT не должна блокировать расчёт rem_notional (по себестоимости avg_entry_price)
        st_prof = GridPositionState(
            symbol="SOLUSDT", side="SHORT", lifecycle=PositionLifecycleState.ACTIVE,
            in_position=True, entry_price=100.0, avg_entry_price=100.0, position_qty=1.50,
            allocated_notional_usd=300.0, initial_sl_risk_usd=30.0, stop_loss_price=110.0,
            opened_ts_ms=1_000_000, last_rebuild_ts_ms=1_000_000,
        )
        plan2 = rebuilder.plan_rebuild(st_prof, 65.0, 1.5, 1_000_000 + 3 * 86_400_000)
        self.assertEqual(plan2.action, "REBUILD")
        acc_lvls = [l for l in plan2.levels if l.role == "ACCUMULATE"]
        self.assertGreater(len(acc_lvls), 0)

    async def test_edge3_and_edge4_broker_cascade_and_healer_failed_gap(self) -> None:
        specs = _make_specs()
        # Edge 3: BacktestSimBroker & PaperGridBroker multi-fill cascade + flush order (pos BEFORE order, live qty)
        for use_paper in (False, True):
            with tempfile.TemporaryDirectory() as td:
                seen_events = []
                if use_paper:
                    b = PaperGridBroker("c", PaperBrokerConfig(0.0, 0.0002, 0.0005, True), specs, PaperBrokerStore(Path(td)), 1e-8)
                else:
                    b = BacktestSimBroker("c", SimExecutionConfig(0.0, 0.0002, 0.0005, True, True, 1e-8), specs)

                async def _on_pos(ev):
                    seen_events.append(("POS", abs(ev.position_amt)))

                async def _on_ord(ev):
                    seen_events.append(("ORD", ev.order_id, ev.price))
                    if ev.price == 98.0:
                        # Немедленно-исполняемый BUY @ 97 при рынке 94
                        await b.make_order("SOLUSDT", 0.50, "BUY", "LONG", "LIMIT", 97.0)

                b.set_stream_callbacks(_on_pos, _on_ord)
                if not use_paper:
                    b.sim_now_ms = 1000
                b.update_price("SOLUSDT", 100.0)
                await b.make_order("SOLUSDT", 1.00, "BUY", "LONG", "MARKET")
                await b.make_order("SOLUSDT", 0.50, "BUY", "LONG", "LIMIT", 98.0)
                await b.make_order("SOLUSDT", 0.50, "BUY", "LONG", "LIMIT", 95.0)
                seen_events.clear()
                fills = await b.on_price_tick("SOLUSDT", 94.0, 2000) if use_paper else await b.process_tick_for_symbol("SOLUSDT", 94.0, 2000)
                self.assertGreaterEqual(fills, 2)
                # Последнее событие POS обязано отражать финальный живой qty = 2.50, без устаревшего отката
                pos_events = [item[1] for item in seen_events if item[0] == "POS"]
                self.assertAlmostEqual(pos_events[-1], 2.50, places=6)

        # Edge 4: GridTopologyHealer._infer_slider_index НЕ прыгает через дыру FAILED при совпадении qty с saved_idx
        healer = GridTopologyHealer(specs, True, 0.05, 1e-8, max_active_limit_orders_per_side=5)
        st_gap = GridPositionState(symbol="SOLUSDT", side="LONG", lifecycle=PositionLifecycleState.ACTIVE, in_position=True)
        lvls = [
            GridLevelState(0, 96.0, "ACCUMULATE", "BUY", 1.0, 1.0, status="FAILED"),
            GridLevelState(1, 98.0, "ACCUMULATE", "BUY", 1.0, 1.0, status="FAILED"),  # не выставлен из-за ошибки
            GridLevelState(2, 100.0, "ANCHOR", None, 1.0, 0.0, status="IDLE"),
            GridLevelState(3, 102.0, "UNLOAD", "SELL", 1.0, 1.0, order_id=901, status="OPEN"),
        ]
        st_gap.apply_opened_grid(
            fill_px=100.0, fill_qty=1.0, allocated_notional_usd=300.0, grid_mode="atr_range",
            atr_cap_mode="cap_sl_pct", entry_atr=2.0, initial_sl_risk_usd=10.0,
            lower_price=96.0, upper_price=102.0, stop_loss_price=92.0,
            anchor_index=2, single_level_qty=1.0, levels=lvls, interval_qtys=[1.0, 1.0, 1.0],
            entry_fee_usd=0.05, opened_ts_ms=1000,
        )
        st_gap.lifecycle = PositionLifecycleState.ACTIVE
        plan_gap = healer.plan_repair(
            st_gap,
            open_orders=[{"orderId": 901, "symbol": "SOLUSDT", "positionSide": "LONG", "side": "SELL", "price": "102.0", "origQty": "1.0", "executedQty": "0"}],
            current_price=97.5,  # цена ушла ниже L1, но объём позы остался ровно 1.0!
            live_position_qty=1.0,
        )
        self.assertEqual(plan_gap.new_cur_grid_index, 2)  # ползунок остался на L2, НЕ прыгнул на L1!

    async def test_ws_dual_stream_raw_tick_router_and_per_side_analytics(self) -> None:
        ws = BinanceHotPriceStream(
            ["SOLUSDT"], "wss://fstream.binance.com", WsPriceStreamConfig(80, 15.0, 1.0, 25.0, 100), kline_intervals=["4h"]
        )
        self.assertIn("/public/stream?streams=", ws.make_public_url(["SOLUSDT"]))
        self.assertIn("/market/stream?streams=", ws.make_market_url(["SOLUSDT"]))
        raw_hits, throttled_hits = [], []

        async def _on_t(t):
            throttled_hits.append(t.price)

        t0 = PriceTick("SOLUSDT", 100.0, 1000)
        t1 = PriceTick("SOLUSDT", 97.5, 1010)
        ws._last_emit_ms["SOLUSDT"] = int(time.monotonic() * 1000)  # эмулируем горячее окно 100ms троттлинга
        self.assertIsNotNone(ws.parse_tick({"stream": "solusdt@trade", "data": {"e": "trade", "s": "SOLUSDT", "p": str(t0.price), "E": t0.event_time_ms}}))
        self.assertIsNotNone(ws.parse_tick({"stream": "solusdt@trade", "data": {"e": "trade", "s": "SOLUSDT", "p": str(t1.price), "E": t1.event_time_ms}}))

        with tempfile.TemporaryDirectory() as td:
            app_cfg = StrictConfigLoader.read_json(APP_CFG_PATH)
            slot_cfg = copy.deepcopy(app_cfg["active_strategies"]["markov_grid_main"])
            slot_cfg["symbols"] = ["SOLUSDT"]
            passport = StrictConfigLoader.load_strategy_passport(STRATEGIES_DIR / "atr_grid_5x30_curpx_r3d.json", "an_slot", slot_cfg)
            specs = _make_specs()
            ex = MockBinanceExchange()
            an_store = JsonCsvAnalyticsStore("an_slot", Path(td) / "an", 300, 30.0)
            analytics = GridAnalyticsManager("an_slot", passport.strategy_id, 1000.0, ["SOLUSDT"], an_store, 0.0)
            fsm = PositionLifecycleFSM(
                passport=passport, broker=ex, spec_manager=specs,
                runtime_store=RuntimeStateStore(Path(td) / "rt"),
                grid_builder=GridBuilderFactory.create(passport.grid, GridCapitalSizer(passport.sizing), specs, 0.05),
                grid_validator=GridValidator(specs, 0.05),
                topology_healer=GridTopologyHealer(specs, True, 0.05, 1e-8, max_active_limit_orders_per_side=5),
                analytics=analytics, qty_zero_epsilon=1e-8, taker_fee_rate=0.0005,
                order_placement_cfg=OrderPlacementConfig.instant(),
            )
            fsm.set_trading_enabled(True)
            fsm.on_price_tick("SOLUSDT", 100.0)
            sig = MarkovSignalEvent("SOLUSDT", "SHORT", 1_700_000_000_000, 100.0, "BEAR", -0.85, 0.9, 1.0, 2.0, 0.35)
            await fsm.handle_markov_signal(sig, [])
            st = fsm.states["SOLUSDT"]["SHORT"]
            # До 1-го фила: entry_fee_usd > 0, "Сеткой" ровно $0.00!
            self.assertGreater(st.entry_fee_usd, 0.0)
            self.assertAlmostEqual(st.realized_grid_net_pnl_usd(), 0.0, places=6)
            self.assertLess(fsm.get_equity_usd(), 1000.0)

            # После 1-го добора с микрокомиссией -0.002: не должно быть '$-0.00' и fills=0!
            st.record_level_fill(st.levels[st.cur_grid_index + 1], 0.1, st.levels[st.cur_grid_index + 1].price, is_unload=False, realized_pnl_usd=0.0, fee_amount=0.002)
            analytics.update_active_grids(fsm.get_active_states(), fsm.last_prices, fsm.get_equity_usd())
            cards_acc = format_active_grids_html(analytics.state)
            self.assertNotIn("$-0.00", cards_acc)
            self.assertIn("Ping-Pong: добор: <code>1</code> | fills: <b>0</b>", cards_acc)
            self.assertNotIn("пиллинг", cards_acc.lower())

            # После 1-го разгрузочного фила: ср. чек ($ и %), разбивка разгр./добор (%) и капитала
            st.record_level_fill(st.levels[st.cur_grid_index - 1], 0.1, st.levels[st.cur_grid_index - 1].price, is_unload=True, realized_pnl_usd=2.50, fee_amount=0.02)
            analytics.update_active_grids(fsm.get_active_states(), fsm.last_prices, fsm.get_equity_usd())
            d = analytics.state["active_grids_detail"][0]
            self.assertGreater(d["avg_peel_usd"], 0.0)
            self.assertGreater(d["avg_peel_pct"], 0.5)
            self.assertGreater(d["pos_capital_usd"], 0.0)
            self.assertAlmostEqual(d["open_unload_capital_usd"] + d["queued_unload_capital_usd"], d["pos_capital_usd"], places=1)
            self.assertGreater(d["queued_unload_capital_usd"], 0.0)
            self.assertAlmostEqual(d["open_unload_pct"] + d["queued_unload_pct"], 100.0, places=1)
            self.assertGreater(d["open_acc_capital_usd"], 0.0)
            self.assertAlmostEqual(d["open_acc_pct"] + d["queued_acc_pct"], 100.0, places=1)
            self.assertGreater(d["cur_unload_pct"], 50.0)
            self.assertGreater(d["plan_unload_pct"], 50.0)
            self.assertGreater(d["near_step_pct"], 0.5)
            self.assertGreater(d["near_step_pnl_usd"], 0.0)
            self.assertGreater(d["avg_step_pct"], 0.5)
            self.assertGreater(d["planned_step_pnl_usd"], 0.0)
            dash = format_analytics_dashboard_html(analytics.state)
            cards = format_active_grids_html(analytics.state)
            brief = build_active_grid_brief(st, 99.0, 5, True)
            snap = format_status_snapshot_html(
                StatusSnapshot(False, True, 0.1, True, "an_slot", passport.strategy_id, "atr_range", "cap_sl_pct", True, "risk_parity_grid", 1, fsm.get_equity_usd(), 10, [brief])
            )
            self.assertIn("ср. чек:", dash)
            self.assertNotIn("Позиции по сторонам", dash)
            self.assertNotIn("SOLUSDT", dash)
            self.assertIn("Баланс (План", cards)
            self.assertNotIn("| план", cards)
            self.assertIn("Разгрузка: стакан", cards)
            self.assertIn("Добор: стакан", cards)
            self.assertIn("Шаг (у цены/ср.):", cards)
            self.assertIn("План/шаг:", cards)
            self.assertIn("SOLUSDT", snap)
            self.assertIn("Сеткой=", snap)
            self.assertNotIn("Добор <code>$", snap)

            # Быстрая проверка PaperTickRouter on_raw_tick -> non-blocking crossed queue
            slot_stub = type("Slot", (), {"passport": passport, "fsm": fsm, "broker": type("B", (), {"has_crossed_order": lambda s, sy, p: True})()})()
            router = PaperTickRouter([slot_stub])
            router.worker_running = True
            router.on_raw_tick(PriceTick("SOLUSDT", 98.5, 5000))
            self.assertFalse(router._crossed_queue.empty())

    def test_ping_pong_positive_profit_split_when_exchange_realized_is_negative_and_migration(self) -> None:
        """Кейс SHORT с доборами: биржевой rp < 0 (против низкой Avg), но Ping-Pong профит > 0 и мигрирует из legacy."""
        from MarioGridBot.ANALYTICS.formatters import format_active_grids_html, format_analytics_dashboard_html
        from MarioGridBot.ANALYTICS.grid_analytics import GridAnalyticsManager
        from MarioGridBot.CORE.models import GridLevelState, GridPositionState, PositionLifecycleState
        from MarioGridBot.STORAGE.analytics_store import JsonCsvAnalyticsStore

        levels = [
            GridLevelState(0, 0.04300, "UNLOAD", "BUY", 254.0, 254.0),
            GridLevelState(1, 0.04493, "ANCHOR", None, 254.0, 0.0),
            GridLevelState(2, 0.04561, "ACCUMULATE", "SELL", 254.0, 254.0),
            GridLevelState(3, 0.04629, "ACCUMULATE", "SELL", 254.0, 254.0),
        ]
        st = GridPositionState(
            symbol="DOGEUSDT", side="SHORT", lifecycle=PositionLifecycleState.ACTIVE,
            in_position=True, entry_price=0.04493, avg_entry_price=0.04513, position_qty=7620.0,
            lower_price=0.04300, upper_price=0.04629, stop_loss_price=0.05041,
            anchor_index=1, cur_grid_index=1, single_level_qty=254.0, levels=levels, entry_fee_usd=0.15,
        )
        # Добор на L2 -> L3, затем пиллинг L3 -> L2 с отрицательным биржевым rp=-0.29 (выше средней Avg=0.04513)
        st.record_level_fill(levels[2], 254.0, 0.04561, is_unload=False, realized_pnl_usd=0.0, fee_amount=0.0024)
        st.record_level_fill(levels[3], 254.0, 0.04629, is_unload=False, realized_pnl_usd=0.0, fee_amount=0.0024)
        st.record_level_fill(levels[2], 254.0, 0.04561, is_unload=True, realized_pnl_usd=-0.29, fee_amount=0.0024)

        self.assertLess(st.realized_grid_net_pnl_usd(), -0.25)
        self.assertGreater(st.peel_realized_net_usd, 0.16)
        self.assertGreater(st.avg_peel_usd(), 0.16)
        self.assertGreater(st.avg_peel_pct(), 1.4)

        with tempfile.TemporaryDirectory() as td:
            an = GridAnalyticsManager("s", "strat", 1000.0, ["DOGEUSDT"], JsonCsvAnalyticsStore("s", Path(td), 300, 30.0), 0.0)
            eq = 1000.0 + st.realized_grid_net_pnl_usd() + st.unrealized_pnl_usd(0.04553) - st.entry_fee_usd
            an.update_active_grids([st], {"DOGEUSDT": 0.04553}, eq)
            cards = format_active_grids_html(an.state)
            dash = format_analytics_dashboard_html(an.state)
            self.assertIn("Сеткой: <b>$+", cards)
            self.assertNotIn("Поза (PnL):", cards)
            self.assertNotIn("Реал", cards)
            self.assertNotIn("Float", cards)
            self.assertIn("Тотал позы: <b>$-", cards)
            self.assertIn("Сеткой (Σ профит): <b>$+", dash)
            self.assertIn("Net PnL (Тотал):", dash)
            self.assertIn("Тек. просадка (DD):", dash)
            self.assertNotIn("Real закр.:", dash)
            self.assertNotIn("Реал акт.:", dash)
            self.assertNotIn("Float:", dash)

        # Проверка легаси-миграции уже работающей на сервере позиции без поля ping_pong_pnl_v2
        raw_legacy = st.to_dict()
        raw_legacy.pop("ping_pong_pnl_v2", None)
        raw_legacy["peel_realized_net_usd"] = -0.2972
        restored = GridPositionState.from_dict(raw_legacy)
        self.assertGreater(restored.peel_realized_net_usd, 0.15)


if __name__ == "__main__":
    unittest.main()
