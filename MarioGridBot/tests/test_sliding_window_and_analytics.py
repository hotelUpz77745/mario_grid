# Path: MarioGridBot/tests/test_sliding_window_and_analytics.py
# Role: Тесты скользящего окна лимиток (5 на сторону), микро-инкрементного билдинга, 20ms retry и аналитики живого PnL сетки

from __future__ import annotations

import asyncio
import dataclasses
import os
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict, List
from unittest.mock import patch

os.environ["MARIOGRID_SILENT"] = "1"

from MarioGridBot.ANALYTICS.formatters import format_active_grids_html, format_analytics_dashboard_html
from MarioGridBot.ANALYTICS.grid_analytics import GridAnalyticsManager
from MarioGridBot.API.BINANCE.order_validator import APIResponse
from MarioGridBot.API.BINANCE.user_data_stream import BinanceUserDataStream
from MarioGridBot.CORE.config_loader import OrderPlacementConfig, StrictConfigLoader, UserDataStreamConfig
from MarioGridBot.CORE.FSM.grid_order_executor import GridOrderExecutor
from MarioGridBot.CORE.FSM.lifecycle_fsm import PositionLifecycleFSM
from MarioGridBot.CORE.GRID.grid_builder import GridBuilderFactory, GridCapitalSizer
from MarioGridBot.CORE.GRID.grid_validator import GridValidator
from MarioGridBot.CORE.GRID.topology_healer import GridTopologyHealer, build_active_grid_brief
from MarioGridBot.CORE.models import GridLevelState, GridPositionState, MarkovSignalEvent, PositionLifecycleState
from MarioGridBot.CORE.spec_manager import SpecManager
from MarioGridBot.STORAGE.analytics_store import JsonCsvAnalyticsStore
from MarioGridBot.STORAGE.runtime_store import RuntimeStateStore
from MarioGridBot.tests.test_fsm_streams_and_reconcile import APP_CFG_PATH, STRATEGIES_DIR, MockBinanceExchange
from MarioGridBot.TG.alert_formatter import format_status_snapshot_html
from MarioGridBot.CORE.events import StatusSnapshot


class TestSlidingWindowPacingAndLiveAnalytics(unittest.IsolatedAsyncioTestCase):
    async def test_sliding_window_keeps_unit_qty_and_steps_to_edge(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            app_cfg = StrictConfigLoader.read_json(APP_CFG_PATH)
            slot_cfg = dict(app_cfg["active_strategies"]["markov_grid_main"])
            slot_cfg["symbols"] = ["SOLUSDT"]
            p_w5 = StrictConfigLoader.load_strategy_passport(
                STRATEGIES_DIR / "atr_grid_5x30_curpx_r3d.json", "win5_slot", slot_cfg
            )
            p_full = dataclasses.replace(
                p_w5, grid=dataclasses.replace(p_w5.grid, max_active_limit_orders_per_side=None)
            )
            specs = SpecManager(
                specs_cfg={"SOLUSDT": {"tick_size": "0.01", "step_size": "0.01", "min_qty": "0.01", "min_notional_usd": 5.0}}
            )

            # 1. Размер одной лимитки (single_level_qty) при окне 5 должен быть 100% идентичен полной сетке
            gb_full = GridBuilderFactory.create(p_full.grid, GridCapitalSizer(p_full.sizing), specs, 0.05)
            gb_w5 = GridBuilderFactory.create(p_w5.grid, GridCapitalSizer(p_w5.sizing), specs, 0.05)
            bp_full = gb_full.build("SOLUSDT", "LONG", 100.0, 2.0, 1000.0, 1.0)
            bp_w5 = gb_w5.build("SOLUSDT", "LONG", 100.0, 2.0, 1000.0, 1.0)
            assert bp_full is not None and bp_w5 is not None
            self.assertEqual(len(bp_w5.levels), len(bp_full.levels))
            self.assertAlmostEqual(bp_w5.single_level_qty, bp_full.single_level_qty, places=8)

            ex = MockBinanceExchange()
            an_store = JsonCsvAnalyticsStore("win5_slot", Path(td) / "analytics", 300, 30.0)
            analytics = GridAnalyticsManager("win5_slot", p_w5.strategy_id, 1000.0, ["SOLUSDT"], an_store, 0.0)
            fsm = PositionLifecycleFSM(
                passport=p_w5,
                broker=ex,
                spec_manager=specs,
                runtime_store=RuntimeStateStore(Path(td) / "rt"),
                grid_builder=gb_w5,
                grid_validator=GridValidator(specs, 0.05),
                topology_healer=GridTopologyHealer(specs, True, 0.05, 1e-8, max_active_limit_orders_per_side=5),
                analytics=analytics,
                qty_zero_epsilon=1e-8,
                taker_fee_rate=0.0005,
                order_placement_cfg=OrderPlacementConfig.instant(),
            )
            fsm.set_trading_enabled(True)
            fsm.on_price_tick("SOLUSDT", 100.0)
            sig = MarkovSignalEvent("SOLUSDT", "LONG", 1_700_000_000_000, 100.0, "BULL", 0.5, 0.85, 1.0, 2.0, 0.35)
            self.assertTrue(await fsm.handle_markov_signal(sig, []))

            st = fsm.states["SOLUSDT"]["LONG"]
            self.assertGreater(len(st.levels), 15)
            open_buys = [o for o in ex.open_orders.values() if o["side"] == "BUY"]
            open_sells = [o for o in ex.open_orders.values() if o["side"] == "SELL"]
            self.assertLessEqual(len(open_buys), 5)
            self.assertEqual(len(open_sells), 5)

            # 2. Шагаем вверх по SELL-лимиткам: окно двигается, дальние BUY за окном отменяются, вплоть до EDGE_TP
            uds = BinanceUserDataStream(
                "t", "https://fapi.binance.com", "wss://fstream.binance.com",
                UserDataStreamConfig(1500.0, 15.0, 30.0, 2.0), ["SOLUSDT"],
                fsm.on_position_update, fsm.on_order_trade_update,
            )
            steps = 0
            while st.lifecycle == PositionLifecycleState.ACTIVE and steps < 30:
                cur = st.cur_grid_index
                assert cur is not None
                next_lvl = st.levels[cur + 1]
                assert next_lvl.order_id is not None
                ev = ex.simulate_limit_fill_payload(next_lvl.order_id, realized_pnl=3.5)
                ex.prices["SOLUSDT"] = next_lvl.price + 0.01
                fsm.on_price_tick("SOLUSDT", next_lvl.price + 0.01)
                await uds.dispatch_raw_event(ev)
                if st.lifecycle == PositionLifecycleState.ACTIVE:
                    buys_cnt = sum(1 for o in ex.open_orders.values() if o["side"] == "BUY")
                    sells_cnt = sum(1 for o in ex.open_orders.values() if o["side"] == "SELL")
                    self.assertLessEqual(buys_cnt, 5)
                    self.assertLessEqual(sells_cnt, 5)
                steps += 1

            self.assertEqual(st.lifecycle, PositionLifecycleState.IDLE)
            self.assertEqual(len(ex.open_orders), 0)

    async def test_gradual_pacing_micro_increment_and_20ms_rate_limit_retry(self) -> None:
        placed_order_prices: List[float] = []
        attempts_by_idx: Dict[int, int] = {}

        class _RateLimitedBroker(MockBinanceExchange):
            async def place_batch_limit_orders(self, order_specs: List[Dict[str, Any]]) -> List[APIResponse]:
                out: List[APIResponse] = []
                for spec in order_specs:
                    px = float(spec["price"])
                    attempts_by_idx[int(px)] = attempts_by_idx.get(int(px), 0) + 1
                    # 3-й шаг по порядку (lvl index=2 -> px=102.0) первый раз ловит -1003 Rate Limit
                    if len(placed_order_prices) == 2 and attempts_by_idx[int(px)] == 1:
                        out.append(APIResponse(success=False, error_code=-1003, error_msg="Too many requests"))
                        continue
                    placed_order_prices.append(px)
                    out.append(await self.make_order(
                        spec["symbol"], spec["qty"], spec["side"], spec["position_side"], "LIMIT", px, spec.get("client_order_id")
                    ))
                return out

        broker = _RateLimitedBroker()
        cfg = OrderPlacementConfig(
            batch_chunk_size=1,
            base_delay_sec=0.010,
            step_increment_sec=0.005,
            max_step_delay_sec=0.030,
            rate_limit_retry_delay_sec=0.020,
            rate_limit_max_retries=2,
        )
        levels = [
            GridLevelState(index=0, price=98.0, role="ACCUMULATE", order_side="BUY", base_qty=1.0, order_qty=1.0),
            GridLevelState(index=1, price=99.0, role="ACCUMULATE", order_side="BUY", base_qty=1.0, order_qty=1.0),
            GridLevelState(index=2, price=100.0, role="ANCHOR", order_side=None, base_qty=1.0, order_qty=0.0),
            GridLevelState(index=3, price=101.0, role="UNLOAD", order_side="SELL", base_qty=1.0, order_qty=1.0),
            GridLevelState(index=4, price=102.0, role="UNLOAD", order_side="SELL", base_qty=1.0, order_qty=1.0),
        ]
        state = GridPositionState(
            symbol="SOLUSDT", side="LONG", lifecycle=PositionLifecycleState.ACTIVE, anchor_index=2, cur_grid_index=2, levels=levels
        )
        executor = GridOrderExecutor(broker, placement_cfg=cfg, max_active_limit_orders_per_side=5)

        sleep_calls: List[float] = []

        async def _fake_sleep(sec: float) -> None:
            sleep_calls.append(round(sec, 6))

        with patch("MarioGridBot.CORE.FSM.grid_order_executor.asyncio.sleep", side_effect=_fake_sleep):
            placed = await executor.place_initial_grid(state)

        self.assertEqual(placed, 4)
        # Центр->края: [101.0, 99.0, 102.0, 98.0]
        self.assertEqual(placed_order_prices, [101.0, 99.0, 102.0, 98.0])
        # Между шагами: 0.010, 0.015 (+ 0.020 rate-limit retry на 3-м шаге), 0.020
        self.assertEqual(sleep_calls, [0.01, 0.015, 0.02, 0.02])

    async def test_live_equity_includes_open_grid_realized_net_and_renders_cards(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            app_cfg = StrictConfigLoader.read_json(APP_CFG_PATH)
            slot_cfg = dict(app_cfg["active_strategies"]["markov_grid_main"])
            slot_cfg["symbols"] = ["SOLUSDT"]
            passport = StrictConfigLoader.load_strategy_passport(
                STRATEGIES_DIR / "atr_grid_5x30_curpx_r3d.json", "pnl_slot", slot_cfg
            )
            specs = SpecManager(
                specs_cfg={"SOLUSDT": {"tick_size": "0.01", "step_size": "0.01", "min_qty": "0.01", "min_notional_usd": 5.0}}
            )
            ex = MockBinanceExchange()
            an_store = JsonCsvAnalyticsStore("pnl_slot", Path(td) / "analytics", 300, 30.0)
            analytics = GridAnalyticsManager("pnl_slot", passport.strategy_id, 1000.0, ["SOLUSDT"], an_store, 0.0)
            fsm = PositionLifecycleFSM(
                passport=passport,
                broker=ex,
                spec_manager=specs,
                runtime_store=RuntimeStateStore(Path(td) / "rt"),
                grid_builder=GridBuilderFactory.create(passport.grid, GridCapitalSizer(passport.sizing), specs, 0.05),
                grid_validator=GridValidator(specs, 0.05),
                topology_healer=GridTopologyHealer(specs, True, 0.05, 1e-8, max_active_limit_orders_per_side=5),
                analytics=analytics,
                qty_zero_epsilon=1e-8,
                taker_fee_rate=0.0005,
                order_placement_cfg=OrderPlacementConfig.instant(),
            )
            fsm.set_trading_enabled(True)
            fsm.on_price_tick("SOLUSDT", 100.0)
            sig = MarkovSignalEvent("SOLUSDT", "LONG", 1_700_000_000_000, 100.0, "BULL", 0.5, 0.85, 1.0, 2.0, 0.35)
            await fsm.handle_markov_signal(sig, [])

            st = fsm.states["SOLUSDT"]["LONG"]
            anchor = st.cur_grid_index
            assert anchor is not None
            uds = BinanceUserDataStream(
                "t", "https://fapi.binance.com", "wss://fstream.binance.com",
                UserDataStreamConfig(1500.0, 15.0, 30.0, 2.0), ["SOLUSDT"],
                fsm.on_position_update, fsm.on_order_trade_update,
            )

            # Исполняем L[anchor+1] (UNLOAD) двумя частями: PARTIALLY_FILLED (+4.0, fee 0.02) + FILLED (+8.0, fee 0.03)
            sell_lvl = st.levels[anchor + 1]
            assert sell_lvl.order_id is not None
            partial_ev = {
                "e": "ORDER_TRADE_UPDATE",
                "E": 1_700_000_005_000,
                "o": {
                    "s": "SOLUSDT", "ps": "LONG", "S": "SELL", "i": sell_lvl.order_id,
                    "c": sell_lvl.client_order_id or "", "X": "PARTIALLY_FILLED", "o": "LIMIT",
                    "p": str(sell_lvl.price), "ap": str(sell_lvl.price),
                    "q": str(sell_lvl.order_qty), "z": str(round(sell_lvl.order_qty * 0.4, 4)),
                    "l": str(round(sell_lvl.order_qty * 0.4, 4)), "rp": "4.0", "n": "0.02", "N": "USDT",
                },
            }
            real_before_partial = st.realized_grid_net_pnl_usd()
            await uds.dispatch_raw_event(partial_ev)
            self.assertAlmostEqual(st.realized_grid_net_pnl_usd(), real_before_partial + 3.98, places=6)
            self.assertEqual(st.grid_fills_count, 0)  # контр-ордер ждёт полного исполнения уровня

            ev = ex.simulate_limit_fill_payload(sell_lvl.order_id, realized_pnl=8.0)
            ev["o"]["n"] = "0.03"
            ex.prices["SOLUSDT"] = sell_lvl.price
            fsm.on_price_tick("SOLUSDT", sell_lvl.price)
            await uds.dispatch_raw_event(ev)

            expected_real_net = st.realized_grid_net_pnl_usd()
            expected_float = st.unrealized_pnl_usd(sell_lvl.price)
            self.assertAlmostEqual(expected_real_net, real_before_partial + 11.95, places=6)
            self.assertAlmostEqual(
                fsm.get_equity_usd(),
                1000.0 + expected_real_net + expected_float - st.entry_fee_usd,
                places=4,
            )
            self.assertAlmostEqual(analytics.state["open_realized_grid_pnl_usd"], round(expected_real_net, 4), places=4)
            self.assertEqual(analytics.state["open_grid_fills_total"], 1)

            dash_html = format_analytics_dashboard_html(analytics.state)
            grids_html = format_active_grids_html(analytics.state)
            brief = build_active_grid_brief(st, sell_lvl.price, 5, True)
            snap_html = format_status_snapshot_html(
                StatusSnapshot(False, True, 0.1, True, "pnl_slot", passport.strategy_id, "atr_range", "cap_sl_pct", True, "risk_parity_grid", 1, fsm.get_equity_usd(), 10, [brief])
            )
            self.assertNotIn("Real закр.:", dash_html)
            self.assertNotIn("Реал акт.:", dash_html)
            self.assertNotIn("Float:", dash_html)
            self.assertIn("Сеткой (Σ профит):", dash_html)
            self.assertIn("Net PnL (Тотал):", dash_html)
            self.assertIn("Тек. просадка (DD):", dash_html)
            self.assertIn("MaxDD:", dash_html)
            self.assertIn("акт: <code>1</code>", dash_html)
            self.assertIn("Сеткой:", grids_html)
            self.assertNotIn("Поза (PnL):", grids_html)
            self.assertNotIn("Реал", grids_html)
            self.assertNotIn("Float", grids_html)
            self.assertIn("Тотал позы:", grids_html)
            self.assertIn("Сеткой=", snap_html)
            self.assertIn("Тотал позы=", snap_html)
            self.assertNotIn("(Реал", snap_html)
            self.assertNotIn("Float", snap_html)
            self.assertIn(f"lim=<code>{brief.open_limits_count}/{brief.target_limits_count}</code>", snap_html)

            # Закрытие по SL переносит PnL в закрытый и обнуляет open_realized_grid_pnl_usd без двойного учёта
            assert st.stop_loss_price is not None
            ex.prices["SOLUSDT"] = st.stop_loss_price - 0.1
            fsm.on_price_tick("SOLUSDT", st.stop_loss_price - 0.1)
            await fsm.check_stop_losses()
            self.assertAlmostEqual(analytics.state["open_realized_grid_pnl_usd"], 0.0, places=6)
            self.assertEqual(analytics.state["open_grid_fills_total"], 0)
            self.assertEqual(analytics.state["open_peels_total"], 0)
            self.assertEqual(analytics.state["peels_total"], 1)
            self.assertEqual(analytics.state["per_coin"]["SOLUSDT"]["peels"], 1)
            self.assertAlmostEqual(fsm.get_equity_usd(), fsm.realized_balance_usd, places=6)

    async def test_peels_count_tracks_ping_pong_unloads_per_position_and_migrates_legacy(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            app_cfg = StrictConfigLoader.read_json(APP_CFG_PATH)
            slot_cfg = dict(app_cfg["active_strategies"]["markov_grid_main"])
            slot_cfg["symbols"] = ["SOLUSDT"]
            passport = StrictConfigLoader.load_strategy_passport(
                STRATEGIES_DIR / "atr_grid_5x30_curpx_r3d.json", "peels_slot", slot_cfg
            )
            specs = SpecManager(
                specs_cfg={"SOLUSDT": {"tick_size": "0.01", "step_size": "0.01", "min_qty": "0.01", "min_notional_usd": 5.0}}
            )
            ex = MockBinanceExchange()
            an_store = JsonCsvAnalyticsStore("peels_slot", Path(td) / "analytics", 300, 30.0)
            analytics = GridAnalyticsManager("peels_slot", passport.strategy_id, 1000.0, ["SOLUSDT"], an_store, 0.0)
            fsm = PositionLifecycleFSM(
                passport=passport,
                broker=ex,
                spec_manager=specs,
                runtime_store=RuntimeStateStore(Path(td) / "rt"),
                grid_builder=GridBuilderFactory.create(passport.grid, GridCapitalSizer(passport.sizing), specs, 0.05),
                grid_validator=GridValidator(specs, 0.05),
                topology_healer=GridTopologyHealer(specs, True, 0.05, 1e-8, max_active_limit_orders_per_side=5),
                analytics=analytics,
                qty_zero_epsilon=1e-8,
                taker_fee_rate=0.0005,
                order_placement_cfg=OrderPlacementConfig.instant(),
            )
            fsm.set_trading_enabled(True)
            fsm.on_price_tick("SOLUSDT", 100.0)
            sig = MarkovSignalEvent("SOLUSDT", "LONG", 1_700_000_000_000, 100.0, "BULL", 0.5, 0.85, 1.0, 2.0, 0.35)
            await fsm.handle_markov_signal(sig, [])

            st = fsm.states["SOLUSDT"]["LONG"]
            anchor = st.cur_grid_index
            assert anchor is not None and anchor >= 1
            uds = BinanceUserDataStream(
                "t", "https://fapi.binance.com", "wss://fstream.binance.com",
                UserDataStreamConfig(1500.0, 15.0, 30.0, 2.0), ["SOLUSDT"],
                fsm.on_position_update, fsm.on_order_trade_update,
            )

            # 1) Добор (ACCUMULATE BUY) НЕ считается пиллингом: peels_count остаётся 0, grid_fills_count == 1
            buy_lvl = st.levels[anchor - 1]
            assert buy_lvl.order_id is not None
            ex.prices["SOLUSDT"] = buy_lvl.price
            fsm.on_price_tick("SOLUSDT", buy_lvl.price)
            await uds.dispatch_raw_event(ex.simulate_limit_fill_payload(buy_lvl.order_id, realized_pnl=0.0))
            self.assertEqual(st.grid_fills_count, 1)
            self.assertEqual(st.peels_count, 0)
            self.assertEqual(analytics.state["open_grid_fills_total"], 1)
            self.assertEqual(analytics.state["open_peels_total"], 0)
            self.assertEqual(analytics.state["active_grids_detail"][0]["peels_count"], 0)
            self.assertEqual(analytics.state["active_grids_detail"][0]["accumulate_fills_count"], 1)

            # 2) Отскок обратно вверх (Ping-Pong UNLOAD на anchor, даже при blended rp=0.0) -> пиллинг = 1!
            unload_lvl = st.levels[anchor]
            assert unload_lvl.order_id is not None
            ex.prices["SOLUSDT"] = unload_lvl.price
            fsm.on_price_tick("SOLUSDT", unload_lvl.price)
            await uds.dispatch_raw_event(ex.simulate_limit_fill_payload(unload_lvl.order_id, realized_pnl=0.0))
            self.assertEqual(st.grid_fills_count, 2)
            self.assertEqual(st.peels_count, 1)

            # 3) Второй Ping-Pong пиллинг на L[anchor + 1] -> пиллинг = 2!
            unload_lvl2 = st.levels[anchor + 1]
            assert unload_lvl2.order_id is not None
            ex.prices["SOLUSDT"] = unload_lvl2.price
            fsm.on_price_tick("SOLUSDT", unload_lvl2.price)
            await uds.dispatch_raw_event(ex.simulate_limit_fill_payload(unload_lvl2.order_id, realized_pnl=5.5))
            self.assertEqual(st.grid_fills_count, 3)
            self.assertEqual(st.peels_count, 2)
            self.assertEqual(analytics.state["open_peels_total"], 2)

            dash_html = format_analytics_dashboard_html(analytics.state)
            grids_html = format_active_grids_html(analytics.state)
            brief = build_active_grid_brief(st, unload_lvl2.price, 5, True)
            self.assertEqual(brief.peels_count, 2)
            self.assertAlmostEqual(brief.open_unload_capital_usd + brief.queued_unload_capital_usd, brief.pos_capital_usd, places=1)
            self.assertAlmostEqual(brief.open_unload_pct + brief.queued_unload_pct, 100.0, places=1)
            self.assertNotIn("Позиции по сторонам", dash_html)
            self.assertNotIn("SOLUSDT", dash_html)
            self.assertIn("fills: <b>2</b>", dash_html)
            self.assertIn("ср. чек:", dash_html)
            self.assertIn("Активных сеток:", dash_html)
            self.assertIn("Ping-Pong: добор: <code>1</code> | fills: <b>2</b>", grids_html)
            self.assertIn("Баланс (План", grids_html)
            self.assertIn("Разгрузка: стакан", grids_html)
            self.assertIn("Добор: стакан", grids_html)
            self.assertIn("Шаг (у цены/ср.):", grids_html)
            self.assertIn("План/шаг:", grids_html)

            # 4) Миграция старого runtime/analytics JSON без полей peels_count/peels_total
            legacy_state_dict = st.to_dict()
            legacy_state_dict.pop("peels_count")
            restored = type(st).from_dict(legacy_state_dict)
            self.assertEqual(restored.peels_count, 0)
            legacy_an = dict(analytics.state)
            legacy_an.pop("peels_total")
            legacy_an.pop("open_peels_total")
            self.assertIn("Ping-Pong:", format_analytics_dashboard_html(legacy_an))

    async def test_open_fees_and_open_funding_display_before_cycle_close_without_double_count(self) -> None:
        """Пока открыты сетки (Циклов: 0), Комиссии и Funding отображаются в дашборде и не дублируются при закрытии."""
        with tempfile.TemporaryDirectory() as td:
            app_cfg = StrictConfigLoader.read_json(APP_CFG_PATH)
            slot_cfg = dict(app_cfg["active_strategies"]["markov_grid_main"])
            slot_cfg["symbols"] = ["SOLUSDT"]
            passport = StrictConfigLoader.load_strategy_passport(
                STRATEGIES_DIR / "atr_grid_5x30_curpx_r3d.json", "open_fee_fund", slot_cfg
            )
            specs = SpecManager(
                specs_cfg={"SOLUSDT": {"tick_size": "0.01", "step_size": "0.01", "min_qty": "0.01", "min_notional_usd": 5.0}}
            )
            ex = MockBinanceExchange()
            an_store = JsonCsvAnalyticsStore("open_fee_fund", Path(td) / "analytics", 300, 30.0)
            analytics = GridAnalyticsManager("open_fee_fund", passport.strategy_id, 1000.0, ["SOLUSDT"], an_store, 0.0)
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
            sig = MarkovSignalEvent("SOLUSDT", "SHORT", 1_700_000_000_000, 100.0, "BEAR", -0.5, 0.85, 1.0, 2.0, 0.35)
            await fsm.handle_markov_signal(sig, [])

            st = fsm.states["SOLUSDT"]["SHORT"]
            self.assertGreater(st.entry_fee_usd, 0.02)
            self.assertTrue(await fsm.update_open_funding_usd("SOLUSDT", "SHORT", 0.42))
            analytics.update_active_grids(fsm.get_active_states(), fsm.last_prices, fsm.get_equity_usd())

            self.assertAlmostEqual(
                fsm.get_equity_usd(),
                1000.0 + st.realized_grid_net_pnl_usd() + st.unrealized_pnl_usd(100.0) - st.entry_fee_usd + 0.42,
                places=5,
            )
            dash = format_analytics_dashboard_html(analytics.state)
            cards = format_active_grids_html(analytics.state)
            self.assertIn("Циклов: <b>0</b>", dash)
            self.assertNotIn("Комиссии: <code>-$0.00</code>", dash)
            self.assertIn("Funding: <code>$+0.42</code>", dash)
            expected_coin_tot = round(st.realized_grid_net_pnl_usd() + st.unrealized_pnl_usd(100.0) - st.entry_fee_usd + 0.42, 2)
            self.assertIn(f"Тотал позы: <b>${expected_coin_tot:+.2f}</b>", cards)

            # Закрытие по STOP_LOSS переносит комиссии и фандинг в closed без двойного учёта
            assert st.stop_loss_price is not None
            ex.prices["SOLUSDT"] = st.stop_loss_price + 0.5
            fsm.on_price_tick("SOLUSDT", st.stop_loss_price + 0.5)
            await fsm.check_stop_losses()
            self.assertEqual(analytics.state["cycles_total"], 1)
            self.assertAlmostEqual(analytics.state["open_entry_fees_usd"], 0.0, places=6)
            self.assertAlmostEqual(analytics.state["open_funding_usd_total"], 0.0, places=6)
            self.assertAlmostEqual(analytics.state["total_funding_usd"], 0.42, places=6)
            self.assertGreater(analytics.state["total_fees_usd"], 0.04)
            self.assertAlmostEqual(fsm.get_equity_usd(), fsm.realized_balance_usd, places=6)


if __name__ == "__main__":
    unittest.main()
