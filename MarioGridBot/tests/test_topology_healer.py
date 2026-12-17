# Path: MarioGridBot/tests/test_topology_healer.py
# Role: Тесты инвариантов Ping-Pong сетки (GridTopologyHealer): сдвиг ползунка, лечение дыр после рестарта, дубли, неверные стороны

from __future__ import annotations

import os
import unittest

os.environ["MARIOGRID_SILENT"] = "1"

from MarioGridBot.CORE.GRID.topology_healer import GridTopologyHealer
from MarioGridBot.CORE.models import GridLevelState, GridPositionState, PositionLifecycleState, SideType
from MarioGridBot.CORE.spec_manager import SpecManager


def _make_active_grid_state(side: SideType = "LONG") -> GridPositionState:
    # Уровни: L0=97, L1=98, L2=99, L3=100 (anchor), L4=101, L5=102; unit_qty = 1.0
    prices = [97.0, 98.0, 99.0, 100.0, 101.0, 102.0]
    anchor = 3
    levels = []
    for idx, px in enumerate(prices):
        if idx == anchor:
            role, oside = "ANCHOR", None
        elif side == "LONG":
            role = "ACCUMULATE" if idx < anchor else "UNLOAD"
            oside = "BUY" if idx < anchor else "SELL"
        else:
            role = "UNLOAD" if idx < anchor else "ACCUMULATE"
            oside = "BUY" if idx < anchor else "SELL"
        levels.append(
            GridLevelState(
                index=idx,
                price=px,
                role=role,  # type: ignore[arg-type]
                order_side=oside,  # type: ignore[arg-type]
                base_qty=1.0,
                order_qty=0.0 if role == "ANCHOR" else 1.0,
                order_id=(1000 + idx) if role != "ANCHOR" else None,
                status="IDLE" if role == "ANCHOR" else "OPEN",
            )
        )
    return GridPositionState(
        symbol="SOLUSDT",
        side=side,
        lifecycle=PositionLifecycleState.ACTIVE,
        in_position=True,
        entry_price=100.0,
        avg_entry_price=100.0,
        position_qty=2.0 if side == "LONG" else 3.0,
        lower_price=97.0,
        upper_price=102.0,
        stop_loss_price=96.0 if side == "LONG" else 103.0,
        anchor_index=anchor,
        cur_grid_index=anchor,
        single_level_qty=1.0,
        levels=levels,
    )


class TestGridTopologyHealer(unittest.TestCase):
    def setUp(self) -> None:
        self.specs = SpecManager(
            specs_cfg={
                "SOLUSDT": {"tick_size": "0.01", "step_size": "0.01", "min_qty": "0.01", "min_notional_usd": 5.0}
            }
        )
        self.healer = GridTopologyHealer(
            spec_manager=self.specs,
            rebuy_on_unload_fill=True,
            min_notional_safety_ratio=0.05,
            qty_zero_epsilon=1e-8,
        )

    def test_stream_buy_fill_shifts_slider_and_places_single_counter_sell(self) -> None:
        state = _make_active_grid_state("LONG")
        # L2 (99.0) только что исполнился: на бирже остались L0, L1 (BUY) и L4, L5 (SELL); pos_qty стал 3.0
        open_orders = [
            {"symbol": "SOLUSDT", "positionSide": "LONG", "orderId": 1000, "side": "BUY", "price": "97.0", "origQty": "1.0", "executedQty": "0.0"},
            {"symbol": "SOLUSDT", "positionSide": "LONG", "orderId": 1001, "side": "BUY", "price": "98.0", "origQty": "1.0", "executedQty": "0.0"},
            {"symbol": "SOLUSDT", "positionSide": "LONG", "orderId": 1004, "side": "SELL", "price": "101.0", "origQty": "1.0", "executedQty": "0.0"},
            {"symbol": "SOLUSDT", "positionSide": "LONG", "orderId": 1005, "side": "SELL", "price": "102.0", "origQty": "1.0", "executedQty": "0.0"},
        ]
        plan = self.healer.plan_repair(
            state=state, open_orders=open_orders, current_price=99.05, live_position_qty=3.0, filled_level_index=2
        )
        self.assertEqual(plan.new_cur_grid_index, 2)
        self.assertEqual(plan.orders_to_cancel, [])
        self.assertEqual(len(plan.orders_to_place), 1)
        self.assertEqual(plan.orders_to_place[0].level_index, 3)
        self.assertEqual(plan.orders_to_place[0].price, 100.0)
        self.assertEqual(plan.orders_to_place[0].order_side, "SELL")
        self.assertEqual(plan.orders_to_place[0].qty, 1.0)

    def test_restart_offline_buy_fill_recovers_slider_and_heals_missing_unload_hole(self) -> None:
        """Кейс из ТЗ: бот был выключен, L2 закупился (pos=3.0), на L3 дыра, цена отскочила к 99.8."""
        state = _make_active_grid_state("LONG")
        open_orders = [
            {"symbol": "SOLUSDT", "positionSide": "LONG", "orderId": 1000, "side": "BUY", "price": "97.0", "origQty": "1.0", "executedQty": "0.0"},
            {"symbol": "SOLUSDT", "positionSide": "LONG", "orderId": 1001, "side": "BUY", "price": "98.0", "origQty": "1.0", "executedQty": "0.0"},
            {"symbol": "SOLUSDT", "positionSide": "LONG", "orderId": 1004, "side": "SELL", "price": "101.0", "origQty": "1.0", "executedQty": "0.0"},
            {"symbol": "SOLUSDT", "positionSide": "LONG", "orderId": 1005, "side": "SELL", "price": "102.0", "origQty": "1.0", "executedQty": "0.0"},
        ]
        plan = self.healer.plan_repair(
            state=state, open_orders=open_orders, current_price=99.8, live_position_qty=3.0, filled_level_index=None
        )
        self.assertEqual(plan.new_cur_grid_index, 2)
        self.assertEqual(len(plan.orders_to_place), 1)
        self.assertEqual(plan.orders_to_place[0].level_index, 3)
        self.assertEqual(plan.orders_to_place[0].order_side, "SELL")
        self.assertEqual(plan.orders_to_place[0].price, 100.0)

    def test_duplicate_orders_on_same_price_and_wrong_side_are_canceled(self) -> None:
        state = _make_active_grid_state("LONG")
        # Дубль на L4 (101.0), неверная сторона BUY на L5 (102.0) и лишний ордер на ползунке L3 (100.0)
        open_orders = [
            {"symbol": "SOLUSDT", "positionSide": "LONG", "orderId": 1000, "side": "BUY", "price": "97.0", "origQty": "1.0", "executedQty": "0.0"},
            {"symbol": "SOLUSDT", "positionSide": "LONG", "orderId": 1001, "side": "BUY", "price": "98.0", "origQty": "1.0", "executedQty": "0.0"},
            {"symbol": "SOLUSDT", "positionSide": "LONG", "orderId": 1002, "side": "BUY", "price": "99.0", "origQty": "1.0", "executedQty": "0.0"},
            {"symbol": "SOLUSDT", "positionSide": "LONG", "orderId": 9993, "side": "BUY", "price": "100.0", "origQty": "1.0", "executedQty": "0.0"},
            {"symbol": "SOLUSDT", "positionSide": "LONG", "orderId": 1004, "side": "SELL", "price": "101.0", "origQty": "1.0", "executedQty": "0.0"},
            {"symbol": "SOLUSDT", "positionSide": "LONG", "orderId": 8884, "side": "SELL", "price": "101.0", "origQty": "1.0", "executedQty": "0.0"},
            {"symbol": "SOLUSDT", "positionSide": "LONG", "orderId": 7775, "side": "BUY", "price": "102.0", "origQty": "1.0", "executedQty": "0.0"},
        ]
        plan = self.healer.plan_repair(
            state=state, open_orders=open_orders, current_price=100.0, live_position_qty=2.0, filled_level_index=3
        )
        self.assertIn(9993, plan.orders_to_cancel)
        self.assertIn(8884, plan.orders_to_cancel)
        self.assertIn(7775, plan.orders_to_cancel)
        self.assertEqual(plan.matched_orders[4], 1004)
        self.assertEqual([o.level_index for o in plan.orders_to_place], [5])
        self.assertEqual(plan.orders_to_place[0].order_side, "SELL")

    def test_short_grid_mirror_repair(self) -> None:
        state = _make_active_grid_state("SHORT")
        # Для SHORT: L0..L2 BUY (UNLOAD), L3=anchor, L4..L5 SELL (ACCUMULATE).
        # Допустим L4 (101.0 SELL) исполнился -> pos_qty вырос с 3.0 до 4.0 -> на L3 (100.0) нужен BUY (UNLOAD)
        open_orders = [
            {"symbol": "SOLUSDT", "positionSide": "SHORT", "orderId": 1000, "side": "BUY", "price": "97.0", "origQty": "1.0", "executedQty": "0.0"},
            {"symbol": "SOLUSDT", "positionSide": "SHORT", "orderId": 1001, "side": "BUY", "price": "98.0", "origQty": "1.0", "executedQty": "0.0"},
            {"symbol": "SOLUSDT", "positionSide": "SHORT", "orderId": 1002, "side": "BUY", "price": "99.0", "origQty": "1.0", "executedQty": "0.0"},
            {"symbol": "SOLUSDT", "positionSide": "SHORT", "orderId": 1005, "side": "SELL", "price": "102.0", "origQty": "1.0", "executedQty": "0.0"},
        ]
        plan = self.healer.plan_repair(
            state=state, open_orders=open_orders, current_price=100.8, live_position_qty=4.0, filled_level_index=None
        )
        self.assertEqual(plan.new_cur_grid_index, 4)
        self.assertEqual(len(plan.orders_to_place), 1)
        self.assertEqual(plan.orders_to_place[0].level_index, 3)
        self.assertEqual(plan.orders_to_place[0].order_side, "BUY")
        self.assertEqual(plan.orders_to_place[0].price, 100.0)

    def test_sliding_window_cancels_out_of_window_orders_and_sorts_center_out(self) -> None:
        prices = [90.0 + i for i in range(21)]
        anchor = 5
        levels = []
        for idx, px in enumerate(prices):
            if idx == anchor:
                role, oside = "ANCHOR", None
            elif idx < anchor:
                role, oside = "ACCUMULATE", "BUY"
            else:
                role, oside = "UNLOAD", "SELL"
            levels.append(
                GridLevelState(
                    index=idx, price=px, role=role, order_side=oside, base_qty=1.0, order_qty=0.0 if idx == anchor else 1.0, status="IDLE"
                )  # type: ignore[arg-type]
            )
        state = GridPositionState(
            symbol="SOLUSDT",
            side="LONG",
            lifecycle=PositionLifecycleState.ACTIVE,
            in_position=True,
            entry_price=95.0,
            avg_entry_price=95.0,
            position_qty=12.0,
            lower_price=90.0,
            upper_price=110.0,
            stop_loss_price=88.0,
            anchor_index=anchor,
            cur_grid_index=anchor,
            single_level_qty=1.0,
            levels=levels,
        )
        healer_w5 = GridTopologyHealer(
            self.specs, True, 0.05, 1e-8, max_active_limit_orders_per_side=5
        )
        # Ползунок сдвинулся на L8: на бирже висит лишний дальний L2 (BUY, вышел за окно 3..7) и нет части окна
        open_orders = [
            {"symbol": "SOLUSDT", "positionSide": "LONG", "orderId": 2002, "side": "BUY", "price": "92.0", "origQty": "1.0", "executedQty": "0.0"},
            {"symbol": "SOLUSDT", "positionSide": "LONG", "orderId": 2006, "side": "BUY", "price": "96.0", "origQty": "1.0", "executedQty": "0.0"},
            {"symbol": "SOLUSDT", "positionSide": "LONG", "orderId": 2007, "side": "BUY", "price": "97.0", "origQty": "1.0", "executedQty": "0.0"},
            {"symbol": "SOLUSDT", "positionSide": "LONG", "orderId": 2009, "side": "SELL", "price": "99.0", "origQty": "1.0", "executedQty": "0.0"},
        ]
        plan = healer_w5.plan_repair(state, open_orders, current_price=98.1, live_position_qty=12.0, filled_level_index=8)
        self.assertEqual(plan.new_cur_grid_index, 8)
        self.assertEqual(plan.orders_to_cancel, [2002])  # L2 вышел за окно 5 от 8 -> снят (Вариант А)
        placed_idxs = [o.level_index for o in plan.orders_to_place]
        # В окне должны появиться UNLOAD [10,11,12,13] и ACCUMULATE [5,4,3], причём ближайшие к L8 идут первыми
        self.assertEqual(set(placed_idxs), {3, 4, 5, 10, 11, 12, 13})
        self.assertEqual(placed_idxs[0], 10)  # дист 2 от 8 -> первый
        self.assertTrue(all(o.qty == 1.0 for o in plan.orders_to_place))

    def test_short_tight_percent_price_places_deep_sell_and_records_invalid_skip(self) -> None:
        """Регрессия XRPUSDT: SELL выше +5% при multiplier_up=1.05 разрешён и не оставляет дыру в окне Добора."""
        xrp_specs = SpecManager(
            specs_cfg={
                "XRPUSDT": {
                    "tick_size": "0.0001", "step_size": "0.1", "min_qty": "0.1",
                    "min_notional_usd": 5.0, "multiplier_up": 1.05, "multiplier_down": 0.95,
                }
            }
        )
        healer = GridTopologyHealer(xrp_specs, True, 0.005, 1e-8, max_active_limit_orders_per_side=5)
        # 36 уровней (0..35), anchor=29 -> после добора на L30 (0.7547) L35 (0.8096 > 0.7547*1.05) обязан поставиться!
        levels = []
        for i in range(36):
            px = round(0.3719 + i * 0.0125, 4)
            if i == 30:
                px = 0.7547
            elif i > 30:
                px = round(0.7547 + (i - 30) * 0.011, 4)  # L35 = 0.8097 (> 0.7547 * 1.05 = 0.7924)
            role = "ANCHOR" if i == 29 else ("UNLOAD" if i < 29 else "ACCUMULATE")
            oside = None if i == 29 else ("BUY" if i < 29 else "SELL")
            levels.append(GridLevelState(i, px, role, oside, 18.0, 0.0 if role == "ANCHOR" else 18.0))  # type: ignore[arg-type]
        st = GridPositionState(
            symbol="XRPUSDT", side="SHORT", lifecycle=PositionLifecycleState.ACTIVE, in_position=True,
            entry_price=0.7422, avg_entry_price=0.7425, position_qty=30.0 * 18.0,
            lower_price=levels[0].price, upper_price=levels[-1].price, stop_loss_price=0.8206,
            anchor_index=29, cur_grid_index=29, single_level_qty=18.0, levels=levels,
        )
        open_orders = [
            {"symbol": "XRPUSDT", "positionSide": "SHORT", "orderId": 100 + i, "side": levels[i].order_side,
             "price": str(levels[i].price), "origQty": "18.0", "executedQty": "0.0"}
            for i in (24, 25, 26, 27, 28, 31, 32, 33, 34)
        ]
        plan = healer.plan_repair(st, open_orders, current_price=0.7547, live_position_qty=30.0 * 18.0, filled_level_index=30)
        self.assertEqual(plan.new_cur_grid_index, 30)
        self.assertEqual(plan.orders_to_cancel, [124])  # L24 ушёл за окно 25..29
        placed_idxs = {o.level_index for o in plan.orders_to_place}
        self.assertEqual(placed_idxs, {29, 35})  # L29 UNLOAD BUY + L35 ACCUMULATE SELL без дыры!
        self.assertEqual(plan.skipped_levels, [])

        # Обратный пример: цена ниже SL (0.78 < 0.8206), но выше пропущенного ACCUMULATE L30 (0.7547) -> NON_PASSIVE в skipped_levels
        st.cur_grid_index = 29
        st.levels[30].price = 0.7547
        plan_bad = healer.plan_repair(st, [], current_price=0.78, live_position_qty=29.0 * 18.0, filled_level_index=None)
        self.assertTrue(any(idx == 30 and "NON_PASSIVE" in why for idx, _, why in plan_bad.skipped_levels))

        # И для UNLOAD SELL на LONG: SELL ниже cur * multiplier_down (90 < 100 * 0.95) ловится как PERCENT_PRICE
        st_l = _make_active_grid_state("LONG")
        st_l.levels[4].price = 90.0
        st_l.levels[4].status = "IDLE"
        st_l.levels[4].order_id = None
        healer_pct = GridTopologyHealer(xrp_specs, True, 0.005, 1e-8)
        xrp_specs.upsert_spec("SOLUSDT", "0.01", "0.01", "0.01", 5.0, multiplier_up=1.05, multiplier_down=0.95)
        open_l = [
            {"symbol": "SOLUSDT", "positionSide": "LONG", "orderId": 1000 + i, "side": st_l.levels[i].order_side,
             "price": str(st_l.levels[i].price), "origQty": "1.0", "executedQty": "0.0"}
            for i in (0, 1, 2, 5)
        ]
        plan_pct = healer_pct.plan_repair(st_l, open_l, current_price=100.0, live_position_qty=2.0, filled_level_index=3)
        self.assertTrue(any(idx == 4 and "PERCENT_PRICE" in why for idx, _, why in plan_pct.skipped_levels))


if __name__ == "__main__":
    unittest.main()
