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


if __name__ == "__main__":
    unittest.main()
