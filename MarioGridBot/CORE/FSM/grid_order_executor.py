# Path: MarioGridBot/CORE/FSM/grid_order_executor.py
# Role: Исполнитель лимитных ордеров сетки (batch-выставление с rate limit, применение плана ремонта GridTopologyHealer)

from __future__ import annotations

import time
from typing import Any, Dict, List

from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.GRID.topology_healer import PlannedLimitOrder, TopologyRepairPlan
from MarioGridBot.CORE.models import GridPositionState


class GridOrderExecutor:
    """
    Применяет планы выставления и ремонта лимитных ордеров к биржевому клиенту:
    - назначает читаемые clientOrderId (`MG_<sym>_<L|S>_<idx>_<ts>`);
    - пакетно выставляет лимитки через client.place_batch_limit_orders (с соблюдением rate limit);
    - синхронизирует поля order_id, role, order_side, status в объектах GridLevelState.
    """

    def __init__(self, client: Any):
        self.client = client
        self.logger = UnifiedLogger("GridOrderExecutor")

    @staticmethod
    def build_client_order_id(symbol: str, side: str, level_index: int, seq_ts_ms: int) -> str:
        s_tag = "L" if side == "LONG" else "S"
        sym_clean = symbol.upper().replace("USDT", "")[:10]
        return f"MG_{sym_clean}_{s_tag}_{level_index}_{seq_ts_ms % 10_000_000}"[:36]

    async def place_initial_grid(self, state: GridPositionState) -> int:
        """Выставляет все начальные лимитные ордера сетки (кроме ANCHOR) пачками с соблюдением rate limit."""
        now_ms = int(time.time() * 1000)
        specs: List[Dict[str, Any]] = []
        level_indices: List[int] = []

        for lvl in state.levels:
            if lvl.role == "ANCHOR" or lvl.order_side is None or lvl.order_qty <= 0.0:
                lvl.status = "IDLE"
                lvl.order_id = None
                lvl.client_order_id = None
                continue
            cid = self.build_client_order_id(state.symbol, state.side, lvl.index, now_ms + lvl.index)
            lvl.status = "PLACING"
            lvl.client_order_id = cid
            specs.append(
                {
                    "symbol": state.symbol,
                    "side": lvl.order_side,
                    "position_side": state.side,
                    "qty": lvl.order_qty,
                    "price": lvl.price,
                    "client_order_id": cid,
                }
            )
            level_indices.append(lvl.index)

        if not specs:
            return 0

        results = await self.client.place_batch_limit_orders(specs)
        placed_count = 0
        for idx_pos, lvl_idx in enumerate(level_indices):
            lvl = state.levels[lvl_idx]
            res = results[idx_pos] if idx_pos < len(results) else None
            if res is not None and res.success and isinstance(res.data, dict) and "orderId" in res.data:
                lvl.order_id = int(res.data["orderId"])
                st_str = str(res.data.get("status", "NEW")).upper()
                lvl.status = "FILLED" if st_str == "FILLED" else "OPEN"
                placed_count += 1
            else:
                lvl.order_id = None
                lvl.status = "FAILED"
                err = res.error_msg if res is not None else "NO_RESPONSE"
                self.logger.warning(
                    f"[{state.symbol}][{state.side}] Initial limit L{lvl.index} @ {lvl.price} failed: {err}"
                )

        return placed_count

    async def apply_repair_plan(self, state: GridPositionState, plan: TopologyRepairPlan) -> Dict[str, int]:
        """
        Применяет детерминированный TopologyRepairPlan:
        1. Отменяет дубли, чужие ордера, ордера на ползунке и ордера неверной стороны.
        2. Обновляет ползунок state.cur_grid_index и роли/привязки уже стоящих ордеров.
        3. Довыставляет недостающие лимитки строго на сохранённых ценовых координатах.
        """
        canceled = 0
        if plan.orders_to_cancel:
            res = await self.client.cancel_limit_orders(state.symbol, plan.orders_to_cancel)
            if res.success:
                canceled = len(plan.orders_to_cancel)
            else:
                self.logger.warning(
                    f"[{state.symbol}][{state.side}] Cancel repair errors ({len(plan.orders_to_cancel)} ids): {res.error_msg}"
                )

        # Обновляем ползунок и сбрасываем локальную привязку несовпавших уровней
        state.cur_grid_index = plan.new_cur_grid_index
        for lvl in state.levels:
            lvl.role = state.expected_role_for_index(lvl.index)
            lvl.order_side = state.expected_order_side_for_index(lvl.index)
            if lvl.index == plan.new_cur_grid_index:
                lvl.order_id = None
                lvl.client_order_id = None
                lvl.order_qty = 0.0
                lvl.status = "IDLE"
            elif lvl.index in plan.matched_orders:
                lvl.order_id = plan.matched_orders[lvl.index]
                lvl.status = "OPEN"
            else:
                lvl.order_id = None
                lvl.client_order_id = None
                lvl.status = "IDLE"

        placed = 0
        if plan.orders_to_place:
            now_ms = int(time.time() * 1000)
            specs: List[Dict[str, Any]] = []
            planned_list: List[PlannedLimitOrder] = list(plan.orders_to_place)
            for seq, p_ord in enumerate(planned_list):
                cid = self.build_client_order_id(state.symbol, state.side, p_ord.level_index, now_ms + seq)
                lvl = state.levels[p_ord.level_index]
                lvl.role = p_ord.role
                lvl.order_side = p_ord.order_side
                lvl.order_qty = p_ord.qty
                lvl.client_order_id = cid
                lvl.status = "PLACING"
                specs.append(
                    {
                        "symbol": state.symbol,
                        "side": p_ord.order_side,
                        "position_side": state.side,
                        "qty": p_ord.qty,
                        "price": p_ord.price,
                        "client_order_id": cid,
                    }
                )

            results = await self.client.place_batch_limit_orders(specs)
            for idx_pos, p_ord in enumerate(planned_list):
                lvl = state.levels[p_ord.level_index]
                res = results[idx_pos] if idx_pos < len(results) else None
                if res is not None and res.success and isinstance(res.data, dict) and "orderId" in res.data:
                    lvl.order_id = int(res.data["orderId"])
                    st_str = str(res.data.get("status", "NEW")).upper()
                    lvl.status = "FILLED" if st_str == "FILLED" else "OPEN"
                    placed += 1
                else:
                    lvl.order_id = None
                    lvl.status = "FAILED"
                    err = res.error_msg if res is not None else "NO_RESPONSE"
                    self.logger.warning(
                        f"[{state.symbol}][{state.side}] Heal limit L{p_ord.level_index} "
                        f"{p_ord.order_side} @ {p_ord.price} failed: {err}"
                    )

        return {"canceled": canceled, "placed": placed}
