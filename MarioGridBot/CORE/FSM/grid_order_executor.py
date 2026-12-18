# Path: MarioGridBot/CORE/FSM/grid_order_executor.py
# Role: Исполнитель лимитных ордеров сетки поверх ExchangeBrokerPort (окно лимиток, микро-паузы при билде, 20ms rate-limit retry)

from __future__ import annotations

import asyncio
import time
from typing import Any, Callable, Dict, List, Optional

from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.config_loader import OrderPlacementConfig
from MarioGridBot.CORE.GRID.topology_healer import (
    PlannedLimitOrder,
    TopologyRepairPlan,
    build_center_out_order_indices,
)
from MarioGridBot.CORE.models import GridPositionState
from MarioGridBot.CORE.ports import ExchangeBrokerPort

_RATE_LIMIT_CODES = frozenset({-1003, -1015, 429})


class GridOrderExecutor:
    """
    Применяет планы выставления и ремонта лимитных ордеров к бирже через ExchangeBrokerPort:
    - выставляет строго целевое окно лимиток от центра к краям без пересчёта размера уровня;
    - при постепенном билде выдерживает паузы с микро-инкрементом на каждый шаг;
    - при rate-limit ошибке делает быстрый ретрай (20 мс) до перехода проблемных уровней на failsafe.
    """

    def __init__(
        self,
        broker: ExchangeBrokerPort,
        clock_ms: Optional[Callable[[], int]] = None,
        placement_cfg: Optional[OrderPlacementConfig] = None,
        max_active_limit_orders_per_side: Optional[int] = None,
        rebuy_on_unload_fill: bool = True,
    ):
        self.broker = broker
        self._clock_ms = clock_ms or (lambda: int(time.time() * 1000))
        self.placement_cfg = placement_cfg
        self.max_active_limit_orders_per_side = (
            max(1, int(max_active_limit_orders_per_side))
            if max_active_limit_orders_per_side is not None
            else None
        )
        self.rebuy_on_unload_fill = bool(rebuy_on_unload_fill)
        self.logger = UnifiedLogger("GridOrderExecutor")

    @staticmethod
    def build_client_order_id(symbol: str, side: str, level_index: int, seq_ts_ms: int) -> str:
        s_tag = "L" if side == "LONG" else "S"
        sym_clean = symbol.upper().replace("USDT", "")[:10]
        return f"MG_{sym_clean}_{s_tag}_{level_index}_{seq_ts_ms % 10_000_000}"[:36]

    @staticmethod
    def _is_rate_limit_error(res: Any) -> bool:
        if res is None or getattr(res, "success", False):
            return False
        code = getattr(res, "error_code", None)
        if code in _RATE_LIMIT_CODES:
            return True
        msg = str(getattr(res, "error_msg", "") or "").lower()
        return ("too many" in msg) or ("rate limit" in msg) or ("429" in msg)

    async def _execute_chunk_with_retry(self, chunk: List[Dict[str, Any]]) -> List[Any]:
        cfg = self.placement_cfg
        res_list = list(await self.broker.place_batch_limit_orders(chunk))
        while len(res_list) < len(chunk):
            res_list.append(None)
        if cfg is None or cfg.rate_limit_max_retries <= 0:
            return res_list

        for attempt in range(cfg.rate_limit_max_retries):
            retry_idxs = [i for i in range(len(chunk)) if self._is_rate_limit_error(res_list[i])]
            if not retry_idxs:
                break
            self.logger.warning(
                f"Rate limit on {len(retry_idxs)} limit order(s); retry #{attempt + 1} in "
                f"{cfg.rate_limit_retry_delay_sec * 1000:.0f}ms"
            )
            if cfg.rate_limit_retry_delay_sec > 0.0:
                await asyncio.sleep(cfg.rate_limit_retry_delay_sec)
            sub_res = list(await self.broker.place_batch_limit_orders([chunk[i] for i in retry_idxs]))
            for pos, orig_idx in enumerate(retry_idxs):
                res_list[orig_idx] = sub_res[pos] if pos < len(sub_res) else None
        return res_list

    async def _place_specs_with_pacing(self, specs: List[Dict[str, Any]]) -> List[Any]:
        if not specs:
            return []
        cfg = self.placement_cfg
        if cfg is None:
            return list(await self.broker.place_batch_limit_orders(specs))

        chunk_sz = max(1, int(cfg.batch_chunk_size))
        all_results: List[Any] = []
        for step_idx, offset in enumerate(range(0, len(specs), chunk_sz)):
            if step_idx > 0:
                delay = min(cfg.max_step_delay_sec, cfg.base_delay_sec + (step_idx - 1) * cfg.step_increment_sec)
                if delay > 0.0:
                    await asyncio.sleep(delay)
            chunk = specs[offset : offset + chunk_sz]
            all_results.extend(await self._execute_chunk_with_retry(chunk))
        return all_results

    async def place_initial_grid(self, state: GridPositionState) -> int:
        now_ms = self._clock_ms()
        specs: List[Dict[str, Any]] = []
        level_indices: List[int] = []

        slider_idx = state.cur_grid_index if state.cur_grid_index is not None else state.anchor_index
        if slider_idx is not None:
            ordered_indices = build_center_out_order_indices(
                state,
                slider_idx,
                self.max_active_limit_orders_per_side,
                self.rebuy_on_unload_fill,
            )
        else:
            ordered_indices = [lvl.index for lvl in state.levels]
        target_set = set(ordered_indices)

        for lvl in state.levels:
            if lvl.index not in target_set or lvl.role == "ANCHOR" or lvl.order_side is None or lvl.order_qty <= 0.0:
                lvl.status = "IDLE"
                lvl.order_id = None
                lvl.client_order_id = None
                lvl.filled_qty = 0.0

        for seq, idx in enumerate(ordered_indices):
            lvl = state.levels[idx]
            if lvl.role == "ANCHOR" or lvl.order_side is None or lvl.order_qty <= 0.0:
                continue
            cid = self.build_client_order_id(state.symbol, state.side, lvl.index, now_ms + seq)
            lvl.status = "PLACING"
            lvl.client_order_id = cid
            lvl.filled_qty = 0.0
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

        results = await self._place_specs_with_pacing(specs)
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
        canceled = 0
        if plan.orders_to_cancel:
            res = await self.broker.cancel_limit_orders(state.symbol, plan.orders_to_cancel)
            if res.success:
                canceled = len(plan.orders_to_cancel)
            else:
                self.logger.warning(
                    f"[{state.symbol}][{state.side}] Cancel repair errors ({len(plan.orders_to_cancel)} ids): {res.error_msg}"
                )

        state.cur_grid_index = plan.new_cur_grid_index
        planned_indices = {p.level_index for p in plan.orders_to_place}
        for lvl in state.levels:
            lvl.role = state.expected_role_for_index(lvl.index)
            lvl.order_side = state.expected_order_side_for_index(lvl.index)
            if lvl.index == plan.new_cur_grid_index:
                lvl.order_id = None
                lvl.client_order_id = None
                lvl.order_qty = 0.0
                lvl.filled_qty = 0.0
                lvl.status = "IDLE"
            elif lvl.index in plan.matched_orders:
                lvl.order_id = plan.matched_orders[lvl.index]
                lvl.order_qty = lvl.order_qty if lvl.order_qty > 0.0 else state.interval_qty_for_level(lvl.index)
                if lvl.status != "PARTIALLY_FILLED":
                    lvl.status = "OPEN"
            elif lvl.status == "FILLED" and lvl.order_id is not None and lvl.index not in planned_indices:
                # Сохраняем незакрытое событие немедленного исполнения до прихода ORDER_TRADE_UPDATE
                continue
            else:
                lvl.order_id = None
                lvl.client_order_id = None
                lvl.filled_qty = 0.0
                lvl.status = "IDLE"

        placed = 0
        if plan.orders_to_place:
            now_ms = self._clock_ms()
            specs: List[Dict[str, Any]] = []
            planned_list: List[PlannedLimitOrder] = list(plan.orders_to_place)
            for seq, p_ord in enumerate(planned_list):
                cid = self.build_client_order_id(state.symbol, state.side, p_ord.level_index, now_ms + seq)
                lvl = state.levels[p_ord.level_index]
                lvl.role = p_ord.role
                lvl.order_side = p_ord.order_side
                lvl.order_qty = p_ord.qty
                lvl.client_order_id = cid
                lvl.filled_qty = 0.0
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

            results = await self._place_specs_with_pacing(specs)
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
