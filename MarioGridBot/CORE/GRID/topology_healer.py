# Path: MarioGridBot/CORE/GRID/topology_healer.py
# Role: Инвариант-контроллер и лечитель Ping-Pong сетки (ползунок cur_grid_index, 1 ордер на цену, закрытие дыр при сработке и рестарте)

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence

from MarioGridBot.CORE.models import GridLevelState, GridPositionState, LevelRoleType, OrderSideType
from MarioGridBot.CORE.spec_manager import SpecManager


@dataclass(frozen=True, slots=True)
class PlannedLimitOrder:
    """Лимитный ордер, который необходимо довыставить для восстановления инварианта сетки."""

    level_index: int
    price: float
    order_side: OrderSideType
    role: LevelRoleType
    qty: float


@dataclass(slots=True)
class TopologyRepairPlan:
    """
    Чистый детерминированный план приведения биржевых лимиток к канонической Ping-Pong топологии:
    - ниже ползунка (для LONG) строго BUY, выше ползунка строго SELL (зеркально для SHORT);
    - на самом ползунке и на дублях одного ценового уровня ордеров быть не должно.
    """

    new_cur_grid_index: int
    orders_to_cancel: List[int] = field(default_factory=list)
    orders_to_place: List[PlannedLimitOrder] = field(default_factory=list)
    matched_orders: Dict[int, int] = field(default_factory=dict)
    edge_reached: bool = False
    sl_breached: bool = False
    reason: str = ""


class GridTopologyHealer:
    """
    Отвечает за целостность Ping-Pong сетки в двух ключевых сценариях:
    1. Мгновенная реакция на исполнение лимитного ордера из UserDataStream (filled_level_index задан).
    2. Ресторация после рестарта и фоновый REST-аудит (перепроверка ползунка cur_grid_index по близости цены,
       живому объёму позиции и факту наличия/отсутствия лимиток, плюс заполнение «пустот» строго по сохранённым ценам).
    """

    def __init__(
        self,
        spec_manager: SpecManager,
        rebuy_on_unload_fill: bool,
        min_notional_safety_ratio: float,
        qty_zero_epsilon: float,
    ):
        self.spec_manager = spec_manager
        self.rebuy_on_unload_fill = bool(rebuy_on_unload_fill)
        self.min_notional_safety_ratio = float(min_notional_safety_ratio)
        self.qty_zero_epsilon = float(qty_zero_epsilon)

    def _is_sl_breached(self, state: GridPositionState, current_price: float) -> bool:
        if state.stop_loss_price is None or current_price <= 0.0:
            return False
        if state.side == "LONG":
            return current_price <= state.stop_loss_price
        return current_price >= state.stop_loss_price

    def _map_exchange_orders_to_levels(
        self,
        state: GridPositionState,
        open_orders: Sequence[Dict[str, Any]],
    ) -> tuple[Dict[int, List[Dict[str, Any]]], List[int]]:
        """Раскладывает биржевые ордера стороны по сохранённым ценовым уровням; чужие/вне-сеточные -> на отмену."""
        sym = state.symbol
        by_level: Dict[int, List[Dict[str, Any]]] = {lvl.index: [] for lvl in state.levels}
        unmatched_ids: List[int] = []

        order_id_to_idx: Dict[int, int] = {
            lvl.order_id: lvl.index for lvl in state.levels if lvl.order_id is not None
        }

        for o in open_orders:
            if str(o.get("symbol", "")).upper() != sym:
                continue
            if str(o.get("positionSide", "")).upper() != state.side:
                continue
            oid = int(o["orderId"])
            opx = float(o.get("price", 0.0) or 0.0)
            matched_idx: Optional[int] = None

            if oid in order_id_to_idx:
                cand_idx = order_id_to_idx[oid]
                if self.spec_manager.price_ticks_equal(sym, opx, state.levels[cand_idx].price, tolerance_ticks=1.0):
                    matched_idx = cand_idx

            if matched_idx is None:
                best_dist = float("inf")
                for lvl in state.levels:
                    if self.spec_manager.price_ticks_equal(sym, opx, lvl.price, tolerance_ticks=1.0):
                        dist = abs(opx - lvl.price)
                        if dist < best_dist:
                            best_dist = dist
                            matched_idx = lvl.index

            if matched_idx is not None:
                by_level[matched_idx].append(o)
            else:
                unmatched_ids.append(oid)

        return by_level, unmatched_ids

    def _infer_slider_index(
        self,
        state: GridPositionState,
        by_level: Dict[int, List[Dict[str, Any]]],
        current_price: float,
        live_position_qty: float,
        filled_level_index: Optional[int],
    ) -> int:
        """
        Определяет актуальный индекс ползунка (cur_grid_index):
        - если передан filled_level_index (сработка ордера по стриму) -> строго он;
        - при рестарте / REST-аудите перепроверяем ползунок по:
          1) соответствию живого объёма позиции количеству разгрузочных уровней (защита от дыр после офлайн-закупки),
          2) наличию/отсутствию ордеров на уровнях (не затираем живой неисполненный ордер),
          3) близости current_price к ближайшему пустому ценовому узлу.
        """
        n_levels = len(state.levels)
        if filled_level_index is not None:
            return max(0, min(n_levels - 1, int(filled_level_index)))

        saved_idx = state.cur_grid_index if state.cur_grid_index is not None else (state.anchor_index or 0)
        saved_idx = max(0, min(n_levels - 1, int(saved_idx)))

        # 1. Оценка требуемого числа разгрузочных уровней по живому объёму позиции
        qty_inferred_idx: Optional[int] = None
        abs_qty = abs(float(live_position_qty))
        if abs_qty > self.qty_zero_epsilon:
            if state.side == "LONG":
                # Разгрузочные уровни для LONG: (slider + 1 .. n_levels - 1)
                best_err = float("inf")
                for cand in range(n_levels):
                    unload_sum = sum(state.levels[j].base_qty for j in range(cand + 1, n_levels))
                    err = abs(unload_sum - abs_qty)
                    if err < best_err:
                        best_err = err
                        qty_inferred_idx = cand
            else:
                # Разгрузочные уровни для SHORT: (0 .. slider - 1)
                best_err = float("inf")
                for cand in range(n_levels):
                    unload_sum = sum(state.levels[j].base_qty for j in range(0, cand))
                    err = abs(unload_sum - abs_qty)
                    if err < best_err:
                        best_err = err
                        qty_inferred_idx = cand

        # 2. Пустые уровни (где сейчас нет живого ордера на бирже)
        empty_indices = [i for i in range(n_levels) if not by_level[i]]

        # Если объём изменился (например, офлайн докупили/разгрузили) и вычисленный по объёму узел пуст и допустим по цене:
        if qty_inferred_idx is not None and qty_inferred_idx != saved_idx:
            if qty_inferred_idx in empty_indices:
                return qty_inferred_idx

        # 3. Проверяем, не ушла ли цена через соседний уровень, на котором ордер уже исчез (исполнился офлайн)
        if current_price > 0.0 and empty_indices:
            nearest_empty = min(empty_indices, key=lambda i: abs(state.levels[i].price - current_price))
            # Передвигаем ползунок только если saved_idx перестал быть пустым ИЛИ цена пересекла соседний пустой уровень
            saved_has_order = bool(by_level[saved_idx])
            if saved_has_order:
                return nearest_empty
            if nearest_empty != saved_idx:
                if nearest_empty < saved_idx and current_price <= state.levels[nearest_empty].price:
                    return nearest_empty
                if nearest_empty > saved_idx and current_price >= state.levels[nearest_empty].price:
                    return nearest_empty

        return saved_idx

    def _is_passive_price(self, order_side: OrderSideType, level_price: float, current_price: float) -> bool:
        if current_price <= 0.0:
            return True
        if order_side == "BUY":
            return level_price < current_price
        return level_price > current_price

    def plan_repair(
        self,
        state: GridPositionState,
        open_orders: Sequence[Dict[str, Any]],
        current_price: float,
        live_position_qty: float,
        filled_level_index: Optional[int] = None,
    ) -> TopologyRepairPlan:
        """
        Формирует минимально необходимый и идемпотентный план ремонта топологии:
        - сохраняет все валидные уже стоящие лимитки (не дёргает биржу зря);
        - отменяет дубли на одном ценовом уровне, ордера на ползунке и ордера с неверной стороной;
        - выставляет недостающие лимитки строго на сохранённых ценовых координатах.
        """
        if not state.levels:
            return TopologyRepairPlan(new_cur_grid_index=0, reason="EMPTY_GRID")

        if self._is_sl_breached(state, current_price):
            cur_idx = state.cur_grid_index if state.cur_grid_index is not None else 0
            return TopologyRepairPlan(new_cur_grid_index=cur_idx, sl_breached=True, reason="SL_BREACHED")

        by_level, unmatched_ids = self._map_exchange_orders_to_levels(state, open_orders)
        new_slider = self._infer_slider_index(
            state=state,
            by_level=by_level,
            current_price=current_price,
            live_position_qty=live_position_qty,
            filled_level_index=filled_level_index,
        )

        final_edge_idx = state.final_unload_edge_index()
        if final_edge_idx is not None:
            if new_slider == final_edge_idx:
                return TopologyRepairPlan(
                    new_cur_grid_index=new_slider,
                    edge_reached=True,
                    reason="FINAL_UNLOAD_EDGE_INDEX_REACHED",
                )
            edge_px = state.levels[final_edge_idx].price
            edge_cleared = (
                (state.side == "LONG" and current_price >= edge_px)
                or (state.side == "SHORT" and current_price <= edge_px)
            )
            if edge_cleared and not by_level[final_edge_idx]:
                return TopologyRepairPlan(
                    new_cur_grid_index=final_edge_idx,
                    edge_reached=True,
                    reason="FINAL_UNLOAD_EDGE_PRICE_CLEARED",
                )

        plan = TopologyRepairPlan(new_cur_grid_index=new_slider, orders_to_cancel=list(unmatched_ids))
        anchor_idx = state.anchor_index if state.anchor_index is not None else new_slider

        # 1. На самом ползунке ордеров быть не должно
        for o in by_level[new_slider]:
            plan.orders_to_cancel.append(int(o["orderId"]))

        # 2. Сначала ревизуем существующие ордера на всех узлах != new_slider (сохраняем валидные, чистим дубли)
        missing_levels: List[tuple[GridLevelState, LevelRoleType, OrderSideType]] = []
        existing_unload_qty = 0.0

        for lvl in state.levels:
            idx = lvl.index
            if idx == new_slider:
                continue

            is_acc = (idx < new_slider) if state.side == "LONG" else (idx > new_slider)
            exp_role: LevelRoleType = "ACCUMULATE" if is_acc else "UNLOAD"
            exp_side: OrderSideType = (
                ("BUY" if is_acc else "SELL") if state.side == "LONG" else ("SELL" if is_acc else "BUY")
            )

            # Если rebuy_on_unload_fill == False, не ставим повторный откуп выше исходного anchor (для LONG)
            skip_rebuy = (
                (not self.rebuy_on_unload_fill)
                and exp_role == "ACCUMULATE"
                and ((idx >= anchor_idx) if state.side == "LONG" else (idx <= anchor_idx))
            )

            slot_orders = by_level[idx]
            kept: Optional[Dict[str, Any]] = None
            for o in slot_orders:
                oid = int(o["orderId"])
                oside = str(o.get("side", "")).upper()
                if not skip_rebuy and oside == exp_side and kept is None:
                    kept = o
                else:
                    plan.orders_to_cancel.append(oid)

            if kept is not None:
                plan.matched_orders[idx] = int(kept["orderId"])
                if exp_role == "UNLOAD":
                    orig_q = float(kept.get("origQty", 0.0) or 0.0)
                    exec_q = float(kept.get("executedQty", 0.0) or 0.0)
                    existing_unload_qty += max(0.0, orig_q - exec_q)
            elif not skip_rebuy:
                missing_levels.append((lvl, exp_role, exp_side))

        # 3. Планируем довыставление недостающих ордеров (контроль: суммарный UNLOAD <= live_position_qty)
        remaining_unload_qty = max(0.0, abs(float(live_position_qty)) - existing_unload_qty)

        # Сначала ближайшие к ползунку уровни получают приоритет в распределении объёма
        missing_levels.sort(key=lambda item: abs(item[0].index - new_slider))

        for lvl, exp_role, exp_side in missing_levels:
            # Для ACCUMULATE требуем строго пассивную цену (не докупаем хуже уровня).
            # Для UNLOAD допускаем GTC-ордер даже если цена уже ушла дальше в нашу сторону (исполнится по лучшей цене и закроет дыру).
            if exp_role == "ACCUMULATE" and not self._is_passive_price(exp_side, lvl.price, current_price):
                continue

            if exp_role == "ACCUMULATE":
                raw_qty = lvl.base_qty if lvl.base_qty > 0.0 else (state.single_level_qty or 0.0)
                qty = self.spec_manager.round_qty(state.symbol, raw_qty)
            else:
                if remaining_unload_qty <= self.qty_zero_epsilon:
                    continue
                target_q = lvl.base_qty if lvl.base_qty > 0.0 else (state.single_level_qty or 0.0)
                alloc_q = min(target_q, remaining_unload_qty)
                qty = self.spec_manager.round_qty(state.symbol, alloc_q)
                if qty <= 0.0:
                    continue
                remaining_unload_qty = max(0.0, remaining_unload_qty - qty)

            if qty <= 0.0:
                continue
            if not self.spec_manager.check_min_notional(
                state.symbol, qty, lvl.price, safety_ratio=self.min_notional_safety_ratio
            ):
                continue

            plan.orders_to_place.append(
                PlannedLimitOrder(
                    level_index=lvl.index,
                    price=lvl.price,
                    order_side=exp_side,
                    role=exp_role,
                    qty=qty,
                )
            )

        plan.orders_to_place.sort(key=lambda x: x.level_index)
        return plan
