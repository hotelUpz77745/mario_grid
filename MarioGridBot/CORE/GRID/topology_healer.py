# Path: MarioGridBot/CORE/GRID/topology_healer.py
# Role: Инвариант-контроллер и лечитель Ping-Pong сетки (ползунок cur_grid_index, 1 ордер на цену, закрытие дыр при сработке и рестарте)

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Tuple

from MarioGridBot.CORE.events import ActiveGridBrief
from MarioGridBot.CORE.models import GridLevelState, GridPositionState, LevelRoleType, OrderSideType
from MarioGridBot.CORE.spec_manager import SpecManager


def select_active_window_indices(
    state: GridPositionState,
    slider_idx: int,
    max_per_side: Optional[int],
    rebuy_on_unload_fill: bool,
) -> Tuple[List[int], List[int]]:
    """
    Возвращает индексы целевого скользящего окна вокруг ползунка `slider_idx`:
    `(accumulate_indices, unload_indices)` в порядке удалённости от ползунка (ближайшие первыми),
    с жёстким ограничением до `max_per_side` ордеров на каждую сторону (если задано).
    """
    n_levels = len(state.levels)
    if n_levels == 0:
        return [], []
    s_idx = max(0, min(n_levels - 1, int(slider_idx)))
    anchor_idx = state.anchor_index

    if state.side == "LONG":
        raw_acc = list(range(s_idx - 1, -1, -1))
        raw_unl = list(range(s_idx + 1, n_levels))
        if not rebuy_on_unload_fill and anchor_idx is not None:
            raw_acc = [i for i in raw_acc if i < anchor_idx]
    else:
        raw_acc = list(range(s_idx + 1, n_levels))
        raw_unl = list(range(s_idx - 1, -1, -1))
        if not rebuy_on_unload_fill and anchor_idx is not None:
            raw_acc = [i for i in raw_acc if i > anchor_idx]

    if max_per_side is not None:
        cap = max(1, int(max_per_side))
        raw_acc = raw_acc[:cap]
        raw_unl = raw_unl[:cap]
    return raw_acc, raw_unl


def build_center_out_order_indices(
    state: GridPositionState,
    slider_idx: int,
    max_per_side: Optional[int],
    rebuy_on_unload_fill: bool,
) -> List[int]:
    """Чередует уровни разгрузки и добора от ползунка к краям для плавного постепенного билда."""
    acc_idxs, unl_idxs = select_active_window_indices(state, slider_idx, max_per_side, rebuy_on_unload_fill)
    ordered: List[int] = []
    for k in range(max(len(acc_idxs), len(unl_idxs))):
        if k < len(unl_idxs):
            ordered.append(unl_idxs[k])
        if k < len(acc_idxs):
            ordered.append(acc_idxs[k])
    return ordered


def build_active_grid_brief(
    state: GridPositionState,
    current_price: Optional[float],
    max_per_side: Optional[int],
    rebuy_on_unload_fill: bool,
) -> ActiveGridBrief:
    """Формирует иммутабельный ActiveGridBrief с накопленным PnL сетки, плавающим PnL и счётчиком окна лимиток."""
    slider = state.cur_grid_index if state.cur_grid_index is not None else (state.anchor_index or 0)
    acc_w, unl_w = select_active_window_indices(state, slider, max_per_side, rebuy_on_unload_fill)
    prof = state.compute_capital_profile(current_price)
    return ActiveGridBrief(
        symbol=state.symbol,
        side=state.side,
        cur_grid_index=state.cur_grid_index,
        total_levels=len(state.levels),
        lower_price=state.lower_price,
        upper_price=state.upper_price,
        stop_loss_price=state.stop_loss_price,
        grid_fills_count=state.grid_fills_count,
        realized_grid_net_usd=round(state.realized_grid_net_pnl_usd(), 4),
        unrealized_pnl_usd=round(state.unrealized_pnl_usd(current_price), 4),
        open_limits_count=sum(1 for lvl in state.levels if lvl.status == "OPEN"),
        target_limits_count=len(acc_w) + len(unl_w),
        peels_count=state.peels_count,
        pos_capital_usd=round(float(prof["pos_usd"]), 2),
        open_unload_capital_usd=round(float(prof["open_unload_usd"]), 2),
        queued_unload_capital_usd=round(float(prof["queued_unload_usd"]), 2),
        open_unload_orders_count=int(prof["open_unload_count"]),
        queued_unload_orders_count=int(prof["queued_unload_count"]),
        open_unload_pct=round(float(prof["open_unload_pct"]), 1),
        queued_unload_pct=round(float(prof["queued_unload_pct"]), 1),
        open_acc_capital_usd=round(float(prof["open_acc_usd"]), 2),
        queued_acc_capital_usd=round(float(prof["queued_acc_usd"]), 2),
        open_acc_orders_count=int(prof["open_acc_count"]),
        queued_acc_orders_count=int(prof["queued_acc_count"]),
        open_acc_pct=round(float(prof["open_acc_pct"]), 1),
        queued_acc_pct=round(float(prof["queued_acc_pct"]), 1),
        planned_capital_usd=round(float(state.allocated_notional_usd or 0.0), 2),
        cur_unload_pct=round(float(prof["cur_unload_pct"]), 1),
        cur_acc_pct=round(float(prof["cur_acc_pct"]), 1),
        plan_unload_pct=round(float(prof["plan_unload_pct"]), 1),
        plan_acc_pct=round(float(prof["plan_acc_pct"]), 1),
        peel_realized_net_usd=round(float(state.peel_realized_net_usd), 4),
        avg_peel_usd=round(state.avg_peel_usd(), 4),
        avg_peel_pct=round(state.avg_peel_pct(), 3),
        entry_fee_usd=round(float(state.entry_fee_usd or 0.0), 4),
        accrued_funding_usd=round(float(state.accrued_funding_usd or 0.0), 4),
    )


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
    skipped_levels: List[Tuple[int, str, str]] = field(default_factory=list)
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
        max_active_limit_orders_per_side: Optional[int] = None,
    ):
        self.spec_manager = spec_manager
        self.rebuy_on_unload_fill = bool(rebuy_on_unload_fill)
        self.min_notional_safety_ratio = float(min_notional_safety_ratio)
        self.qty_zero_epsilon = float(qty_zero_epsilon)
        self.max_active_limit_orders_per_side = (
            max(1, int(max_active_limit_orders_per_side))
            if max_active_limit_orders_per_side is not None
            else None
        )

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

        def _expected_qty_at(cand: int) -> float:
            if len(state.interval_qtys) == max(0, n_levels - 1):
                return sum(state.interval_qtys[cand:]) if state.side == "LONG" else sum(state.interval_qtys[:cand])
            idxs = range(cand + 1, n_levels) if state.side == "LONG" else range(0, cand)
            return sum(state.levels[j].base_qty for j in idxs)

        # 1. Оценка требуемого числа разгрузочных уровней по живому объёму позиции
        qty_inferred_idx: Optional[int] = None
        abs_qty = abs(float(live_position_qty))
        if abs_qty > self.qty_zero_epsilon:
            best_err = float("inf")
            for cand in range(n_levels):
                err = abs(_expected_qty_at(cand) - abs_qty)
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
            # Edge 4 fix: не перепрыгиваем через FAILED/IDLE дыру, если физический объём позы всё ещё соответствует saved_idx
            saved_has_order = bool(by_level[saved_idx])
            if not saved_has_order and nearest_empty != saved_idx and abs_qty > self.qty_zero_epsilon:
                edge_q = max(self.qty_zero_epsilon, state.interval_qty_for_level(nearest_empty))
                saved_matches = abs(_expected_qty_at(saved_idx) - abs_qty) <= (0.25 * edge_q)
                nearest_matches = abs(_expected_qty_at(nearest_empty) - abs_qty) <= (0.25 * edge_q)
                if saved_matches and not nearest_matches:
                    return saved_idx
            # Передвигаем ползунок только если saved_idx перестал быть пустым ИЛИ цена пересекла соседний пустой уровень
            if saved_has_order:
                return nearest_empty
            if nearest_empty != saved_idx:
                lo_m = min(saved_idx, nearest_empty) + 1
                hi_m = max(saved_idx, nearest_empty)
                path_clear = all(not by_level[m] for m in range(lo_m, hi_m))
                if path_clear:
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
        target_acc, target_unload = select_active_window_indices(
            state, new_slider, self.max_active_limit_orders_per_side, self.rebuy_on_unload_fill
        )
        active_window = set(target_acc) | set(target_unload)

        # 1. На самом ползунке и за пределами активного окна N ордеров быть не должно
        for o in by_level[new_slider]:
            plan.orders_to_cancel.append(int(o["orderId"]))

        # 2. Ревизуем существующие ордера: сохраняем валидные в окне, снимаем вышедшие за окно и дубли
        missing_levels: List[tuple[GridLevelState, LevelRoleType, OrderSideType]] = []
        existing_unload_qty = 0.0

        for lvl in state.levels:
            idx = lvl.index
            if idx == new_slider:
                continue
            if idx not in active_window:
                for o in by_level[idx]:
                    plan.orders_to_cancel.append(int(o["orderId"]))
                continue

            is_acc = (idx < new_slider) if state.side == "LONG" else (idx > new_slider)
            exp_role: LevelRoleType = "ACCUMULATE" if is_acc else "UNLOAD"
            exp_side: OrderSideType = (
                ("BUY" if is_acc else "SELL") if state.side == "LONG" else ("SELL" if is_acc else "BUY")
            )

            slot_orders = by_level[idx]
            kept: Optional[Dict[str, Any]] = None
            for o in slot_orders:
                oid = int(o["orderId"])
                oside = str(o.get("side", "")).upper()
                if oside == exp_side and kept is None:
                    kept = o
                else:
                    plan.orders_to_cancel.append(oid)

            if kept is not None:
                plan.matched_orders[idx] = int(kept["orderId"])
                if exp_role == "UNLOAD":
                    orig_q = float(kept.get("origQty", 0.0) or 0.0)
                    exec_q = float(kept.get("executedQty", 0.0) or 0.0)
                    existing_unload_qty += max(0.0, orig_q - exec_q)
            elif filled_level_index is not None and lvl.status == "FILLED" and lvl.order_id is not None:
                # Свежее немедленное исполнение (status=FILLED до прихода ORDER_TRADE_UPDATE) не дублируем
                continue
            else:
                missing_levels.append((lvl, exp_role, exp_side))

        # 3. Планируем довыставление недостающих ордеров в порядке от ползунка к краям
        remaining_unload_qty = max(0.0, abs(float(live_position_qty)) - existing_unload_qty)
        missing_levels.sort(key=lambda item: (abs(item[0].index - new_slider), 0 if item[1] == "UNLOAD" else 1, item[0].index))

        for lvl, exp_role, exp_side in missing_levels:
            # Для ACCUMULATE требуем строго пассивную цену (не докупаем хуже уровня).
            # Для UNLOAD допускаем GTC-ордер даже если цена уже ушла дальше в нашу сторону (исполнится по лучшей цене и закроет дыру).
            if exp_role == "ACCUMULATE" and not self._is_passive_price(exp_side, lvl.price, current_price):
                plan.skipped_levels.append((lvl.index, exp_role, f"NON_PASSIVE({exp_side}@{lvl.price:.6g}_vs_{current_price:.6g})"))
                continue

            if exp_role == "ACCUMULATE":
                raw_qty = state.interval_qty_for_level(lvl.index)
                qty = self.spec_manager.round_qty(state.symbol, raw_qty)
            else:
                if remaining_unload_qty <= self.qty_zero_epsilon:
                    plan.skipped_levels.append((lvl.index, exp_role, "NO_UNLOAD_QTY"))
                    continue
                target_q = state.interval_qty_for_level(lvl.index)
                if target_q <= 0.0:
                    target_q = lvl.base_qty if lvl.base_qty > 0.0 else (state.single_level_qty or 0.0)
                alloc_q = min(target_q, remaining_unload_qty)
                qty = self.spec_manager.round_qty(state.symbol, alloc_q)
                if qty <= 0.0:
                    plan.skipped_levels.append((lvl.index, exp_role, "QTY_ZERO_AFTER_ROUND"))
                    continue
                remaining_unload_qty = max(0.0, remaining_unload_qty - qty)

            if qty <= 0.0:
                plan.skipped_levels.append((lvl.index, exp_role, "QTY_ZERO"))
                continue
            if not self.spec_manager.check_min_notional(
                state.symbol, qty, lvl.price, safety_ratio=self.min_notional_safety_ratio
            ):
                plan.skipped_levels.append((lvl.index, exp_role, f"MIN_NOTIONAL({qty * lvl.price:.2f})"))
                continue
            if current_price > 0.0 and not self.spec_manager.check_percent_price(
                state.symbol, lvl.price, current_price, order_side=exp_side
            ):
                plan.skipped_levels.append((lvl.index, exp_role, f"PERCENT_PRICE({exp_side}@{lvl.price:.6g}_vs_{current_price:.6g})"))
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

        plan.orders_to_place.sort(
            key=lambda x: (abs(x.level_index - new_slider), 0 if x.role == "UNLOAD" else 1, x.level_index)
        )
        return plan
