# Path: MarioGridBot/CORE/FSM/fsm_audit_logger.py
# Role: Структурированное аудит-логирование событий сетки (GRID OPEN, PARTIAL/FULL ДОБОР/ПИЛЛИНГ, PING-PONG REPAIR, SKIP/CANCEL)

from __future__ import annotations

from typing import Dict, Optional

from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.events import OrderTradeUpdateEvent
from MarioGridBot.CORE.GRID.grid_builder import GridBlueprint
from MarioGridBot.CORE.GRID.topology_healer import TopologyRepairPlan
from MarioGridBot.CORE.models import GridLevelState, GridPositionState
from MarioGridBot.CORE.spec_manager import SpecManager


def find_level_for_order(
    spec_manager: SpecManager,
    state: GridPositionState,
    ev: OrderTradeUpdateEvent,
) -> Optional[GridLevelState]:
    """Находит уровень сетки по orderId, clientOrderId или точному ценовому тику ордера."""
    for lvl in state.levels:
        if lvl.order_id is not None and lvl.order_id == ev.order_id:
            return lvl
    if ev.client_order_id:
        for lvl in state.levels:
            if lvl.client_order_id == ev.client_order_id:
                return lvl
    if ev.price > 0.0:
        for lvl in state.levels:
            if spec_manager.price_ticks_equal(state.symbol, ev.price, lvl.price, tolerance_ticks=1.0):
                return lvl
    return None


def _open_role_counts(state: GridPositionState) -> tuple[int, int]:
    acc_cnt = 0
    unl_cnt = 0
    for lvl in state.levels:
        if lvl.status != "OPEN":
            continue
        role = state.expected_role_for_index(lvl.index)
        if role == "ACCUMULATE":
            acc_cnt += 1
        elif role == "UNLOAD":
            unl_cnt += 1
    return acc_cnt, unl_cnt


def log_grid_opened(
    logger: UnifiedLogger,
    state: GridPositionState,
    bp: GridBlueprint,
    placed_count: int,
) -> None:
    """Пишет в logs/all.log подробную карточку открытия новой сетки и числа стартовых лимиток."""
    tot = max(1, len(state.levels) - 1)
    acc_open, unl_open = _open_role_counts(state)
    logger.info(
        f"[{state.symbol}][{state.side}] GRID OPEN | entry={state.entry_price or 0.0:.6g} "
        f"qty={state.position_qty} budget=${bp.allocated_notional_usd:.2f} "
        f"range=[{bp.lower_price:.6g}..{bp.upper_price:.6g}] SL={bp.stop_loss_price:.6g} "
        f"slider=L{bp.anchor_index}/{tot} placed={placed_count} (acc={acc_open}/unl={unl_open})"
    )


def compute_fee_usdt(event: OrderTradeUpdateEvent) -> float:
    """Возвращает комиссию ордера в USDT-эквиваленте (или 0 для прочих fee-активов)."""
    return abs(event.commission_amount) if event.commission_asset in ("USDT", "BUSD", "USDC", "") else 0.0


def record_and_log_partial_fill(
    logger: UnifiedLogger,
    state: GridPositionState,
    level: GridLevelState,
    event: OrderTradeUpdateEvent,
) -> None:
    """Фиксирует инкрементальный PnL/комиссию/спред пиллинга при PARTIALLY_FILLED и логирует событие."""
    is_open_fill = (state.side == "LONG" and event.order_side == "BUY") or (
        state.side == "SHORT" and event.order_side == "SELL"
    )
    fee_u = compute_fee_usdt(event)
    px = event.avg_price if event.avg_price > 0.0 else (event.price if event.price > 0.0 else level.price)
    prev_px = (
        float(state.levels[state.cur_grid_index].price)
        if (state.cur_grid_index is not None and 0 <= state.cur_grid_index < len(state.levels))
        else 0.0
    )
    already = float(level.filled_qty) if level.status == "PARTIALLY_FILLED" else 0.0
    delta_q = max(0.0, float(event.executed_qty) - already)
    if delta_q <= 0.0 and event.last_filled_qty > 0.0:
        delta_q = float(event.last_filled_qty)
    state.realized_grid_pnl_usd += event.realized_pnl_usd
    state.accrued_fees_usd += fee_u
    if not is_open_fill:
        state.peel_realized_net_usd += state.step_ping_pong_net_usd(
            prev_px, px, delta_q, fee_u, fallback_rp=event.realized_pnl_usd
        )
    level.status = "PARTIALLY_FILLED"
    if event.executed_qty > already:
        level.filled_qty = float(event.executed_qty)
    log_partial_fill(logger, state, level, event, is_open_fill, fee_u)


def log_partial_fill(
    logger: UnifiedLogger,
    state: GridPositionState,
    level: GridLevelState,
    event: OrderTradeUpdateEvent,
    is_open_fill: bool,
    fee_usdt: float,
) -> None:
    """Пишет в logs/all.log частичное исполнение уровня сетки (добор или разгрузка)."""
    kind = "ДОБОР/ACC" if is_open_fill else "ПИЛЛИНГ/UNLOAD"
    px = event.avg_price if event.avg_price > 0.0 else (event.price if event.price > 0.0 else level.price)
    logger.info(
        f"[{state.symbol}][{state.side}] FILL PARTIAL ({kind}) | L{level.index} {event.order_side} "
        f"@ {px:.6g} (lvl={level.price:.6g}) last={event.last_filled_qty} cum={event.executed_qty}/{event.orig_qty} "
        f"rp=${event.realized_pnl_usd:+.4f} fee=${fee_usdt:.4f} oid={event.order_id}"
    )


def apply_full_fill_and_log(
    logger: UnifiedLogger,
    state: GridPositionState,
    level: GridLevelState,
    event: OrderTradeUpdateEvent,
) -> tuple[bool, float, float]:
    """Фиксирует полное исполнение ордера сетки в state, логирует (ДОБОР/ПИЛЛИНГ) и возвращает (is_open_fill, exec_qty, fill_px)."""
    exec_qty = event.executed_qty if event.executed_qty > 0.0 else level.order_qty
    fill_px = event.avg_price if event.avg_price > 0.0 else (event.price if event.price > 0.0 else level.price)
    is_open_fill = (state.side == "LONG" and event.order_side == "BUY") or (
        state.side == "SHORT" and event.order_side == "SELL"
    )
    prev_slider = state.cur_grid_index
    fee_u = compute_fee_usdt(event)
    peel_before = float(state.peel_realized_net_usd)
    state.record_level_fill(
        level, exec_qty, fill_px, is_unload=(not is_open_fill),
        realized_pnl_usd=event.realized_pnl_usd,
        fee_asset=event.commission_asset, fee_amount=event.commission_amount,
    )
    step_net = float(state.peel_realized_net_usd) - peel_before
    log_full_fill(logger, state, level, event, exec_qty, fill_px, is_open_fill, prev_slider, fee_u, step_net=step_net)
    return is_open_fill, exec_qty, fill_px


def log_full_fill(
    logger: UnifiedLogger,
    state: GridPositionState,
    level: GridLevelState,
    event: OrderTradeUpdateEvent,
    exec_qty: float,
    fill_px: float,
    is_open_fill: bool,
    prev_slider: int | None,
    fee_usdt: float,
    step_net: float = 0.0,
) -> None:
    """Пишет в logs/all.log полное исполнение уровня (ДОБОР или ПИЛЛИНГ), шаг сетки, rp и сдвиг ползунка."""
    kind = "ДОБОР/ACC" if is_open_fill else "ПИЛЛИНГ/UNLOAD"
    tot = max(1, len(state.levels) - 1)
    acc_fills = max(0, int(state.grid_fills_count) - int(state.peels_count))
    prev_s = f"L{prev_slider}" if prev_slider is not None else "L?"
    step_tag = f" сеткой=${step_net:+.4f}" if not is_open_fill else ""
    logger.info(
        f"[{state.symbol}][{state.side}] FILL FULL ({kind}) | L{level.index}/{tot} {event.order_side} "
        f"@ {fill_px:.6g} (lvl={level.price:.6g}) qty={exec_qty} pos_qty={state.position_qty} "
        f"avg={state.avg_entry_price or 0.0:.6g}{step_tag} rp=${event.realized_pnl_usd:+.4f} fee=${fee_usdt:.4f} "
        f"| slider {prev_s}->L{state.cur_grid_index} | доборов={acc_fills} peels={state.peels_count}"
    )


def log_repair_applied(
    logger: UnifiedLogger,
    state: GridPositionState,
    plan: TopologyRepairPlan,
    applied: Dict[str, int],
    source: str,
) -> None:
    """Пишет детали Ping-Pong довыставления/снятия лимиток и предупреждает о любых пропусках в активном окне."""
    placed_tags = [
        f"L{p.level_index}:{'ACC' if p.role == 'ACCUMULATE' else 'UNL'}:{p.order_side}@{p.price:.6g}({p.qty})"
        for p in plan.orders_to_place
    ]
    acc_open, unl_open = _open_role_counts(state)
    tot = max(1, len(state.levels) - 1)
    if placed_tags or applied.get("canceled", 0) > 0:
        placed_str = ", ".join(placed_tags) if placed_tags else "none"
        logger.info(
            f"[{state.symbol}][{state.side}] {source} REPAIR | slider=L{state.cur_grid_index}/{tot} "
            f"canceled={applied.get('canceled', 0)} placed={applied.get('placed', 0)}/{len(plan.orders_to_place)} "
            f"book=(acc={acc_open}/unl={unl_open}) | [{placed_str}]"
        )
    if plan.skipped_levels:
        skips_str = ", ".join(f"L{idx}({role}):{why}" for idx, role, why in plan.skipped_levels)
        logger.warning(
            f"[{state.symbol}][{state.side}] {source} SKIPPED levels in window L{state.cur_grid_index}/{tot}: {skips_str}"
        )


def log_external_cancel(
    logger: UnifiedLogger,
    state: GridPositionState,
    level: GridLevelState,
    event: OrderTradeUpdateEvent,
    paused: bool,
) -> None:
    """Логирует неожиданную отмену/истечение активного ордера биржей перед немедленным авто-лечением."""
    suffix = "trading PAUSED (defer heal)" if paused else "healing topology immediately"
    logger.warning(
        f"[{state.symbol}][{state.side}] ORDER {event.status} externally | L{level.index} {level.role} "
        f"{event.order_side} @ {level.price:.6g} oid={event.order_id} -> {suffix}"
    )
