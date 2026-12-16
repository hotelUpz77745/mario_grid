# Path: MarioGridBot/CORE/capital_profile.py
# Role: Чистый доменный расчёт распределения капитала по сторонам сетки (ордера/очередь разгрузки и добора, % сейчас и план)

from __future__ import annotations

from typing import TYPE_CHECKING, Dict, Optional

if TYPE_CHECKING:
    from MarioGridBot.CORE.models import GridPositionState


def compute_state_capital_profile(
    state: "GridPositionState",
    current_price: Optional[float],
) -> Dict[str, float | int]:
    """Возвращает разбивку капитала, счётчики разгрузки (орд./очер.) и доли сетки разгр./добор (сейчас/план)."""
    pos_usd, open_acc_usd, queued_acc_usd = state.compute_capital_breakdown(current_price)
    open_unl_cnt = 0
    queued_unl_cnt = 0
    plan_unl_qty = 0.0
    plan_acc_usd = 0.0

    a_idx = state.anchor_index if state.anchor_index is not None else state.cur_grid_index
    a_px = (
        float(state.levels[a_idx].price)
        if (a_idx is not None and 0 <= a_idx < len(state.levels))
        else float(state.entry_price or state.avg_entry_price or current_price or 0.0)
    )
    has_iq = len(state.interval_qtys) == max(0, len(state.levels) - 1)
    for lvl in state.levels:
        if state.expected_role_for_index(lvl.index) == "UNLOAD":
            if lvl.status == "OPEN":
                open_unl_cnt += 1
            else:
                queued_unl_cnt += 1
        if a_idx is not None and lvl.index != a_idx:
            is_acc_plan = (lvl.index < a_idx) if state.side == "LONG" else (lvl.index > a_idx)
            if has_iq:
                eq = float(state.interval_qtys[lvl.index if lvl.index < a_idx else lvl.index - 1])
            else:
                eq = float(lvl.base_qty if lvl.base_qty > 0.0 else lvl.order_qty)
            if is_acc_plan:
                plan_acc_usd += eq * lvl.price
            else:
                plan_unl_qty += eq

    plan_unl_usd = plan_unl_qty * a_px
    plan_tot = plan_unl_usd + plan_acc_usd
    plan_unl_pct = (plan_unl_usd / plan_tot * 100.0) if plan_tot > 0.0 else 0.0
    cur_tot = pos_usd + open_acc_usd + queued_acc_usd
    cur_unl_pct = (pos_usd / cur_tot * 100.0) if cur_tot > 0.0 else plan_unl_pct
    return {
        "pos_usd": pos_usd,
        "open_acc_usd": open_acc_usd,
        "queued_acc_usd": queued_acc_usd,
        "open_unload_count": open_unl_cnt,
        "queued_unload_count": queued_unl_cnt,
        "cur_unload_pct": cur_unl_pct,
        "cur_acc_pct": max(0.0, 100.0 - cur_unl_pct) if (cur_tot > 0.0 or plan_tot > 0.0) else 0.0,
        "plan_unload_pct": plan_unl_pct,
        "plan_acc_pct": max(0.0, 100.0 - plan_unl_pct) if plan_tot > 0.0 else 0.0,
    }
