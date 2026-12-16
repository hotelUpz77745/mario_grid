# Path: MarioGridBot/CORE/GRID/tail_merger.py
# Role: Алгоритм Tail Merging с рёберными квантами interval_qtys и подбором плотного шага в [min_step_pct, max_step_pct]

from __future__ import annotations

from typing import List, Optional, Tuple

from MarioGridBot.CORE.models import GridLevelState, SideType
from MarioGridBot.CORE.spec_manager import SpecManager


def generate_candidate_steps(min_step_ratio: float, max_step_ratio: float, points: int = 11) -> List[float]:
    """Строит упорядоченную сетку шагов от минимального (макс. плотность) к максимальному."""
    lo = float(min_step_ratio)
    hi = max(lo, float(max_step_ratio))
    if hi - lo <= 1e-9 or points <= 1:
        return [lo]
    return [lo + (hi - lo) * float(k) / float(points - 1) for k in range(points)]


def merge_outward_intervals(
    symbol: str,
    outward_prices: List[float],
    outward_qtys: List[float],
    req_notional: float,
    min_qty: float,
    spec_manager: SpecManager,
    fallback_nearest_valid: bool = False,
) -> Optional[List[Tuple[float, float]]]:
    """
    Склеивает ТОЛЬКО дальний хвост интервалов, если `price * qty < req_notional` или `qty < min_qty`:
    - идёт строго от якоря к краю (сохраняя плотный шаг 1x возле текущей цены);
    - при нехватке номинала у финального края (TP/SL) сливает его с предпоследним хвостом,
      сохраняя неизменную сумму объёмов и точную границу выхода;
    - для остатка позиции при ребилде допускает fallback на ближайший валидный к рынку уровень.
    """
    sym = symbol.upper().strip()
    if len(outward_prices) != len(outward_qtys) or not outward_prices:
        return None

    kept: List[Tuple[float, float]] = []
    acc_q = 0.0
    for px, q in zip(outward_prices, outward_qtys):
        if q <= 0.0 or px <= 0.0:
            continue
        acc_q += float(q)
        q_rnd = spec_manager.round_qty(sym, acc_q)
        if q_rnd >= min_qty and (px * q_rnd) >= req_notional:
            kept.append((float(px), float(q_rnd)))
            acc_q = 0.0

    if acc_q > 0.0:
        edge_px = float(outward_prices[-1])
        combined = acc_q
        while kept:
            prev_p, prev_q = kept.pop()
            combined = spec_manager.round_qty(sym, prev_q + combined)
            if combined >= min_qty and (edge_px * combined) >= req_notional:
                kept.append((edge_px, float(combined)))
                combined = 0.0
                break
        if combined > 0.0:
            q_rnd = spec_manager.round_qty(sym, combined)
            if q_rnd >= min_qty and (edge_px * q_rnd) >= req_notional:
                kept.append((edge_px, float(q_rnd)))
            elif fallback_nearest_valid:
                valid_px = next((float(p) for p in reversed(outward_prices) if (p * q_rnd) >= req_notional), None)
                if valid_px is not None and q_rnd >= min_qty:
                    kept.append((valid_px, float(q_rnd)))
                else:
                    return None
            else:
                return None

    return kept if kept else None


def build_levels_and_intervals(
    side: SideType,
    anchor_px: float,
    acc_outward: List[Tuple[float, float]],
    unload_outward: List[Tuple[float, float]],
    single_level_qty: float,
) -> Optional[Tuple[List[GridLevelState], List[float], int]]:
    """
    Собирает строго возрастающий список `GridLevelState` и согласованный вектор `interval_qtys` длины `len(levels) - 1`.
    Гарантирует: в любом состоянии ползунка `sum(UNLOAD interval_qtys) == оставшийся объём позиции` (0.00 дрейфа).
    """
    if not unload_outward:
        return None

    if side == "LONG":
        acc_asc = list(reversed(acc_outward))
        pairs_left = acc_asc
        pairs_right = list(unload_outward)
        new_cur_idx = len(pairs_left)
        prices = [p for p, _ in pairs_left] + [float(anchor_px)] + [p for p, _ in pairs_right]
        interval_qtys = [float(q) for _, q in pairs_left] + [float(q) for _, q in pairs_right]
    else:
        unl_asc = list(reversed(unload_outward))
        pairs_left = unl_asc
        pairs_right = list(acc_outward)
        new_cur_idx = len(pairs_left)
        prices = [p for p, _ in pairs_left] + [float(anchor_px)] + [p for p, _ in pairs_right]
        interval_qtys = [float(q) for _, q in pairs_left] + [float(q) for _, q in pairs_right]

    for i in range(len(prices) - 1):
        if prices[i] >= prices[i + 1]:
            return None

    n_total = max(1, len(prices) - 1)
    levels: List[GridLevelState] = []
    for idx, px in enumerate(prices):
        if idx == new_cur_idx:
            levels.append(
                GridLevelState(
                    index=idx,
                    price=px,
                    role="ANCHOR",
                    order_side=None,
                    base_qty=float(single_level_qty),
                    order_qty=0.0,
                    volume_share_ratio=1.0 / float(n_total),
                    status="IDLE",
                )
            )
            continue
        is_acc = (idx < new_cur_idx) if side == "LONG" else (idx > new_cur_idx)
        role = "ACCUMULATE" if is_acc else "UNLOAD"
        o_side = ("BUY" if is_acc else "SELL") if side == "LONG" else ("SELL" if is_acc else "BUY")
        edge_q = interval_qtys[idx] if idx < new_cur_idx else interval_qtys[idx - 1]
        levels.append(
            GridLevelState(
                index=idx,
                price=px,
                role=role,
                order_side=o_side,
                base_qty=float(single_level_qty),
                order_qty=float(edge_q),
                volume_share_ratio=1.0 / float(n_total),
                status="IDLE",
            )
        )
    return levels, interval_qtys, new_cur_idx
