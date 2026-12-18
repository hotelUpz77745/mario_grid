# Path: MarioGridPaper/BROKER/paper_broker_helpers.py
# Role: Вспомогательные функции пересечения лимитных ордеров и актуализации PositionUpdateEvent для PaperGridBroker

from __future__ import annotations

from typing import Any, Dict, List, Optional, Sequence, Tuple

from MarioGridBot.CORE.events import PositionUpdateEvent
from MarioGridBot.CORE.models import OrderSideType, SideType

EIGHT_H_MS = 28_800_000


def is_limit_crossed(order_side: OrderSideType, limit_px: float, market_px: float, fill_on_touch: bool) -> bool:
    """Проверяет пересечение лимитной цены текущим тиком с учётом настройки fill_on_touch."""
    if market_px <= 0.0:
        return False
    if fill_on_touch:
        return (market_px <= limit_px) if order_side == "BUY" else (market_px >= limit_px)
    return (market_px < limit_px) if order_side == "BUY" else (market_px > limit_px)


def has_crossed_limit(
    open_orders: Dict[int, Dict[str, Any]],
    symbol: str,
    price: float,
    fill_on_touch: bool,
) -> bool:
    """Быстрая O(N_orders) синхронная проверка без await: задет ли хотя бы один открытый ордер по символу."""
    sym = symbol.upper().strip()
    px = float(price)
    if px <= 0.0 or not open_orders:
        return False
    for o in open_orders.values():
        if str(o.get("symbol", "")).upper() != sym:
            continue
        o_side: OrderSideType = str(o["side"]).upper()  # type: ignore[assignment]
        if is_limit_crossed(o_side, float(o["price"]), px, fill_on_touch):
            return True
    return False


def find_crossed_order_ids(
    open_orders: Dict[int, Dict[str, Any]],
    symbol: str,
    price: float,
    fill_on_touch: bool,
) -> List[int]:
    """Возвращает order_id пересечённых ордеров строго в порядке срабатывания: BUY (убыв.), затем SELL (возр.)."""
    sym = symbol.upper().strip()
    px = float(price)
    if px <= 0.0 or not open_orders:
        return []
    buy_hits: List[Tuple[float, int]] = []
    sell_hits: List[Tuple[float, int]] = []
    for oid, o in open_orders.items():
        if str(o.get("symbol", "")).upper() != sym:
            continue
        o_side: OrderSideType = str(o["side"]).upper()  # type: ignore[assignment]
        o_px = float(o["price"])
        if is_limit_crossed(o_side, o_px, px, fill_on_touch):
            if o_side == "BUY":
                buy_hits.append((o_px, oid))
            else:
                sell_hits.append((o_px, oid))
    buy_hits.sort(key=lambda item: item[0], reverse=True)
    sell_hits.sort(key=lambda item: item[0])
    return [oid for _, oid in buy_hits] + [oid for _, oid in sell_hits]


def build_live_pos_event(
    positions: Dict[Tuple[str, SideType], Dict[str, float]],
    eps: float,
    base_ev: PositionUpdateEvent,
) -> PositionUpdateEvent:
    """Строит актуальный PositionUpdateEvent по живому состоянию позиций (защита от устаревшего снимка в каскадах)."""
    info = positions.get((base_ev.symbol, base_ev.side))
    qty = float(info["qty"]) if info is not None and float(info.get("qty", 0.0)) > eps else 0.0
    ep = float(info["entry_price"]) if info is not None and qty > 0.0 else 0.0
    signed = qty if base_ev.side == "LONG" else -qty
    return PositionUpdateEvent(
        symbol=base_ev.symbol,
        side=base_ev.side,
        position_amt=signed,
        entry_price=ep,
        event_time_ms=base_ev.event_time_ms,
    )


def is_funding_slot_applied(applied_ts_ms: int, target_ts_ms: int) -> bool:
    """Проверяет, учтено ли уже 8h-окно target_ts_ms (защита от повторного списания и ms-джиттера)."""
    if applied_ts_ms <= 0:
        return False
    if target_ts_ms <= applied_ts_ms:
        return True
    return target_ts_ms >= EIGHT_H_MS and abs(int(target_ts_ms) - int(applied_ts_ms)) < 3_600_000


def latest_completed_funding_ms(now_ms: int, settle_grace_ms: int = 15_000) -> int:
    """Возвращает timestamp последней закрытой 8h-отсечки фандинга (с буфером settle_grace_ms)."""
    adj = int(now_ms) - max(0, int(settle_grace_ms))
    return max(0, (adj // EIGHT_H_MS) * EIGHT_H_MS)


def reconstruct_qty_at_ts(
    trades: Sequence[Dict[str, Any]],
    symbol: str,
    side: SideType,
    cutoff_ts_ms: int,
    fallback_qty: float,
    eps: float,
) -> float:
    """Восстанавливает размер позиции (symbol, side) к моменту cutoff_ts_ms по журналу сделок."""
    sym = symbol.upper().strip()
    matched = [
        t for t in trades
        if str(t.get("symbol", "")).upper() == sym and str(t.get("positionSide", "")).upper() == side
    ]
    if not matched:
        return float(fallback_qty)
    qty = 0.0
    for t in matched:
        if int(t.get("time", 0) or 0) > int(cutoff_ts_ms):
            continue
        t_side = str(t.get("side", "")).upper()
        q = abs(float(t.get("qty", 0.0) or 0.0))
        is_open = (side == "LONG" and t_side == "BUY") or (side == "SHORT" and t_side == "SELL")
        qty = (qty + q) if is_open else max(0.0, qty - q)
    return qty if qty > eps else 0.0


def sum_side_funding_events(
    funding_events: Sequence[Dict[str, Any]],
    symbol: str,
    side: SideType,
    start_time_ms: Optional[int] = None,
    end_time_ms: Optional[int] = None,
) -> float:
    """Суммирует начисленный фандинг по (symbol, side) в окне [start_time_ms, end_time_ms]."""
    sym = symbol.upper().strip()
    total = 0.0
    for fe in funding_events:
        if str(fe.get("symbol", "")).upper() != sym or str(fe.get("positionSide", "")).upper() != side:
            continue
        ts = int(fe.get("time", 0) or 0)
        if (start_time_ms is not None and ts < int(start_time_ms)) or (end_time_ms is not None and ts > int(end_time_ms)):
            continue
        total += float(fe.get("funding", 0.0) or 0.0)
    return total


def reconcile_historical_funding_events(
    *,
    symbol: str,
    funding_rows: Sequence[Dict[str, Any]],
    positions: Dict[Tuple[str, SideType], Dict[str, float]],
    trades: Sequence[Dict[str, Any]],
    last_prices: Dict[str, float],
    funding_events: List[Dict[str, Any]],
    applied_funding_ts: Dict[str, int],
    opened_ts_by_side: Dict[SideType, int],
    now_ms: int,
    eps: float,
) -> Tuple[float, bool]:
    """Доначисляет пропущенные 8h-фандинги по истории /fapi/v1/fundingRate; возвращает (total_cf, dirty)."""
    sym, total_cf, dirty = symbol.upper().strip(), 0.0, False
    for row in sorted(funding_rows, key=lambda r: int(r.get("fundingTime", 0) or 0)):
        f_ts = int(row.get("fundingTime", 0) or 0)
        rate = float(row.get("fundingRate", 0.0) or 0.0)
        mark = float(row.get("markPrice", 0.0) or 0.0)
        if f_ts <= 0 or f_ts > int(now_ms):
            continue
        for side, opened_ms in opened_ts_by_side.items():
            pos = positions.get((sym, side))
            key = f"{sym}:{side}"
            if not pos or pos["qty"] <= eps or f_ts <= int(opened_ms) or is_funding_slot_applied(applied_funding_ts.get(key, 0), f_ts):
                continue
            qty_at = reconstruct_qty_at_ts(trades, sym, side, f_ts, pos["qty"], eps)
            px_ref = mark if mark > 0.0 else float(last_prices.get(sym, pos["entry_price"]))
            if qty_at > eps and px_ref > 0.0:
                cf = (-qty_at * px_ref * rate) if side == "LONG" else (qty_at * px_ref * rate)
                funding_events.append({"symbol": sym, "positionSide": side, "time": f_ts, "funding": round(cf, 8)})
                total_cf += cf
            applied_funding_ts[key] = f_ts
            dirty = True
    return total_cf, dirty
