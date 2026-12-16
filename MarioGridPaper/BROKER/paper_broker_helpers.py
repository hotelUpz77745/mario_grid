# Path: MarioGridPaper/BROKER/paper_broker_helpers.py
# Role: Вспомогательные функции пересечения лимитных ордеров и актуализации PositionUpdateEvent для PaperGridBroker

from __future__ import annotations

from typing import Any, Dict, List, Tuple

from MarioGridBot.CORE.events import PositionUpdateEvent
from MarioGridBot.CORE.models import OrderSideType, SideType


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
