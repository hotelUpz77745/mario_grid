# Path: MarioGridBot/CORE/events.py
# Role: Чистые доменные DTO входящих потоков (PriceTick/Position/Order) и исходящих событий/снапшотов ядра

from __future__ import annotations

from dataclasses import dataclass, field
from typing import List, Optional, Union

from MarioGridBot.CORE.models import CycleRecord, OrderSideType, SideType


# -------------------- Входящие потоковые события (exchange-agnostic) --------------------


@dataclass(frozen=True, slots=True)
class PriceTick:
    """Единый тик живой рыночной цены."""

    symbol: str
    price: float
    event_time_ms: int


@dataclass(frozen=True, slots=True)
class PositionUpdateEvent:
    """Событие обновления объёма и средней цены позиции на бирже."""

    symbol: str
    side: SideType
    position_amt: float
    entry_price: float
    event_time_ms: int


@dataclass(frozen=True, slots=True)
class OrderTradeUpdateEvent:
    """Событие изменения/исполнения ордера на бирже."""

    symbol: str
    position_side: SideType
    order_side: OrderSideType
    order_id: int
    client_order_id: str
    status: str
    order_type: str
    price: float
    avg_price: float
    orig_qty: float
    executed_qty: float
    last_filled_qty: float
    realized_pnl_usd: float
    commission_amount: float
    commission_asset: str
    event_time_ms: int


# -------------------- Исходящие доменные события (0 HTML / 0 привязки к TG) --------------------


@dataclass(frozen=True, slots=True)
class GridOpenedEvent:
    """Доменное событие успешного открытия новой сетки."""

    slot_id: str
    symbol: str
    side: SideType
    grid_mode: str
    atr_cap_mode: str
    entry_price: float
    entry_qty: float
    allocated_notional_usd: float
    lower_price: float
    upper_price: float
    stop_loss_price: float
    cur_grid_index: int
    total_levels: int
    placed_limits_count: int


@dataclass(frozen=True, slots=True)
class GridClosedEvent:
    """Доменное событие завершения цикла сетки (Edge TP / Dust / Remainder / SL / External)."""

    slot_id: str
    record: CycleRecord
    equity_after_usd: float


@dataclass(frozen=True, slots=True)
class OrphanCleanedEvent:
    """Доменное событие ликвидации деструктивной позиции без сохранённой сетки."""

    slot_id: str
    symbol: str
    side: SideType
    liquidated_qty: float


@dataclass(frozen=True, slots=True)
class WatchdogAlertEvent:
    """Доменное событие сторожевого таймера (зависание лупы / тишина Price WS / восстановление)."""

    alert_kind: str  # 'LOOP_FROZEN' | 'LOOP_RECOVERED' | 'WS_SILENT' | 'WS_RECOVERED'
    age_sec: float
    threshold_sec: float


DomainEvent = Union[GridOpenedEvent, GridClosedEvent, OrphanCleanedEvent, WatchdogAlertEvent]


# -------------------- Read-Only снапшоты для пользовательского интерфейса --------------------


@dataclass(frozen=True, slots=True)
class ActiveGridBrief:
    symbol: str
    side: SideType
    cur_grid_index: Optional[int]
    total_levels: int
    lower_price: Optional[float]
    upper_price: Optional[float]
    stop_loss_price: Optional[float]
    grid_fills_count: int
    realized_grid_net_usd: float = 0.0
    unrealized_pnl_usd: float = 0.0
    open_limits_count: int = 0
    target_limits_count: int = 0
    peels_count: int = 0
    pos_capital_usd: float = 0.0
    open_unload_capital_usd: float = 0.0
    queued_unload_capital_usd: float = 0.0
    open_unload_orders_count: int = 0
    queued_unload_orders_count: int = 0
    open_unload_pct: float = 0.0
    queued_unload_pct: float = 0.0
    open_acc_capital_usd: float = 0.0
    queued_acc_capital_usd: float = 0.0
    open_acc_orders_count: int = 0
    queued_acc_orders_count: int = 0
    open_acc_pct: float = 0.0
    queued_acc_pct: float = 0.0
    planned_capital_usd: float = 0.0
    cur_unload_pct: float = 0.0
    cur_acc_pct: float = 0.0
    plan_unload_pct: float = 0.0
    plan_acc_pct: float = 0.0
    peel_realized_net_usd: float = 0.0
    avg_peel_usd: float = 0.0
    avg_peel_pct: float = 0.0
    entry_fee_usd: float = 0.0
    accrued_funding_usd: float = 0.0


@dataclass(frozen=True, slots=True)
class StatusSnapshot:
    """Иммутабельный снимок состояния рантайма для Telegram Status (Закон Деметры)."""

    is_paused: bool
    price_ws_ready: bool
    game_loop_interval_sec: float
    slot_id: Optional[str] = None
    strategy_id: Optional[str] = None
    uds_connected: bool = False
    grid_mode: Optional[str] = None
    atr_cap_mode: Optional[str] = None
    hedge_mode: bool = False
    sizing_mode: Optional[str] = None
    symbols_count: int = 0
    equity_usd: float = 0.0
    max_open_grids: int = 0
    active_grids: List[ActiveGridBrief] = field(default_factory=list)
    mode_badge: str = "LIVE HEDGE"
    watchdog_enabled: bool = False
    watchdog_loop_age_sec: Optional[float] = None
    watchdog_ws_silence_sec: Optional[float] = None
    last_candle_ts_ms: Optional[int] = None
    last_scan_summary: Optional[str] = None
