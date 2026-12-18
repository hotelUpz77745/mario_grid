# Path: MarioGridBot/CORE/models.py
# Role: Типизированные доменные модели свечей, сигналов Маркова, уровней сетки, состояния позиции FSM и циклов аналитики

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Literal, Optional, Tuple


SideType = Literal["LONG", "SHORT"]
OrderSideType = Literal["BUY", "SELL"]
LevelRoleType = Literal["ACCUMULATE", "ANCHOR", "UNLOAD"]
LevelOrderStatus = Literal["IDLE", "PLACING", "OPEN", "FILLED", "CANCELED", "FAILED"]
ExitReasonType = Literal[
    "EDGE_TP",
    "EDGE_DUST_LIQ",
    "EDGE_REMAINDER_LIQ",
    "STOP_LOSS",
    "EXTERNAL_CLOSE",
    "DESTRUCTIVE_RESET",
    "MANUAL_CLOSE",
    "END_OF_SIM",
]


class PositionLifecycleState(str, Enum):
    """Жёсткая машина состояний жизненного цикла одной стороны (symbol, side)."""

    IDLE = "IDLE"
    PENDING_ENTRY = "PENDING_ENTRY"
    PLACING_GRID = "PLACING_GRID"
    ACTIVE = "ACTIVE"
    CLOSING = "CLOSING"
    FINALIZING = "FINALIZING"


@dataclass(frozen=True, slots=True)
class Candle:
    """Закрытая OHLCV-свеча (границы UTC в миллисекундах)."""

    symbol: str
    open_ts_ms: int
    close_ts_ms: int
    open: float
    high: float
    low: float
    close: float
    volume: float


@dataclass(frozen=True, slots=True)
class MarkovSignalEvent:
    """Направленный сигнал открытия сетки, сгенерированный индикатором Маркова (полный паритет с Mario)."""

    symbol: str
    side: SideType
    signal_ts_ms: int
    ref_price: float
    regime_state: str
    net_score_ratio: float
    persistence_ratio: float
    confidence_multiplier: float
    entry_atr: Optional[float]
    efficiency_ratio: Optional[float]
    diagnostics: Dict[str, Any] = field(default_factory=dict)
    volatility_multiplier: float = 1.0

    @property
    def effective_size_multiplier(self) -> float:
        return float(self.confidence_multiplier) * float(self.volatility_multiplier)


@dataclass
class GridLevelState:
    """Состояние одного ценового узла Ping-Pong сетки (сериализуется в JSON рантайма)."""

    index: int
    price: float
    role: LevelRoleType
    order_side: Optional[OrderSideType] = None
    base_qty: float = 0.0
    order_qty: float = 0.0
    volume_share_ratio: Optional[float] = None
    order_id: Optional[int] = None
    client_order_id: Optional[str] = None
    status: LevelOrderStatus = "IDLE"
    filled_qty: float = 0.0
    avg_fill_price: Optional[float] = None
    fills_count: int = 0

    def to_dict(self) -> Dict[str, Any]:
        return {
            "index": int(self.index),
            "price": float(self.price),
            "role": str(self.role),
            "order_side": str(self.order_side) if self.order_side is not None else None,
            "base_qty": float(self.base_qty),
            "order_qty": float(self.order_qty),
            "volume_share_ratio": (
                float(self.volume_share_ratio) if self.volume_share_ratio is not None else None
            ),
            "order_id": int(self.order_id) if self.order_id is not None else None,
            "client_order_id": str(self.client_order_id) if self.client_order_id is not None else None,
            "status": str(self.status),
            "filled_qty": float(self.filled_qty),
            "avg_fill_price": float(self.avg_fill_price) if self.avg_fill_price is not None else None,
            "fills_count": int(self.fills_count),
        }

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "GridLevelState":
        return cls(
            index=int(raw["index"]),
            price=float(raw["price"]),
            role=raw["role"],
            order_side=raw["order_side"],
            base_qty=float(raw["base_qty"]),
            order_qty=float(raw["order_qty"]),
            volume_share_ratio=(
                float(raw["volume_share_ratio"]) if raw["volume_share_ratio"] is not None else None
            ),
            order_id=int(raw["order_id"]) if raw["order_id"] is not None else None,
            client_order_id=str(raw["client_order_id"]) if raw["client_order_id"] is not None else None,
            status=raw["status"],
            filled_qty=float(raw["filled_qty"]),
            avg_fill_price=float(raw["avg_fill_price"]) if raw["avg_fill_price"] is not None else None,
            fills_count=int(raw["fills_count"]),
        )


@dataclass
class GridPositionState:
    """
    Каноническая модель состояния позиции и сетки по одной стороне (symbol, side).
    Все цены, индексы и метаданные в состоянии IDLE строго None;
    безопасные аддитивные счётчики и физический объём контрактов — 0 / 0.0.
    """

    symbol: str
    side: SideType
    lifecycle: PositionLifecycleState = PositionLifecycleState.IDLE

    # Флаги идемпотентности (дублируют инварианты для прозрачности в JSON)
    pending_entry: bool = False
    in_position: bool = False
    is_closing: bool = False

    # Метаданные и координаты открытой позиции
    cycle_id: Optional[str] = None
    opened_ts_ms: Optional[int] = None
    entry_price: Optional[float] = None
    avg_entry_price: Optional[float] = None
    position_qty: float = 0.0
    initial_entry_qty: Optional[float] = None
    allocated_notional_usd: Optional[float] = None

    # Геометрия ATR-сетки, ползунок, ребилды и стоп-лосс
    grid_mode: Optional[str] = None
    atr_cap_mode: Optional[str] = None
    entry_atr: Optional[float] = None
    initial_sl_risk_usd: Optional[float] = None
    lower_price: Optional[float] = None
    upper_price: Optional[float] = None
    stop_loss_price: Optional[float] = None
    anchor_index: Optional[int] = None
    cur_grid_index: Optional[int] = None
    single_level_qty: Optional[float] = None
    levels: List[GridLevelState] = field(default_factory=list)
    interval_qtys: List[float] = field(default_factory=list)
    last_rebuild_ts_ms: Optional[int] = None
    rebuilds_count: int = 0

    # Оперативные счётчики текущего цикла
    grid_fills_count: int = 0
    peels_count: int = 0
    peel_realized_net_usd: float = 0.0
    peel_move_pct_sum: float = 0.0
    entry_fee_usd: float = 0.0
    realized_grid_pnl_usd: float = 0.0
    accrued_fees_usd: float = 0.0
    accrued_funding_usd: float = 0.0
    exit_reason: Optional[ExitReasonType] = None
    exit_detail: Optional[str] = None
    last_updated_ts_ms: Optional[int] = None

    def can_accept_entry(self) -> bool:
        """Инвариант идемпотентности: повторный вход в ту же сторону разрешён строго из IDLE."""
        return (
            self.lifecycle == PositionLifecycleState.IDLE
            and not self.pending_entry
            and not self.in_position
            and not self.is_closing
        )

    def has_saved_grid(self) -> bool:
        return bool(self.levels) and self.cur_grid_index is not None and self.stop_loss_price is not None

    def final_unload_edge_index(self) -> Optional[int]:
        if not self.levels:
            return None
        return (len(self.levels) - 1) if self.side == "LONG" else 0

    def outer_accumulate_edge_index(self) -> Optional[int]:
        if not self.levels:
            return None
        return 0 if self.side == "LONG" else (len(self.levels) - 1)

    def expected_role_for_index(self, idx: int) -> LevelRoleType:
        if self.cur_grid_index is None or idx == self.cur_grid_index:
            return "ANCHOR"
        if self.side == "LONG":
            return "ACCUMULATE" if idx < self.cur_grid_index else "UNLOAD"
        return "ACCUMULATE" if idx > self.cur_grid_index else "UNLOAD"

    def expected_order_side_for_index(self, idx: int) -> Optional[OrderSideType]:
        role = self.expected_role_for_index(idx)
        if role == "ANCHOR":
            return None
        if self.side == "LONG":
            return "BUY" if role == "ACCUMULATE" else "SELL"
        return "SELL" if role == "ACCUMULATE" else "BUY"

    def interval_qty_for_level(self, idx: int) -> float:
        """Возвращает инвариантный квант объёма ребра, срабатывающего на уровне idx относительно ползунка."""
        if self.cur_grid_index is not None and len(self.interval_qtys) == max(0, len(self.levels) - 1):
            edge_idx = idx if idx < self.cur_grid_index else (idx - 1)
            if 0 <= edge_idx < len(self.interval_qtys):
                return float(self.interval_qtys[edge_idx])
        if 0 <= idx < len(self.levels):
            lvl = self.levels[idx]
            q = float(lvl.order_qty if lvl.order_qty > 0.0 else lvl.base_qty)
            if q > 0.0:
                return q
        return float(self.single_level_qty or 0.0)

    def realized_grid_net_pnl_usd(self) -> float:
        """Накопленный сеткой реализованный PnL (строго пинг-понг и комиссии сетки, без entry_fee_usd)."""
        return float(self.realized_grid_pnl_usd) - float(self.accrued_fees_usd)

    def avg_peel_usd(self) -> float:
        return (self.peel_realized_net_usd / self.peels_count) if self.peels_count > 0 else 0.0

    def avg_peel_pct(self) -> float:
        return (self.peel_move_pct_sum / self.peels_count) if self.peels_count > 0 else 0.0

    def compute_capital_breakdown(self, current_price: Optional[float]) -> Tuple[float, float, float]:
        """Возвращает (в_позе_$, в_открытых_ордерах_добора_$, в_очереди_добора_$)."""
        ref_px = float(current_price) if (current_price is not None and current_price > 0.0) else float(self.avg_entry_price or self.entry_price or 0.0)
        pos_usd = max(0.0, float(self.position_qty) * ref_px) if (self.in_position and ref_px > 0.0) else 0.0
        open_acc_usd = 0.0
        queued_acc_usd = 0.0
        if self.cur_grid_index is not None:
            for lvl in self.levels:
                if self.expected_role_for_index(lvl.index) != "ACCUMULATE":
                    continue
                q = float(lvl.order_qty if lvl.status == "OPEN" and lvl.order_qty > 0.0 else self.interval_qty_for_level(lvl.index))
                if q <= 0.0:
                    continue
                if lvl.status == "OPEN":
                    open_acc_usd += lvl.price * q
                else:
                    queued_acc_usd += lvl.price * q
        return pos_usd, open_acc_usd, queued_acc_usd

    def compute_capital_profile(
        self,
        current_price: Optional[float],
        maker_fee_rate: float = 0.0002,
    ) -> Dict[str, float | int]:
        """Полная разбивка капитала, счётчиков стакан/очередь, ср. шаг % и плановый PnL за 1 срабатывание."""
        from MarioGridBot.CORE.capital_profile import compute_state_capital_profile
        return compute_state_capital_profile(self, current_price, maker_fee_rate=maker_fee_rate)

    def step_ping_pong_net_usd(
        self,
        prev_px: float,
        fill_px: float,
        qty: float,
        fee_usdt: float,
        fallback_rp: float = 0.0,
    ) -> float:
        """Чистый профит одного Ping-Pong шага `prev_px -> fill_px` с учётом парных комиссий."""
        if prev_px > 0.0 and fill_px > 0.0 and qty > 0.0:
            gross = ((float(fill_px) - float(prev_px)) if self.side == "LONG" else (float(prev_px) - float(fill_px))) * float(qty)
            rt_fee = (float(fee_usdt) * (1.0 + (float(prev_px) / float(fill_px)))) if fee_usdt > 0.0 else 0.0
            return gross - rt_fee
        return float(fallback_rp) - float(fee_usdt)

    def record_level_fill(
        self,
        level: GridLevelState,
        exec_qty: float,
        fill_px: float,
        is_unload: bool,
        realized_pnl_usd: float = 0.0,
        fee_asset: str = "",
        fee_amount: float = 0.0,
    ) -> None:
        """Фиксирует полное исполнение уровня сетки, продвигает ползунок и обновляет спред пиллинга."""
        prev_px = 0.0
        if self.cur_grid_index is not None and 0 <= self.cur_grid_index < len(self.levels):
            prev_px = float(self.levels[self.cur_grid_index].price)
        already_filled = float(level.filled_qty) if level.status == "PARTIALLY_FILLED" else 0.0
        delta_qty = max(0.0, float(exec_qty) - already_filled)
        fee_usdt = abs(float(fee_amount)) if fee_asset in ("USDT", "BUSD", "USDC", "") else 0.0
        level.status = "FILLED"
        level.order_id = None
        level.filled_qty = float(exec_qty)
        level.avg_fill_price = float(fill_px)
        level.fills_count += 1
        self.cur_grid_index = level.index
        self.grid_fills_count += 1
        self.realized_grid_pnl_usd += float(realized_pnl_usd)
        self.accrued_fees_usd += fee_usdt
        if is_unload:
            self.peels_count += 1
            self.peel_realized_net_usd += self.step_ping_pong_net_usd(
                prev_px, fill_px, delta_qty, fee_usdt, fallback_rp=realized_pnl_usd
            )
            if prev_px > 0.0 and fill_px > 0.0:
                self.peel_move_pct_sum += abs(float(fill_px) - prev_px) / prev_px * 100.0

    def unrealized_pnl_usd(self, current_price: Optional[float]) -> float:
        """Текущий плавающий PnL остаточной позиции при цене current_price."""
        if not self.in_position or self.position_qty <= 0.0 or current_price is None or current_price <= 0.0:
            return 0.0
        ep = self.avg_entry_price if self.avg_entry_price is not None else self.entry_price
        if ep is None or ep <= 0.0:
            return 0.0
        px = float(current_price)
        return ((px - ep) * self.position_qty) if self.side == "LONG" else ((ep - px) * self.position_qty)

    def worst_case_sl_risk_usd(self) -> float:
        """Худший допустимый убыток открытой сетки до stop_loss_price (текущая поза + оставшиеся уровни добора)."""
        if self.lifecycle == PositionLifecycleState.IDLE or self.stop_loss_price is None:
            return 0.0
        sl = float(self.stop_loss_price)
        risk = 0.0
        ep = self.avg_entry_price if self.avg_entry_price is not None else self.entry_price
        if self.position_qty > 0.0 and ep is not None:
            dist = (ep - sl) if self.side == "LONG" else (sl - ep)
            if dist > 0.0:
                risk += dist * self.position_qty
        if self.cur_grid_index is not None:
            for lvl in self.levels:
                if self.expected_role_for_index(lvl.index) != "ACCUMULATE":
                    continue
                q = self.interval_qty_for_level(lvl.index)
                if q <= 0.0:
                    continue
                dist = (lvl.price - sl) if self.side == "LONG" else (sl - lvl.price)
                if dist > 0.0:
                    risk += dist * q
        return max(0.0, risk)

    def apply_opened_grid(
        self,
        *,
        fill_px: float,
        fill_qty: float,
        allocated_notional_usd: float,
        grid_mode: str,
        atr_cap_mode: str,
        entry_atr: float,
        initial_sl_risk_usd: float,
        lower_price: float,
        upper_price: float,
        stop_loss_price: float,
        anchor_index: int,
        single_level_qty: float,
        levels: List[GridLevelState],
        entry_fee_usd: float,
        opened_ts_ms: int,
        interval_qtys: Optional[List[float]] = None,
    ) -> None:
        """Атомарно заполняет состояние открытой ATR-сетки после исполнения рыночного входа."""
        self.lifecycle = PositionLifecycleState.PLACING_GRID
        self.pending_entry = False
        self.in_position = True
        self.entry_price = fill_px
        self.avg_entry_price = fill_px
        self.position_qty = fill_qty
        self.initial_entry_qty = fill_qty
        self.allocated_notional_usd = allocated_notional_usd
        self.grid_mode = grid_mode
        self.atr_cap_mode = atr_cap_mode
        self.entry_atr = entry_atr
        self.initial_sl_risk_usd = initial_sl_risk_usd
        self.lower_price = lower_price
        self.upper_price = upper_price
        self.stop_loss_price = stop_loss_price
        self.anchor_index = anchor_index
        self.cur_grid_index = anchor_index
        self.single_level_qty = single_level_qty
        self.levels = list(levels)
        self.interval_qtys = [float(q) for q in interval_qtys] if interval_qtys is not None else []
        self.last_rebuild_ts_ms = opened_ts_ms
        self.rebuilds_count = 0
        self.entry_fee_usd += float(entry_fee_usd)

    def apply_rebuilt_grid(
        self,
        *,
        lower_price: float,
        upper_price: float,
        stop_loss_price: float,
        anchor_index: int,
        cur_grid_index: int,
        single_level_qty: float,
        levels: List[GridLevelState],
        current_atr: float,
        rebuild_ts_ms: int,
        interval_qtys: Optional[List[float]] = None,
    ) -> None:
        """Атомарно обновляет геометрию и уровни активной сетки при плановом пересчёте ATR."""
        self.lower_price = lower_price
        self.upper_price = upper_price
        self.stop_loss_price = stop_loss_price
        self.anchor_index = anchor_index
        self.cur_grid_index = cur_grid_index
        self.single_level_qty = single_level_qty
        self.levels = list(levels)
        self.interval_qtys = [float(q) for q in interval_qtys] if interval_qtys is not None else []
        self.entry_atr = current_atr
        self.last_rebuild_ts_ms = rebuild_ts_ms
        self.rebuilds_count += 1

    def reset_to_default(self, now_ts_ms: Optional[int] = None) -> None:
        """Полный сброс состояния стороны в канонический дефолт IDLE."""
        self.lifecycle = PositionLifecycleState.IDLE
        self.pending_entry = False
        self.in_position = False
        self.is_closing = False
        self.cycle_id = None
        self.opened_ts_ms = None
        self.entry_price = None
        self.avg_entry_price = None
        self.position_qty = 0.0
        self.initial_entry_qty = None
        self.allocated_notional_usd = None
        self.grid_mode = None
        self.atr_cap_mode = None
        self.entry_atr = None
        self.initial_sl_risk_usd = None
        self.lower_price = None
        self.upper_price = None
        self.stop_loss_price = None
        self.anchor_index = None
        self.cur_grid_index = None
        self.single_level_qty = None
        self.levels = []
        self.interval_qtys = []
        self.last_rebuild_ts_ms = None
        self.rebuilds_count = 0
        self.grid_fills_count = 0
        self.peels_count = 0
        self.peel_realized_net_usd = 0.0
        self.peel_move_pct_sum = 0.0
        self.entry_fee_usd = 0.0
        self.realized_grid_pnl_usd = 0.0
        self.accrued_fees_usd = 0.0
        self.accrued_funding_usd = 0.0
        self.exit_reason = None
        self.exit_detail = None
        self.last_updated_ts_ms = now_ts_ms

    def to_dict(self) -> Dict[str, Any]:
        return {
            "symbol": self.symbol,
            "side": self.side,
            "lifecycle": self.lifecycle.value,
            "pending_entry": bool(self.pending_entry),
            "in_position": bool(self.in_position),
            "is_closing": bool(self.is_closing),
            "cycle_id": self.cycle_id,
            "opened_ts_ms": self.opened_ts_ms,
            "entry_price": self.entry_price,
            "avg_entry_price": self.avg_entry_price,
            "position_qty": float(self.position_qty),
            "initial_entry_qty": self.initial_entry_qty,
            "allocated_notional_usd": self.allocated_notional_usd,
            "grid_mode": self.grid_mode,
            "atr_cap_mode": self.atr_cap_mode,
            "entry_atr": self.entry_atr,
            "initial_sl_risk_usd": self.initial_sl_risk_usd,
            "lower_price": self.lower_price,
            "upper_price": self.upper_price,
            "stop_loss_price": self.stop_loss_price,
            "anchor_index": self.anchor_index,
            "cur_grid_index": self.cur_grid_index,
            "single_level_qty": self.single_level_qty,
            "levels": [lvl.to_dict() for lvl in self.levels],
            "interval_qtys": [round(float(q), 8) for q in self.interval_qtys],
            "last_rebuild_ts_ms": self.last_rebuild_ts_ms,
            "rebuilds_count": int(self.rebuilds_count),
            "grid_fills_count": int(self.grid_fills_count),
            "peels_count": int(self.peels_count),
            "peel_realized_net_usd": round(float(self.peel_realized_net_usd), 6),
            "peel_move_pct_sum": round(float(self.peel_move_pct_sum), 6),
            "ping_pong_pnl_v2": True,
            "entry_fee_usd": round(float(self.entry_fee_usd), 6),
            "realized_grid_pnl_usd": round(float(self.realized_grid_pnl_usd), 6),
            "accrued_fees_usd": round(float(self.accrued_fees_usd), 6),
            "accrued_funding_usd": round(float(self.accrued_funding_usd), 6),
            "exit_reason": self.exit_reason,
            "exit_detail": self.exit_detail,
            "last_updated_ts_ms": self.last_updated_ts_ms,
        }

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "GridPositionState":
        levels = [GridLevelState.from_dict(item) for item in raw["levels"]]
        peels = int(raw.get("peels_count", 0))
        peel_net = float(raw.get("peel_realized_net_usd", 0.0))
        peel_pct_sum = float(raw.get("peel_move_pct_sum", 0.0))
        cur_idx = int(raw["cur_grid_index"]) if raw["cur_grid_index"] is not None else None
        unit_q = float(raw["single_level_qty"]) if raw["single_level_qty"] is not None else 0.0
        if not raw.get("ping_pong_pnl_v2", False) and peels > 0 and peel_pct_sum > 0.0 and peel_net < 0.0:
            ref_px = float(levels[cur_idx].price) if (cur_idx is not None and 0 <= cur_idx < len(levels)) else float(raw["entry_price"] or 0.0)
            if ref_px > 0.0 and unit_q > 0.0:
                peel_net = (peel_pct_sum / 100.0) * ref_px * unit_q - float(peels) * (ref_px * unit_q * 0.0004)
        return cls(
            symbol=str(raw["symbol"]).upper().strip(),
            side=raw["side"],
            lifecycle=PositionLifecycleState(str(raw["lifecycle"])),
            pending_entry=bool(raw["pending_entry"]),
            in_position=bool(raw["in_position"]),
            is_closing=bool(raw["is_closing"]),
            cycle_id=str(raw["cycle_id"]) if raw["cycle_id"] is not None else None,
            opened_ts_ms=int(raw["opened_ts_ms"]) if raw["opened_ts_ms"] is not None else None,
            entry_price=float(raw["entry_price"]) if raw["entry_price"] is not None else None,
            avg_entry_price=float(raw["avg_entry_price"]) if raw["avg_entry_price"] is not None else None,
            position_qty=float(raw["position_qty"]),
            initial_entry_qty=(float(raw["initial_entry_qty"]) if raw["initial_entry_qty"] is not None else None),
            allocated_notional_usd=(float(raw["allocated_notional_usd"]) if raw["allocated_notional_usd"] is not None else None),
            grid_mode=str(raw["grid_mode"]) if raw["grid_mode"] is not None else None,
            atr_cap_mode=str(raw["atr_cap_mode"]) if raw.get("atr_cap_mode") is not None else None,
            entry_atr=float(raw["entry_atr"]) if raw.get("entry_atr") is not None else None,
            initial_sl_risk_usd=(
                float(raw["initial_sl_risk_usd"]) if raw.get("initial_sl_risk_usd") is not None else None
            ),
            lower_price=float(raw["lower_price"]) if raw["lower_price"] is not None else None,
            upper_price=float(raw["upper_price"]) if raw["upper_price"] is not None else None,
            stop_loss_price=float(raw["stop_loss_price"]) if raw["stop_loss_price"] is not None else None,
            anchor_index=int(raw["anchor_index"]) if raw["anchor_index"] is not None else None,
            cur_grid_index=cur_idx,
            single_level_qty=(
                float(raw["single_level_qty"]) if raw["single_level_qty"] is not None else None
            ),
            levels=levels,
            interval_qtys=[float(q) for q in raw.get("interval_qtys", [])],
            last_rebuild_ts_ms=(
                int(raw["last_rebuild_ts_ms"]) if raw.get("last_rebuild_ts_ms") is not None else None
            ),
            rebuilds_count=int(raw.get("rebuilds_count", 0)),
            grid_fills_count=int(raw["grid_fills_count"]),
            peels_count=peels,
            peel_realized_net_usd=peel_net,
            peel_move_pct_sum=peel_pct_sum,
            entry_fee_usd=float(raw.get("entry_fee_usd", 0.0)),
            realized_grid_pnl_usd=float(raw["realized_grid_pnl_usd"]),
            accrued_fees_usd=float(raw["accrued_fees_usd"]),
            accrued_funding_usd=float(raw.get("accrued_funding_usd", 0.0)),
            exit_reason=raw["exit_reason"],
            exit_detail=str(raw["exit_detail"]) if raw["exit_detail"] is not None else None,
            last_updated_ts_ms=(int(raw["last_updated_ts_ms"]) if raw["last_updated_ts_ms"] is not None else None),
        )


@dataclass(frozen=True, slots=True)
class CycleRecord:
    """Финальная запись завершённого сеточного цикла для идемпотентной аналитики."""

    cycle_id: str
    symbol: str
    side: SideType
    opened_ts_ms: int
    closed_ts_ms: int
    entry_price: float
    exit_price: float
    allocated_notional_usd: float
    grid_mode: str
    atr_cap_mode: str
    grid_fills_count: int
    gross_pnl_usd: float
    fees_usd: float
    funding_usd: float
    net_pnl_usd: float
    exit_reason: ExitReasonType
    exit_detail: Optional[str] = None
    initial_entry_qty: float = 0.0
    initial_sl_risk_usd: float = 0.0
    rebuilds_count: int = 0
    peels_count: int = 0
    peel_realized_net_usd: float = 0.0
    peel_move_pct_sum: float = 0.0
