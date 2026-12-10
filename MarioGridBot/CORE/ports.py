# Path: MarioGridBot/CORE/ports.py
# Role: Контракты (Protocol) между ядром логики (CORE), хранилищем (STORAGE) и интерфейсами (API, TG)

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Protocol, Sequence, Tuple

from MarioGridBot.CORE.events import DomainEvent, StatusSnapshot
from MarioGridBot.CORE.models import CycleRecord, GridPositionState, OrderSideType, SideType


DomainEventSink = Callable[[DomainEvent], None]


class ExchangeBrokerPort(Protocol):
    """Единый асинхронный контракт биржи (BinanceFuturesAsyncClient / будущие PaperBroker и SimBroker)."""

    async def make_order(
        self,
        symbol: str,
        qty: float,
        side: OrderSideType,
        position_side: SideType,
        order_type: str = "MARKET",
        price: Optional[float] = None,
        client_order_id: Optional[str] = None,
    ) -> Any: ...

    async def place_batch_limit_orders(self, order_specs: List[Dict[str, Any]]) -> List[Any]: ...
    async def cancel_limit_orders(self, symbol: str, order_id_list: Sequence[int]) -> Any: ...
    async def cancel_orders_for_side(self, symbol: str, position_side: SideType) -> Any: ...
    async def fetch_positions(self, symbol: Optional[str] = None) -> Optional[List[Dict[str, Any]]]: ...
    async def fetch_open_orders(self, symbol: Optional[str] = None) -> Optional[List[Dict[str, Any]]]: ...


class IncomeCollectorPort(Protocol):
    """Контракт получения фактического реализованного PnL, комиссий и фандинга по закрытому циклу."""

    async def collect_cycle_pnl(
        self,
        client: Any,
        symbol: str,
        side: SideType,
        start_time_ms: Optional[int],
        end_time_ms: Optional[int],
    ) -> Optional[Dict[str, float]]: ...


class BackupExportPort(Protocol):
    """Контракт экспорта единого бэкапа рантайма для сервисов выгрузки."""

    def export_backup(self, output_dir: Optional[Path] = None) -> Path: ...


class RuntimeStateStorePort(BackupExportPort, Protocol):
    """Контракт хранилища пер-символьного рантайма позиций и метаданных слота."""

    def load_slot_meta(self, slot_id: str, start_balance_usd: float) -> Dict[str, Any]: ...
    def save_slot_meta(self, slot_id: str, start_balance_usd: float, realized_balance_usd: float) -> None: ...
    def load_slot_states(
        self, slot_id: str, symbols: Iterable[str]
    ) -> Dict[str, Dict[SideType, GridPositionState]]: ...
    def save_symbol_states(
        self, slot_id: str, symbol: str, pair: Dict[SideType, GridPositionState]
    ) -> None: ...


class SpecCacheStorePort(Protocol):
    """Контракт персистентного кэша спецификаций биржевых инструментов."""

    def is_stale(self) -> bool: ...
    def load_payload(self) -> Optional[Dict[str, Any]]: ...
    def save_payload(self, payload: Dict[str, Any]) -> None: ...


class AnalyticsStorePort(Protocol):
    """Контракт хранилища аналитики циклов, CSV-леджера и слепков эквити."""

    @property
    def ledger_path(self) -> Path: ...

    @property
    def images_dir(self) -> Path: ...

    def load_state(self) -> Optional[Dict[str, Any]]: ...
    def save_state(self, state: Dict[str, Any]) -> None: ...
    def append_cycle_row(self, rec: CycleRecord, equity_after: float) -> None: ...
    def read_ledger_equity_points(self) -> List[Tuple[int, float]]: ...
    def record_equity_snapshot(
        self, scope_id: str, current_equity: float, now_ms: Optional[int] = None, force: bool = False
    ) -> bool: ...
    def extract_equity_series(
        self,
        scope_id: str,
        start_balance: float,
        current_equity: float,
        start_ts_ms: Optional[int] = None,
        ledger_points: Optional[List[Tuple[int, float]]] = None,
    ) -> Tuple[List[datetime], List[float]]: ...


class AnalyticsPort(Protocol):
    """Контракт сервиса аналитики для FSM и Runtime."""

    @property
    def state(self) -> Dict[str, Any]: ...

    @property
    def ledger_path(self) -> Path: ...

    def has_cycle(self, cycle_id: str) -> bool: ...
    def record_completed_cycle(self, record: CycleRecord, current_equity_usd: float) -> bool: ...
    def update_active_grids(
        self,
        active_states: Sequence[GridPositionState],
        last_prices: Dict[str, float],
        current_equity_usd: float,
    ) -> None: ...
    def on_live_tick(self, current_equity_usd: float, has_active_grids: bool) -> None: ...
    def flush(self) -> None: ...


class RuntimeControlPort(Protocol):
    """Узкий контракт управления для Telegram UI (TG не имеет доступа к FSM/API/STORAGE)."""

    def start_trading(self, persist_app_cfg: bool = True) -> bool: ...
    def stop_trading(self, persist_app_cfg: bool = True) -> bool: ...
    def get_status_snapshot(self) -> StatusSnapshot: ...
    def get_primary_analytics_state(self) -> Optional[Dict[str, Any]]: ...
    def get_primary_ledger_path(self) -> Optional[Path]: ...
    def generate_primary_equity_chart(self) -> Optional[Path]: ...
    def get_backup_exporter(self) -> Optional[BackupExportPort]: ...
