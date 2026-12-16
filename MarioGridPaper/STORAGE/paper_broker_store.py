# Path: MarioGridPaper/STORAGE/paper_broker_store.py
# Role: Атомарное JSON-хранилище виртуального стакана, HEDGE-позиций и истории сделок PaperGridBroker (для честного рестарта)

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List, Optional

from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.STORAGE.json_io import atomic_write_json, read_json_safe


class PaperBrokerStore:
    """
    Сохраняет и восстанавливает состояние PaperGridBroker по каждому slot_id:
    - активные виртуальные HEDGE-позиции (LONG/SHORT);
    - открытые виртуальные LIMIT-ордера с точными orderId и ценами;
    - журнал исполненных сделок (для расчёта точного PnL и комиссий циклов).
    """

    def __init__(self, broker_dir: Path, max_trades_retained: int = 5000):
        self.broker_dir = Path(broker_dir)
        self.broker_dir.mkdir(parents=True, exist_ok=True)
        self.max_trades_retained = max(200, int(max_trades_retained))
        self.logger = UnifiedLogger("PaperBrokerStore")

    def _slot_file(self, slot_id: str) -> Path:
        safe = "".join(ch if ch.isalnum() or ch in ("_", "-") else "_" for ch in slot_id)
        return self.broker_dir / f"{safe}.json"

    def load(self, slot_id: str) -> Dict[str, Any]:
        default_state: Dict[str, Any] = {
            "slot_id": slot_id,
            "next_order_id": 100_000,
            "next_trade_id": 1,
            "positions": {},
            "open_orders": {},
            "trades": [],
            "funding_events": [],
            "applied_funding_ts": {},
        }
        path = self._slot_file(slot_id)
        raw = read_json_safe(path)
        if not isinstance(raw, dict):
            return default_state
        return {
            "slot_id": slot_id,
            "next_order_id": int(raw.get("next_order_id", 100_000) or 100_000),
            "next_trade_id": int(raw.get("next_trade_id", 1) or 1),
            "positions": raw.get("positions", {}) if isinstance(raw.get("positions"), dict) else {},
            "open_orders": raw.get("open_orders", {}) if isinstance(raw.get("open_orders"), dict) else {},
            "trades": raw.get("trades", []) if isinstance(raw.get("trades"), list) else [],
            "funding_events": raw.get("funding_events", []) if isinstance(raw.get("funding_events"), list) else [],
            "applied_funding_ts": (
                raw.get("applied_funding_ts", {}) if isinstance(raw.get("applied_funding_ts"), dict) else {}
            ),
        }

    def save(
        self,
        slot_id: str,
        next_order_id: int,
        next_trade_id: int,
        positions: Dict[str, Dict[str, float]],
        open_orders: Dict[int, Dict[str, Any]],
        trades: List[Dict[str, Any]],
        funding_events: Optional[List[Dict[str, Any]]] = None,
        applied_funding_ts: Optional[Dict[str, int]] = None,
    ) -> None:
        trimmed_trades = trades[-self.max_trades_retained :] if len(trades) > self.max_trades_retained else trades
        f_list = list(funding_events) if funding_events is not None else []
        if len(f_list) > self.max_trades_retained:
            f_list = f_list[-self.max_trades_retained :]
        payload = {
            "slot_id": slot_id,
            "next_order_id": int(next_order_id),
            "next_trade_id": int(next_trade_id),
            "positions": positions,
            "open_orders": {str(oid): dict(order) for oid, order in open_orders.items()},
            "trades": trimmed_trades,
            "funding_events": f_list,
            "applied_funding_ts": dict(applied_funding_ts) if applied_funding_ts is not None else {},
        }
        atomic_write_json(self._slot_file(slot_id), payload)
