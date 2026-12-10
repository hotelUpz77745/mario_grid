# Path: MarioGridBot/STORAGE/runtime_store.py
# Role: Реализация RuntimeStateStorePort — пер-символьный атомарный JSON рантайма {LONG, SHORT} и экспорт бэкапа

from __future__ import annotations

import datetime
import time
from pathlib import Path
from typing import Any, Dict, Iterable, Optional

from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.models import GridPositionState, SideType
from MarioGridBot.STORAGE.json_io import atomic_write_json, read_json_safe


class RuntimeStateStore:
    """
    Хранит прозрачный рантайм каждой монеты в CFG/runtime/<slot_id>/<symbol>.json
    (реализует RuntimeStateStorePort и BackupExportPort).
    """

    def __init__(self, runtime_dir: Path):
        self.runtime_dir = Path(runtime_dir)
        self.runtime_dir.mkdir(parents=True, exist_ok=True)
        self.logger = UnifiedLogger("RuntimeStateStore")

    def slot_dir(self, slot_id: str) -> Path:
        return self.runtime_dir / str(slot_id)

    def symbol_path(self, slot_id: str, symbol: str) -> Path:
        return self.slot_dir(slot_id) / f"{symbol.lower().strip()}.json"

    def slot_meta_path(self, slot_id: str) -> Path:
        return self.slot_dir(slot_id) / "_slot_state.json"

    def load_slot_meta(self, slot_id: str, start_balance_usd: float) -> Dict[str, Any]:
        path = self.slot_meta_path(slot_id)
        default_meta = {
            "slot_id": str(slot_id),
            "start_balance_usd": float(start_balance_usd),
            "realized_balance_usd": float(start_balance_usd),
            "last_updated_ts_ms": int(time.time() * 1000),
        }
        raw = read_json_safe(path)
        if raw is None:
            atomic_write_json(path, default_meta)
            return default_meta
        try:
            return {
                "slot_id": str(slot_id),
                "start_balance_usd": float(raw["start_balance_usd"]),
                "realized_balance_usd": float(raw["realized_balance_usd"]),
                "last_updated_ts_ms": int(raw["last_updated_ts_ms"]),
            }
        except Exception as exc:
            self.logger.warning(f"[{slot_id}] Corrupt _slot_state.json ({exc}); resetting to default")
            atomic_write_json(path, default_meta)
            return default_meta

    def save_slot_meta(
        self,
        slot_id: str,
        start_balance_usd: float,
        realized_balance_usd: float,
    ) -> None:
        payload = {
            "slot_id": str(slot_id),
            "start_balance_usd": round(float(start_balance_usd), 6),
            "realized_balance_usd": round(float(realized_balance_usd), 6),
            "last_updated_ts_ms": int(time.time() * 1000),
        }
        atomic_write_json(self.slot_meta_path(slot_id), payload)

    def load_slot_states(
        self,
        slot_id: str,
        symbols: Iterable[str],
    ) -> Dict[str, Dict[SideType, GridPositionState]]:
        out: Dict[str, Dict[SideType, GridPositionState]] = {}
        for raw_sym in symbols:
            sym = raw_sym.upper().strip()
            path = self.symbol_path(slot_id, sym)
            default_pair: Dict[SideType, GridPositionState] = {
                "LONG": GridPositionState(symbol=sym, side="LONG"),
                "SHORT": GridPositionState(symbol=sym, side="SHORT"),
            }
            data = read_json_safe(path)
            if data is None:
                out[sym] = default_pair
                self.save_symbol_states(slot_id, sym, default_pair)
                continue
            try:
                out[sym] = {
                    "LONG": GridPositionState.from_dict(data["LONG"]),
                    "SHORT": GridPositionState.from_dict(data["SHORT"]),
                }
            except Exception as exc:
                self.logger.warning(f"[{slot_id}] Corrupt runtime file {path.name} ({exc}); resetting to default")
                out[sym] = default_pair
                self.save_symbol_states(slot_id, sym, default_pair)
        return out

    def save_symbol_states(
        self,
        slot_id: str,
        symbol: str,
        pair: Dict[SideType, GridPositionState],
    ) -> None:
        sym = symbol.upper().strip()
        payload = {
            "symbol": sym,
            "slot_id": str(slot_id),
            "LONG": pair["LONG"].to_dict(),
            "SHORT": pair["SHORT"].to_dict(),
            "last_updated_ts_ms": int(time.time() * 1000),
        }
        atomic_write_json(self.symbol_path(slot_id, sym), payload)

    def export_backup(self, output_dir: Optional[Path] = None) -> Path:
        target_dir = Path(output_dir) if output_dir is not None else (self.runtime_dir / "_backups")
        target_dir.mkdir(parents=True, exist_ok=True)

        slots_payload: Dict[str, Dict[str, Any]] = {}
        total_symbols = 0
        if self.runtime_dir.exists():
            for item in sorted(self.runtime_dir.iterdir()):
                if not item.is_dir() or item.name.startswith("_"):
                    continue
                slot_data: Dict[str, Any] = {}
                for jf in sorted(item.glob("*.json")):
                    parsed = read_json_safe(jf)
                    if parsed is not None:
                        slot_data[jf.stem] = parsed
                        if not jf.stem.startswith("_"):
                            total_symbols += 1
                slots_payload[item.name] = slot_data

        now = datetime.datetime.now(datetime.timezone.utc)
        payload = {
            "metadata": {
                "created_at_utc": now.isoformat(),
                "total_slots": len(slots_payload),
                "total_symbols": total_symbols,
                "runtime_dir": str(self.runtime_dir),
            },
            "slots": slots_payload,
        }
        backup_file = target_dir / f"runtime_backup_{now.strftime('%Y%m%d_%H%M%S')}.json"
        latest_file = target_dir / "runtime_backup_latest.json"
        atomic_write_json(backup_file, payload)
        atomic_write_json(latest_file, payload)
        return backup_file
