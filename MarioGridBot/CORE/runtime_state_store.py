# Path: MarioGridBot/CORE/runtime_state_store.py
# Role: Пер-символьное атомарное хранилище рантайма {LONG, SHORT} на диске (JSON), ресторация и экспорт бэкапа

from __future__ import annotations

import datetime
import json
import os
import time
from pathlib import Path
from typing import Any, Dict, Iterable, Optional

from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.models import GridPositionState, SideType


def atomic_write_json(path: Path, payload: Dict[str, Any]) -> None:
    """Атомарная запись JSON на диск (temp -> os.replace) с защитой от повреждения файла при краше."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp_path, path)


class RuntimeStateStore:
    """
    Хранит прозрачный рантайм каждой монеты в CFG/runtime/<slot_id>/<symbol>.json:
    {
        "symbol": "SOLUSDT",
        "slot_id": "markov_grid_main",
        "LONG": { ... GridPositionState с явными ценами всех уровней и cur_grid_index ... },
        "SHORT": { ... GridPositionState с явными ценами всех уровней и cur_grid_index ... },
        "last_updated_ts_ms": 1700000000000
    }
    Обеспечивает доступ к кишкам рантайма оператору и точную ресторацию сетки после рестарта.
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
        if not path.exists():
            atomic_write_json(path, default_meta)
            return default_meta
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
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
        """Загружает {SYMBOL: {'LONG': GridPositionState, 'SHORT': GridPositionState}} с диска."""
        out: Dict[str, Dict[SideType, GridPositionState]] = {}
        for raw_sym in symbols:
            sym = raw_sym.upper().strip()
            path = self.symbol_path(slot_id, sym)
            default_pair: Dict[SideType, GridPositionState] = {
                "LONG": GridPositionState(symbol=sym, side="LONG"),
                "SHORT": GridPositionState(symbol=sym, side="SHORT"),
            }
            if not path.exists():
                out[sym] = default_pair
                self.save_symbol_states(slot_id, sym, default_pair)
                continue
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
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
        now_ms = int(time.time() * 1000)
        payload = {
            "symbol": sym,
            "slot_id": str(slot_id),
            "LONG": pair["LONG"].to_dict(),
            "SHORT": pair["SHORT"].to_dict(),
            "last_updated_ts_ms": now_ms,
        }
        atomic_write_json(self.symbol_path(slot_id, sym), payload)

    def export_backup(self, output_dir: Optional[Path] = None) -> Path:
        """Собирает все пер-символьные файлы рантайма в один читаемый JSON-бэкап для Telegram."""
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
                    try:
                        slot_data[jf.stem] = json.loads(jf.read_text(encoding="utf-8"))
                        if not jf.stem.startswith("_"):
                            total_symbols += 1
                    except Exception as exc:
                        self.logger.warning(f"Backup skip unreadable {jf}: {exc}")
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
        ts_str = now.strftime("%Y%m%d_%H%M%S")
        backup_file = target_dir / f"runtime_backup_{ts_str}.json"
        latest_file = target_dir / "runtime_backup_latest.json"
        atomic_write_json(backup_file, payload)
        atomic_write_json(latest_file, payload)
        return backup_file
