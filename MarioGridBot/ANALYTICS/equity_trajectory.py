# Path: MarioGridBot/ANALYTICS/equity_trajectory.py
# Role: Персистентный кэш периодических слепков эквити для построения графика кривой баланса (matplotlib)

from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from MarioGridBot.CORE.runtime_state_store import atomic_write_json


class EquitySnapshotStore:
    """Хранит 5-минутные слепки эквити в STATS/equity_snapshots_cache.json для построения графика."""

    def __init__(self, cache_file: Path, interval_sec: int, retention_days: float):
        self.cache_file = Path(cache_file)
        self.interval_sec = max(1, int(interval_sec))
        self.retention_days = max(0.01, float(retention_days))
        self._cache: Dict[str, List[List[Any]]] = {}
        self._load_from_disk()

    def _load_from_disk(self) -> None:
        if not self.cache_file.exists():
            return
        try:
            raw = json.loads(self.cache_file.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                self._cache = {
                    str(k): v for k, v in raw.items() if isinstance(v, list)
                }
        except Exception:
            self._cache = {}

    def _save_to_disk(self) -> None:
        try:
            atomic_write_json(self.cache_file, self._cache)
        except Exception:
            pass

    def _trim(self, items: List[List[Any]], ref_now_ms: int) -> List[List[Any]]:
        retention_ms = max(self.interval_sec * 2000, int(self.retention_days * 86_400_000.0))
        cutoff_ms = int(ref_now_ms) - retention_ms
        clean: List[List[Any]] = []
        for it in items:
            if isinstance(it, (list, tuple)) and len(it) >= 2:
                try:
                    ts = int(it[0])
                    eq = round(float(it[1]), 4)
                    if ts >= cutoff_ms:
                        clean.append([ts, eq])
                except (ValueError, TypeError):
                    continue
        clean.sort(key=lambda x: x[0])
        return clean

    def record_snapshot(
        self,
        scope_id: str,
        current_equity: float,
        now_ms: Optional[int] = None,
        force: bool = False,
    ) -> bool:
        key = str(scope_id).strip()
        ts = int(now_ms if now_ms is not None else time.time() * 1000)
        eq_val = round(max(0.0, float(current_equity)), 4)
        step_ms = self.interval_sec * 1000

        bucket = self._cache.get(key)
        if bucket and not force and (ts - int(bucket[-1][0])) < step_ms:
            return False

        updated = list(bucket) if bucket else []
        if updated and int(updated[-1][0]) == ts:
            updated[-1] = [ts, eq_val]
        else:
            updated.append([ts, eq_val])

        self._cache[key] = self._trim(updated, ref_now_ms=ts)
        self._save_to_disk()
        return True

    def extract_series(
        self,
        scope_id: str,
        start_balance: float,
        current_equity: float,
        start_ts_ms: Optional[int] = None,
        ledger_points: Optional[List[Tuple[int, float]]] = None,
    ) -> Tuple[List[datetime], List[float]]:
        now_ms = int(time.time() * 1000)
        merged: Dict[int, float] = {}
        for p in self._trim(self._cache.get(str(scope_id), []), ref_now_ms=now_ms):
            merged[int(p[0])] = round(float(p[1]), 4)
        if ledger_points:
            for l_ts, l_eq in ledger_points:
                merged.setdefault(int(l_ts), round(float(l_eq), 4))

        pts = sorted(merged.items(), key=lambda x: x[0])
        start_b = round(float(start_balance), 4)
        cur_eq = round(max(0.0, float(current_equity)), 4)

        if not pts:
            s_ts = start_ts_ms if (start_ts_ms is not None and start_ts_ms < now_ms) else (now_ms - 60_000)
            pts = [(s_ts, start_b), (now_ms, cur_eq)]
        else:
            if start_ts_ms is not None and start_ts_ms < pts[0][0]:
                pts.insert(0, (start_ts_ms, start_b))
            elif abs(pts[0][1] - start_b) > 1e-4:
                pts.insert(0, (pts[0][0] - 60_000, start_b))
            if now_ms > pts[-1][0]:
                pts.append((now_ms, cur_eq))
            else:
                pts[-1] = (pts[-1][0], cur_eq)

        times = [datetime.fromtimestamp(t / 1000.0, tz=timezone.utc).replace(tzinfo=None) for t, _ in pts]
        balances = [v for _, v in pts]
        return times, balances
