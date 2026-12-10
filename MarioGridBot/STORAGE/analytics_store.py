# Path: MarioGridBot/STORAGE/analytics_store.py
# Role: Реализация AnalyticsStorePort — дисковое хранилище analytics_*.json, cycles_ledger_*.csv и слепков эквити

from __future__ import annotations

import csv
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from MarioGridBot.CORE.models import CycleRecord
from MarioGridBot.STORAGE.json_io import atomic_write_json, read_json_safe


class JsonCsvAnalyticsStore:
    """
    Изолированный слой хранения аналитики (JSON + CSV + кэш 5-минутных слепков эквити).
    Не содержит расчётной бизнес-логики (WR, PF, MaxDD) — только персистентность и чтение рядов.
    """

    _CSV_HEADER = [
        "CycleID", "OpenUTC", "CloseUTC", "Symbol", "Side", "GridMode", "ZoneMode",
        "EntryPrice", "ExitPrice", "BudgetUSD", "GridFills",
        "GrossPnLUSD", "FeesUSD", "FundingUSD", "NetPnLUSD", "ExitReason", "EquityUSD",
    ]

    def __init__(
        self,
        slot_id: str,
        storage_dir: Path,
        snapshot_interval_sec: int,
        snapshot_retention_days: float,
    ):
        self.slot_id = str(slot_id)
        self.storage_dir = Path(storage_dir)
        self.stats_dir = self.storage_dir / "STATS"
        self.ledgers_dir = self.storage_dir / "LEDGERS"
        self._images_dir = self.storage_dir / "images"
        self.stats_dir.mkdir(parents=True, exist_ok=True)
        self.ledgers_dir.mkdir(parents=True, exist_ok=True)
        self._images_dir.mkdir(parents=True, exist_ok=True)

        self.json_path = self.stats_dir / f"analytics_{self.slot_id}.json"
        self._ledger_path = self.ledgers_dir / f"cycles_ledger_{self.slot_id}.csv"
        self._snapshot_file = self.stats_dir / "equity_snapshots_cache.json"
        self._interval_sec = max(1, int(snapshot_interval_sec))
        self._retention_days = max(0.01, float(snapshot_retention_days))
        self._snapshots: Dict[str, List[List[Any]]] = self._load_snapshots()

    @property
    def ledger_path(self) -> Path:
        return self._ledger_path

    @property
    def images_dir(self) -> Path:
        return self._images_dir

    def load_state(self) -> Optional[Dict[str, Any]]:
        return read_json_safe(self.json_path)

    def save_state(self, state: Dict[str, Any]) -> None:
        atomic_write_json(self.json_path, state)

    def append_cycle_row(self, rec: CycleRecord, equity_after: float) -> None:
        is_new = not self._ledger_path.exists()
        o_str = datetime.fromtimestamp(rec.opened_ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        c_str = datetime.fromtimestamp(rec.closed_ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        with self._ledger_path.open("a", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh, delimiter=";")
            if is_new:
                w.writerow(self._CSV_HEADER)
            w.writerow(
                [
                    rec.cycle_id, o_str, c_str, rec.symbol, rec.side, rec.grid_mode, rec.zone_ratio_mode,
                    round(rec.entry_price, 6), round(rec.exit_price, 6), round(rec.allocated_notional_usd, 2),
                    int(rec.grid_fills_count), round(rec.gross_pnl_usd, 4), round(rec.fees_usd, 4),
                    round(rec.funding_usd, 4), round(rec.net_pnl_usd, 4), rec.exit_reason, round(equity_after, 4),
                ]
            )

    def read_ledger_equity_points(self) -> List[Tuple[int, float]]:
        if not self._ledger_path.exists():
            return []
        pts: List[Tuple[int, float]] = []
        try:
            with self._ledger_path.open("r", encoding="utf-8", newline="") as fh:
                for r in csv.DictReader(fh, delimiter=";"):
                    c_str = (r.get("CloseUTC") or "").strip()
                    eq_s = (r.get("EquityUSD") or "").strip()
                    if not c_str or not eq_s:
                        continue
                    dt = datetime.strptime(c_str, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
                    pts.append((int(dt.timestamp() * 1000), float(eq_s)))
        except Exception:
            return []
        return sorted(pts, key=lambda x: x[0])

    # -------------------- Персистентные слепки траектории эквити --------------------

    def _load_snapshots(self) -> Dict[str, List[List[Any]]]:
        raw = read_json_safe(self._snapshot_file)
        if not raw:
            return {}
        return {str(k): v for k, v in raw.items() if isinstance(v, list)}

    def _trim_snapshots(self, items: List[List[Any]], ref_now_ms: int) -> List[List[Any]]:
        retention_ms = max(self._interval_sec * 2000, int(self._retention_days * 86_400_000.0))
        cutoff_ms = int(ref_now_ms) - retention_ms
        clean: List[List[Any]] = []
        for it in items:
            if isinstance(it, (list, tuple)) and len(it) >= 2:
                try:
                    ts, eq = int(it[0]), round(float(it[1]), 4)
                    if ts >= cutoff_ms:
                        clean.append([ts, eq])
                except (ValueError, TypeError):
                    continue
        clean.sort(key=lambda x: x[0])
        return clean

    def record_equity_snapshot(
        self,
        scope_id: str,
        current_equity: float,
        now_ms: Optional[int] = None,
        force: bool = False,
    ) -> bool:
        key = str(scope_id).strip()
        ts = int(now_ms if now_ms is not None else time.time() * 1000)
        eq_val = round(max(0.0, float(current_equity)), 4)
        step_ms = self._interval_sec * 1000

        bucket = self._snapshots.get(key)
        if bucket and not force and (ts - int(bucket[-1][0])) < step_ms:
            return False

        updated = list(bucket) if bucket else []
        if updated and int(updated[-1][0]) == ts:
            updated[-1] = [ts, eq_val]
        else:
            updated.append([ts, eq_val])

        self._snapshots[key] = self._trim_snapshots(updated, ref_now_ms=ts)
        atomic_write_json(self._snapshot_file, self._snapshots)
        return True

    def extract_equity_series(
        self,
        scope_id: str,
        start_balance: float,
        current_equity: float,
        start_ts_ms: Optional[int] = None,
        ledger_points: Optional[List[Tuple[int, float]]] = None,
    ) -> Tuple[List[datetime], List[float]]:
        now_ms = int(time.time() * 1000)
        merged: Dict[int, float] = {}
        for p in self._trim_snapshots(self._snapshots.get(str(scope_id), []), ref_now_ms=now_ms):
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
