# Path: MarioGridBot/ANALYTICS/grid_analytics.py
# Role: Минималистичная идемпотентная аналитика сеточных циклов (JSON + CSV, дедупликация по cycle_id, трекинг эквити)

from __future__ import annotations

import csv
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

from MarioGridBot.ANALYTICS.equity_trajectory import EquitySnapshotStore
from MarioGridBot.CORE.models import CycleRecord, GridPositionState
from MarioGridBot.CORE.runtime_state_store import atomic_write_json


class GridAnalyticsManager:
    """
    Хранит только необходимый минимум аналитики для отчёта и графика эквити:
    - ANALYTICS/STATS/analytics_<slot_id>.json
    - ANALYTICS/LEDGERS/cycles_ledger_<slot_id>.csv
    - ANALYTICS/STATS/equity_snapshots_cache.json
    Гарантирует идемпотентную запись циклов через recorded_cycle_ids.
    """

    _CSV_HEADER = [
        "CycleID", "OpenUTC", "CloseUTC", "Symbol", "Side", "GridMode", "ZoneMode",
        "EntryPrice", "ExitPrice", "BudgetUSD", "GridFills",
        "GrossPnLUSD", "FeesUSD", "FundingUSD", "NetPnLUSD", "ExitReason", "EquityUSD",
    ]

    def __init__(
        self,
        slot_id: str,
        strategy_id: str,
        start_balance_usd: float,
        storage_dir: Path,
        symbols: Sequence[str],
        snapshot_interval_sec: int,
        snapshot_retention_days: float,
        extrema_flush_sec: float,
    ):
        self.slot_id = str(slot_id)
        self.strategy_id = str(strategy_id)
        self.start_balance_usd = float(start_balance_usd)
        self.storage_dir = Path(storage_dir)
        self.stats_dir = self.storage_dir / "STATS"
        self.ledgers_dir = self.storage_dir / "LEDGERS"
        self.images_dir = self.storage_dir / "images"
        self.stats_dir.mkdir(parents=True, exist_ok=True)
        self.ledgers_dir.mkdir(parents=True, exist_ok=True)
        self.images_dir.mkdir(parents=True, exist_ok=True)

        self.json_path = self.stats_dir / f"analytics_{self.slot_id}.json"
        self.ledger_path = self.ledgers_dir / f"cycles_ledger_{self.slot_id}.csv"
        self.snapshot_store = EquitySnapshotStore(
            self.stats_dir / "equity_snapshots_cache.json",
            interval_sec=snapshot_interval_sec,
            retention_days=snapshot_retention_days,
        )
        self.extrema_flush_sec = float(extrema_flush_sec)
        self._last_extrema_flush_mono: float = 0.0
        self.state: Dict[str, Any] = self._load_or_init(list(symbols))

    @staticmethod
    def _empty_coin() -> Dict[str, Any]:
        return {
            "cycles": 0,
            "wins": 0,
            "grid_fills": 0,
            "net_pnl_usd": 0.0,
            "fees_usd": 0.0,
            "sl_count": 0,
        }

    def _load_or_init(self, symbols: List[str]) -> Dict[str, Any]:
        now_ms = int(time.time() * 1000)
        if self.json_path.exists():
            try:
                loaded = json.loads(self.json_path.read_text(encoding="utf-8"))
                if isinstance(loaded, dict) and "start_balance_usd" in loaded:
                    loaded.setdefault("recorded_cycle_ids", [])
                    loaded.setdefault("active_grids_detail", [])
                    loaded.setdefault("exit_reasons", {})
                    loaded.setdefault("per_coin", {})
                    for sym in symbols:
                        loaded["per_coin"].setdefault(sym.upper(), self._empty_coin())
                    return loaded
            except Exception:
                pass
        return {
            "slot_id": self.slot_id,
            "strategy_id": self.strategy_id,
            "started_ts_ms": now_ms,
            "updated_ts_ms": now_ms,
            "start_balance_usd": self.start_balance_usd,
            "current_equity_usd": self.start_balance_usd,
            "realized_pnl_usd": 0.0,
            "unrealized_pnl_usd": 0.0,
            "net_pnl_usd": 0.0,
            "roi_pct": 0.0,
            "peak_equity_usd": self.start_balance_usd,
            "peak_equity_ts_ms": now_ms,
            "min_equity_usd": self.start_balance_usd,
            "max_drawdown_usd": 0.0,
            "max_drawdown_pct": 0.0,
            "cycles_total": 0,
            "winning_cycles": 0,
            "losing_cycles": 0,
            "winrate_pct": 0.0,
            "gross_wins_usd": 0.0,
            "gross_losses_usd": 0.0,
            "profit_factor": 0.0,
            "grid_fills_total": 0,
            "total_fees_usd": 0.0,
            "total_funding_usd": 0.0,
            "open_long_grids": 0,
            "open_short_grids": 0,
            "exit_reasons": {},
            "recorded_cycle_ids": [],
            "active_grids_detail": [],
            "per_coin": {s.upper(): self._empty_coin() for s in symbols},
        }

    def has_cycle(self, cycle_id: str) -> bool:
        return str(cycle_id) in set(self.state["recorded_cycle_ids"])

    def record_completed_cycle(self, record: CycleRecord, current_equity_usd: float) -> bool:
        """Идемпотентно фиксирует завершённый цикл сетки (повторный cycle_id возвращает False)."""
        if self.has_cycle(record.cycle_id):
            return False

        st = self.state
        recorded_ids: List[str] = st["recorded_cycle_ids"]
        recorded_ids.append(record.cycle_id)
        if len(recorded_ids) > 2000:
            del recorded_ids[:-2000]

        st["cycles_total"] += 1
        st["grid_fills_total"] += int(record.grid_fills_count)
        st["realized_pnl_usd"] = round(float(st["realized_pnl_usd"]) + record.net_pnl_usd, 4)
        st["total_fees_usd"] = round(float(st["total_fees_usd"]) + abs(record.fees_usd), 4)
        st["total_funding_usd"] = round(float(st["total_funding_usd"]) + record.funding_usd, 4)

        if record.net_pnl_usd > 0.0:
            st["winning_cycles"] += 1
            st["gross_wins_usd"] = round(float(st["gross_wins_usd"]) + record.net_pnl_usd, 4)
        else:
            st["losing_cycles"] += 1
            st["gross_losses_usd"] = round(float(st["gross_losses_usd"]) + abs(record.net_pnl_usd), 4)

        st["winrate_pct"] = round((st["winning_cycles"] / st["cycles_total"]) * 100.0, 2)
        gl = float(st["gross_losses_usd"])
        gw = float(st["gross_wins_usd"])
        st["profit_factor"] = round(gw / gl, 2) if gl > 0.0 else (999.0 if gw > 0.0 else 0.0)

        ex = st["exit_reasons"]
        ex[record.exit_reason] = int(ex.get(record.exit_reason, 0)) + 1

        coin = st["per_coin"].setdefault(record.symbol.upper(), self._empty_coin())
        coin["cycles"] += 1
        if record.net_pnl_usd > 0.0:
            coin["wins"] += 1
        coin["grid_fills"] += int(record.grid_fills_count)
        coin["net_pnl_usd"] = round(float(coin["net_pnl_usd"]) + record.net_pnl_usd, 4)
        coin["fees_usd"] = round(float(coin["fees_usd"]) + abs(record.fees_usd), 4)
        if record.exit_reason == "STOP_LOSS":
            coin["sl_count"] += 1

        self._update_equity_extrema(current_equity_usd, now_ms=record.closed_ts_ms)
        self.snapshot_store.record_snapshot(self.slot_id, current_equity_usd, now_ms=record.closed_ts_ms, force=True)
        self._append_csv_row(record, current_equity_usd)
        self.flush()
        return True

    def update_active_grids(
        self,
        active_states: Sequence[GridPositionState],
        last_prices: Dict[str, float],
        current_equity_usd: float,
    ) -> None:
        st = self.state
        longs = 0
        shorts = 0
        total_unr = 0.0
        details: List[Dict[str, Any]] = []

        for gs in active_states:
            if gs.side == "LONG":
                longs += 1
            else:
                shorts += 1
            px = last_prices.get(gs.symbol, gs.avg_entry_price or gs.entry_price or 0.0)
            unr = 0.0
            if gs.in_position and gs.avg_entry_price is not None and px > 0.0:
                unr = (
                    (px - gs.avg_entry_price) * gs.position_qty
                    if gs.side == "LONG"
                    else (gs.avg_entry_price - px) * gs.position_qty
                )
            total_unr += unr
            open_lim = sum(1 for lvl in gs.levels if lvl.status == "OPEN")
            details.append(
                {
                    "symbol": gs.symbol,
                    "side": gs.side,
                    "lifecycle": gs.lifecycle.value,
                    "entry_price": gs.entry_price,
                    "avg_entry_price": gs.avg_entry_price,
                    "cur_price": px,
                    "position_qty": gs.position_qty,
                    "lower_price": gs.lower_price,
                    "upper_price": gs.upper_price,
                    "stop_loss_price": gs.stop_loss_price,
                    "cur_grid_index": gs.cur_grid_index,
                    "total_levels": len(gs.levels),
                    "open_limits": open_lim,
                    "grid_fills_count": gs.grid_fills_count,
                    "unrealized_pnl_usd": round(unr, 4),
                    "grid_mode": gs.grid_mode,
                    "zone_ratio_mode": gs.zone_ratio_mode,
                }
            )

        st["open_long_grids"] = longs
        st["open_short_grids"] = shorts
        st["unrealized_pnl_usd"] = round(total_unr, 4)
        st["active_grids_detail"] = details
        self._update_equity_extrema(current_equity_usd)

    def on_live_tick(self, current_equity_usd: float, has_active_grids: bool) -> None:
        now_ms = int(time.time() * 1000)
        if has_active_grids:
            prev_peak = float(self.state["peak_equity_usd"])
            prev_min = float(self.state["min_equity_usd"])
            self._update_equity_extrema(current_equity_usd, now_ms=now_ms)
            if float(self.state["peak_equity_usd"]) > prev_peak or float(self.state["min_equity_usd"]) < prev_min:
                now_m = time.monotonic()
                if (now_m - self._last_extrema_flush_mono) >= self.extrema_flush_sec:
                    self._last_extrema_flush_mono = now_m
                    self.flush()
        self.snapshot_store.record_snapshot(self.slot_id, current_equity_usd, now_ms=now_ms, force=False)

    def _update_equity_extrema(self, current_equity_usd: float, now_ms: Optional[int] = None) -> None:
        st = self.state
        ts = int(now_ms if now_ms is not None else time.time() * 1000)
        eq = max(0.0, float(current_equity_usd))
        st["current_equity_usd"] = round(eq, 4)
        st["net_pnl_usd"] = round(eq - self.start_balance_usd, 4)
        st["roi_pct"] = (
            round(((eq - self.start_balance_usd) / self.start_balance_usd) * 100.0, 2)
            if self.start_balance_usd > 0.0
            else 0.0
        )
        if eq > float(st["peak_equity_usd"]):
            st["peak_equity_usd"] = round(eq, 4)
            st["peak_equity_ts_ms"] = ts
        if eq < float(st["min_equity_usd"]):
            st["min_equity_usd"] = round(eq, 4)
        peak = float(st["peak_equity_usd"])
        dd_usd = max(0.0, peak - eq)
        dd_pct = (dd_usd / peak) * 100.0 if peak > 0.0 else 0.0
        if dd_usd > float(st["max_drawdown_usd"]):
            st["max_drawdown_usd"] = round(dd_usd, 4)
        if dd_pct > float(st["max_drawdown_pct"]):
            st["max_drawdown_pct"] = round(dd_pct, 2)
        st["updated_ts_ms"] = ts

    def read_ledger_equity_points(self) -> List[Tuple[int, float]]:
        if not self.ledger_path.exists():
            return []
        pts: List[Tuple[int, float]] = []
        try:
            with self.ledger_path.open("r", encoding="utf-8", newline="") as fh:
                reader = csv.DictReader(fh, delimiter=";")
                for r in reader:
                    c_str = (r.get("CloseUTC") or "").strip()
                    eq_s = (r.get("EquityUSD") or "").strip()
                    if not c_str or not eq_s:
                        continue
                    dt = datetime.strptime(c_str, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
                    pts.append((int(dt.timestamp() * 1000), float(eq_s)))
        except Exception:
            return []
        return sorted(pts, key=lambda x: x[0])

    def _append_csv_row(self, rec: CycleRecord, equity_after: float) -> None:
        is_new = not self.ledger_path.exists()
        o_str = datetime.fromtimestamp(rec.opened_ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        c_str = datetime.fromtimestamp(rec.closed_ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        with self.ledger_path.open("a", newline="", encoding="utf-8") as fh:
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

    def flush(self) -> None:
        atomic_write_json(self.json_path, self.state)
