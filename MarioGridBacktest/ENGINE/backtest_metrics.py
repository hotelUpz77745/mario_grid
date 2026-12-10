# Path: MarioGridBacktest/ENGINE/backtest_metrics.py
# Role: In-memory хранилище рантайма (InMemoryRuntimeStore) и коллектор метрик/эквити (BacktestMetricsCollector) для бэктеста

from __future__ import annotations

import datetime
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from MarioGridBot.CORE.models import CycleRecord, GridPositionState, SideType


class InMemoryRuntimeStore:
    """Нулевая запись на диск для высокоскоростного бэктеста (реализует RuntimeStateStorePort)."""

    def __init__(self) -> None:
        self._meta: Dict[str, Dict[str, float]] = {}
        self._states: Dict[Tuple[str, str], Dict[SideType, GridPositionState]] = {}

    def load_slot_meta(self, slot_id: str, start_balance_usd: float) -> Dict[str, Any]:
        return dict(
            self._meta.setdefault(
                slot_id,
                {"start_balance_usd": float(start_balance_usd), "realized_balance_usd": float(start_balance_usd)},
            )
        )

    def save_slot_meta(self, slot_id: str, start_balance_usd: float, realized_balance_usd: float) -> None:
        self._meta[slot_id] = {
            "start_balance_usd": float(start_balance_usd),
            "realized_balance_usd": float(realized_balance_usd),
        }

    def load_slot_states(self, slot_id: str, symbols: Iterable[str]) -> Dict[str, Dict[SideType, GridPositionState]]:
        out: Dict[str, Dict[SideType, GridPositionState]] = {}
        for s in symbols:
            sym = s.upper().strip()
            out[sym] = self._states.setdefault(
                (slot_id, sym),
                {"LONG": GridPositionState(symbol=sym, side="LONG"), "SHORT": GridPositionState(symbol=sym, side="SHORT")},
            )
        return out

    def save_symbol_states(self, slot_id: str, symbol: str, pair: Dict[SideType, GridPositionState]) -> None:
        self._states[(slot_id, symbol.upper().strip())] = pair

    def export_backup(self, output_dir: Optional[Path] = None) -> Path:
        raise NotImplementedError("InMemoryRuntimeStore does not export disk backups")


class BacktestMetricsCollector:
    """In-memory коллектор метрик и кривой эквити для бэктеста (реализует AnalyticsPort без дисковых записей)."""

    def __init__(self, slot_id: str, strategy_id: str, start_balance_usd: float, symbols: Sequence[str]):
        self.slot_id = slot_id
        self.strategy_id = strategy_id
        self.start_balance_usd = float(start_balance_usd)
        self.symbols = [s.upper().strip() for s in symbols]
        self.cycles: List[CycleRecord] = []
        self._cycle_ids: set[str] = set()
        self.equity_points: List[Tuple[int, float]] = []

        self.peak_equity_usd: float = self.start_balance_usd
        self.min_equity_usd: float = self.start_balance_usd
        self.max_dd_usd: float = 0.0
        self.max_dd_pct: float = 0.0
        self._state: Dict[str, Any] = {"slot_id": slot_id, "strategy_id": strategy_id}

    @property
    def state(self) -> Dict[str, Any]:
        return self._state

    @property
    def ledger_path(self) -> Path:
        return Path(".")

    def has_cycle(self, cycle_id: str) -> bool:
        return cycle_id in self._cycle_ids

    def record_equity_point(self, ts_ms: int, equity_usd: float) -> None:
        eq = float(equity_usd)
        if eq > self.peak_equity_usd:
            self.peak_equity_usd = eq
        if eq < self.min_equity_usd:
            self.min_equity_usd = eq
        dd_usd = max(0.0, self.peak_equity_usd - eq)
        dd_pct = (dd_usd / self.peak_equity_usd * 100.0) if self.peak_equity_usd > 0.0 else 0.0
        if dd_usd > self.max_dd_usd:
            self.max_dd_usd = dd_usd
        if dd_pct > self.max_dd_pct:
            self.max_dd_pct = dd_pct
        self.equity_points.append((int(ts_ms), round(eq, 4)))

    def record_completed_cycle(self, record: CycleRecord, current_equity_usd: float) -> bool:
        if record.cycle_id in self._cycle_ids:
            return False
        self._cycle_ids.add(record.cycle_id)
        self.cycles.append(record)
        self.record_equity_point(record.closed_ts_ms, current_equity_usd)
        return True

    def update_active_grids(
        self,
        active_states: Sequence[GridPositionState],
        last_prices: Dict[str, float],
        current_equity_usd: float,
    ) -> None:
        _ = active_states, last_prices, current_equity_usd

    def on_live_tick(self, current_equity_usd: float, has_active_grids: bool) -> None:
        _ = current_equity_usd, has_active_grids

    def flush(self) -> None:
        return

    def build_summary(
        self,
        *,
        end_equity_usd: float,
        realized_balance_usd: float,
        open_grids_count: int,
        total_ticks_scanned: int,
        event_ticks_processed: int,
        period_days: int,
    ) -> Dict[str, Any]:
        n = len(self.cycles)
        wins = [c for c in self.cycles if c.net_pnl_usd > 0.0]
        losses = [c for c in self.cycles if c.net_pnl_usd <= 0.0]
        gross_win = sum(c.net_pnl_usd for c in wins)
        gross_loss = abs(sum(c.net_pnl_usd for c in losses))
        pf = (gross_win / gross_loss) if gross_loss > 0.0 else (99.9 if gross_win > 0.0 else 0.0)
        wr_pct = (len(wins) / n * 100.0) if n > 0 else 0.0
        net_pnl = end_equity_usd - self.start_balance_usd
        roi_pct = (net_pnl / self.start_balance_usd * 100.0) if self.start_balance_usd > 0.0 else 0.0

        fees_total = sum(c.fees_usd for c in self.cycles)
        funding_total = sum(c.funding_usd for c in self.cycles)
        grid_fills_total = sum(c.grid_fills_count for c in self.cycles)
        rebuilds_total = sum(c.rebuilds_count for c in self.cycles)
        hold_hours = [max(0.0, (c.closed_ts_ms - c.opened_ts_ms) / 3_600_000.0) for c in self.cycles]

        # Аналитика среднего Edge одного полного цикла и декомпозиция Trend vs Ping-Pong
        avg_cycle_pnl = (sum(c.net_pnl_usd for c in self.cycles) / n) if n > 0 else 0.0
        avg_win_usd = (gross_win / len(wins)) if wins else 0.0
        avg_loss_usd = (-gross_loss / len(losses)) if losses else 0.0
        payoff_ratio = (avg_win_usd / abs(avg_loss_usd)) if abs(avg_loss_usd) > 1e-9 else 0.0

        roi_samples = [
            (c.net_pnl_usd / c.allocated_notional_usd) * 100.0
            for c in self.cycles
            if c.allocated_notional_usd > 0.0
        ]
        r_samples = [
            (c.net_pnl_usd / c.initial_sl_risk_usd)
            for c in self.cycles
            if c.initial_sl_risk_usd > 0.0
        ]
        dir_gross_total = 0.0
        est_hold_fees_total = 0.0
        for c in self.cycles:
            iq = float(c.initial_entry_qty)
            if iq > 0.0:
                dir_gross_total += (
                    ((c.exit_price - c.entry_price) * iq)
                    if c.side == "LONG"
                    else ((c.entry_price - c.exit_price) * iq)
                )
                est_hold_fees_total += (c.entry_price + c.exit_price) * iq * 0.0005
        gross_pnl_total = sum(c.gross_pnl_usd for c in self.cycles)
        pingpong_micro_gross = gross_pnl_total - dir_gross_total
        extra_grid_fees = fees_total - est_hold_fees_total
        net_pingpong_alpha = pingpong_micro_gross - extra_grid_fees

        exit_reasons: Dict[str, int] = {}
        monthly_pnl: Dict[str, float] = {}
        per_coin: Dict[str, Dict[str, Any]] = {
            s: {"cycles": 0, "wins": 0, "fills": 0, "net_pnl_usd": 0.0, "fees_usd": 0.0, "funding_usd": 0.0}
            for s in self.symbols
        }
        for c in self.cycles:
            exit_reasons[c.exit_reason] = exit_reasons.get(c.exit_reason, 0) + 1
            ym = datetime.datetime.fromtimestamp(c.closed_ts_ms / 1000.0, datetime.timezone.utc).strftime("%Y-%m")
            monthly_pnl[ym] = round(monthly_pnl.get(ym, 0.0) + c.net_pnl_usd, 4)
            pc = per_coin.setdefault(
                c.symbol, {"cycles": 0, "wins": 0, "fills": 0, "net_pnl_usd": 0.0, "fees_usd": 0.0, "funding_usd": 0.0}
            )
            pc["cycles"] += 1
            if c.net_pnl_usd > 0.0:
                pc["wins"] += 1
            pc["fills"] += c.grid_fills_count
            pc["net_pnl_usd"] = round(pc["net_pnl_usd"] + c.net_pnl_usd, 4)
            pc["fees_usd"] = round(pc["fees_usd"] + c.fees_usd, 4)
            pc["funding_usd"] = round(pc["funding_usd"] + c.funding_usd, 4)

        months_count = max(1e-6, period_days / 30.4375)
        pos_months = sum(1 for v in monthly_pnl.values() if v > 0.0)
        return {
            "strategy_id": self.strategy_id,
            "start_balance_usd": round(self.start_balance_usd, 2),
            "end_equity_usd": round(end_equity_usd, 2),
            "realized_balance_usd": round(realized_balance_usd, 2),
            "net_pnl_usd": round(net_pnl, 2),
            "roi_pct": round(roi_pct, 2),
            "max_dd_pct": round(self.max_dd_pct, 2),
            "max_dd_usd": round(self.max_dd_usd, 2),
            "min_equity_usd": round(self.min_equity_usd, 2),
            "cycles": n,
            "cycles_per_month": round(n / months_count, 1),
            "grid_fills_total": grid_fills_total,
            "rebuilds_total": rebuilds_total,
            "wr_pct": round(wr_pct, 2),
            "pf": round(pf, 2),
            "avg_cycle_pnl_usd": round(avg_cycle_pnl, 2),
            "avg_cycle_roi_pct": round(sum(roi_samples) / len(roi_samples), 3) if roi_samples else 0.0,
            "avg_r_multiple": round(sum(r_samples) / len(r_samples), 4) if r_samples else 0.0,
            "avg_win_usd": round(avg_win_usd, 2),
            "avg_loss_usd": round(avg_loss_usd, 2),
            "payoff_ratio": round(payoff_ratio, 3),
            "directional_gross_usd": round(dir_gross_total, 2),
            "pingpong_micro_gross_usd": round(pingpong_micro_gross, 2),
            "extra_grid_fees_usd": round(-extra_grid_fees, 2),
            "net_pingpong_alpha_usd": round(net_pingpong_alpha, 2),
            "fees_usd": round(-fees_total, 2),
            "funding_usd": round(funding_total, 2),
            "hold_avg_h": round(sum(hold_hours) / len(hold_hours), 1) if hold_hours else 0.0,
            "hold_max_h": round(max(hold_hours), 1) if hold_hours else 0.0,
            "positive_months": f"{pos_months}/{len(monthly_pnl)}",
            "monthly_pnl_usd": dict(sorted(monthly_pnl.items())),
            "exit_reasons": exit_reasons,
            "open_grids_at_end": open_grids_count,
            "total_ticks_scanned": total_ticks_scanned,
            "event_ticks_processed": event_ticks_processed,
            "per_coin": per_coin,
        }
