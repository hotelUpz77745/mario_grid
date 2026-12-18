# Path: MarioGridBot/ANALYTICS/grid_analytics.py
# Role: Чистая расчётная аналитика циклов сетки (WR, PF, MaxDD, идемпотентность по cycle_id; I/O делегирован AnalyticsStorePort)

from __future__ import annotations

import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

from MarioGridBot.CORE.models import CycleRecord, GridPositionState
from MarioGridBot.CORE.ports import AnalyticsStorePort


class GridAnalyticsManager:
    """
    Чистый расчётный менеджер аналитики (0 прямого json/csv I/O — хранение делегировано AnalyticsStorePort):
    - идемпотентная фиксация циклов по cycle_id;
    - расчёт WR, PF, ROI, Peak/Min Equity, MaxDD и пер-монетной статистики.
    """

    def __init__(
        self,
        slot_id: str,
        strategy_id: str,
        start_balance_usd: float,
        symbols: Sequence[str],
        store: AnalyticsStorePort,
        extrema_flush_sec: float,
        maker_fee_rate: float = 0.0002,
    ):
        self.slot_id = str(slot_id)
        self.strategy_id = str(strategy_id)
        self.start_balance_usd = float(start_balance_usd)
        self.store = store
        self.extrema_flush_sec = float(extrema_flush_sec)
        self.maker_fee_rate = max(0.0, float(maker_fee_rate))
        self._last_extrema_flush_mono: float = 0.0
        self._state: Dict[str, Any] = self._load_or_init(list(symbols))

    @property
    def state(self) -> Dict[str, Any]:
        return self._state

    @property
    def ledger_path(self) -> Path:
        return self.store.ledger_path

    @property
    def images_dir(self) -> Path:
        return self.store.images_dir

    @staticmethod
    def _empty_coin() -> Dict[str, Any]:
        return {
            "cycles": 0, "wins": 0, "peels": 0, "peel_realized_net_usd": 0.0,
            "peel_move_pct_sum": 0.0, "grid_fills": 0, "net_pnl_usd": 0.0, "fees_usd": 0.0, "sl_count": 0,
        }

    @staticmethod
    def _empty_side(symbol: str, side: str) -> Dict[str, Any]:
        return {
            "symbol": symbol,
            "side": side,
            "cycles": 0,
            "wins": 0,
            "peels": 0,
            "peel_realized_net_usd": 0.0,
            "peel_move_pct_sum": 0.0,
            "grid_fills": 0,
            "net_pnl_usd": 0.0,
            "fees_usd": 0.0,
            "sl_count": 0,
        }

    def _load_or_init(self, symbols: List[str]) -> Dict[str, Any]:
        now_ms = int(time.time() * 1000)
        loaded = self.store.load_state()
        if isinstance(loaded, dict) and "start_balance_usd" in loaded:
            loaded.setdefault("recorded_cycle_ids", [])
            loaded.setdefault("active_grids_detail", [])
            loaded.setdefault("exit_reasons", {})
            loaded.setdefault("per_coin", {})
            loaded.setdefault("per_side", {})
            loaded.setdefault("open_realized_grid_gross_usd", 0.0)
            loaded.setdefault("open_accrued_fees_usd", 0.0)
            loaded.setdefault("open_entry_fees_usd", 0.0)
            loaded.setdefault("open_funding_usd_total", 0.0)
            loaded.setdefault("open_realized_grid_pnl_usd", 0.0)
            loaded.setdefault("open_grid_fills_total", 0)
            loaded.setdefault("open_peels_total", 0)
            loaded.setdefault("peels_total", 0)
            loaded.setdefault("peel_realized_net_total", 0.0)
            loaded.setdefault("peel_move_pct_total", 0.0)
            loaded.setdefault("open_peel_realized_net_total", 0.0)
            loaded.setdefault("open_peel_move_pct_total", 0.0)
            for sym in symbols:
                loaded["per_coin"].setdefault(sym.upper(), self._empty_coin())
                for side in ("LONG", "SHORT"):
                    loaded["per_side"].setdefault(f"{sym.upper()}_{side}", self._empty_side(sym.upper(), side))
            for coin_data in loaded["per_coin"].values():
                if isinstance(coin_data, dict):
                    coin_data.setdefault("peels", 0)
                    coin_data.setdefault("peel_realized_net_usd", 0.0)
                    coin_data.setdefault("peel_move_pct_sum", 0.0)
            for side_data in loaded["per_side"].values():
                if isinstance(side_data, dict):
                    side_data.setdefault("peel_realized_net_usd", 0.0)
                    side_data.setdefault("peel_move_pct_sum", 0.0)
            return loaded
        return {
            "slot_id": self.slot_id,
            "strategy_id": self.strategy_id,
            "started_ts_ms": now_ms,
            "updated_ts_ms": now_ms,
            "start_balance_usd": self.start_balance_usd,
            "current_equity_usd": self.start_balance_usd,
            "realized_pnl_usd": 0.0,
            "open_realized_grid_gross_usd": 0.0,
            "open_accrued_fees_usd": 0.0,
            "open_entry_fees_usd": 0.0,
            "open_funding_usd_total": 0.0,
            "open_realized_grid_pnl_usd": 0.0,
            "open_grid_fills_total": 0,
            "open_peels_total": 0,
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
            "peels_total": 0,
            "peel_realized_net_total": 0.0,
            "peel_move_pct_total": 0.0,
            "open_peel_realized_net_total": 0.0,
            "open_peel_move_pct_total": 0.0,
            "total_fees_usd": 0.0,
            "total_funding_usd": 0.0,
            "open_long_grids": 0,
            "open_short_grids": 0,
            "exit_reasons": {},
            "recorded_cycle_ids": [],
            "active_grids_detail": [],
            "per_coin": {s.upper(): self._empty_coin() for s in symbols},
            "per_side": {f"{s.upper()}_{side}": self._empty_side(s.upper(), side) for s in symbols for side in ("LONG", "SHORT")},
        }

    def has_cycle(self, cycle_id: str) -> bool:
        return str(cycle_id) in set(self._state["recorded_cycle_ids"])

    def record_completed_cycle(self, record: CycleRecord, current_equity_usd: float) -> bool:
        if self.has_cycle(record.cycle_id):
            return False

        st = self._state
        recorded_ids: List[str] = st["recorded_cycle_ids"]
        recorded_ids.append(record.cycle_id)
        if len(recorded_ids) > 2000:
            del recorded_ids[:-2000]

        st["cycles_total"] += 1
        st["grid_fills_total"] += int(record.grid_fills_count)
        st["peels_total"] = int(st.get("peels_total", 0)) + int(record.peels_count)
        st["peel_realized_net_total"] = round(float(st.get("peel_realized_net_total", 0.0)) + float(record.peel_realized_net_usd), 4)
        st["peel_move_pct_total"] = round(float(st.get("peel_move_pct_total", 0.0)) + float(record.peel_move_pct_sum), 4)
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
        gl, gw = float(st["gross_losses_usd"]), float(st["gross_wins_usd"])
        st["profit_factor"] = round(gw / gl, 2) if gl > 0.0 else (999.0 if gw > 0.0 else 0.0)

        ex = st["exit_reasons"]
        ex[record.exit_reason] = int(ex.get(record.exit_reason, 0)) + 1

        coin = st["per_coin"].setdefault(record.symbol.upper(), self._empty_coin())
        coin["cycles"] += 1
        if record.net_pnl_usd > 0.0:
            coin["wins"] += 1
        coin["grid_fills"] += int(record.grid_fills_count)
        coin["peels"] = int(coin.get("peels", 0)) + int(record.peels_count)
        coin["peel_realized_net_usd"] = round(float(coin.get("peel_realized_net_usd", 0.0)) + float(record.peel_realized_net_usd), 4)
        coin["peel_move_pct_sum"] = round(float(coin.get("peel_move_pct_sum", 0.0)) + float(record.peel_move_pct_sum), 4)
        coin["net_pnl_usd"] = round(float(coin["net_pnl_usd"]) + record.net_pnl_usd, 4)
        coin["fees_usd"] = round(float(coin["fees_usd"]) + abs(record.fees_usd), 4)
        if record.exit_reason == "STOP_LOSS":
            coin["sl_count"] += 1

        side_k = f"{record.symbol.upper()}_{record.side}"
        side_rec = st.setdefault("per_side", {}).setdefault(side_k, self._empty_side(record.symbol.upper(), record.side))
        side_rec["cycles"] += 1
        if record.net_pnl_usd > 0.0:
            side_rec["wins"] += 1
        side_rec["grid_fills"] += int(record.grid_fills_count)
        side_rec["peels"] = int(side_rec.get("peels", 0)) + int(record.peels_count)
        side_rec["peel_realized_net_usd"] = round(float(side_rec.get("peel_realized_net_usd", 0.0)) + float(record.peel_realized_net_usd), 4)
        side_rec["peel_move_pct_sum"] = round(float(side_rec.get("peel_move_pct_sum", 0.0)) + float(record.peel_move_pct_sum), 4)
        side_rec["net_pnl_usd"] = round(float(side_rec["net_pnl_usd"]) + record.net_pnl_usd, 4)
        side_rec["fees_usd"] = round(float(side_rec["fees_usd"]) + abs(record.fees_usd), 4)
        if record.exit_reason == "STOP_LOSS":
            side_rec["sl_count"] += 1

        self._update_equity_extrema(current_equity_usd, now_ms=record.closed_ts_ms)
        self.store.record_equity_snapshot(self.slot_id, current_equity_usd, now_ms=record.closed_ts_ms, force=True)
        self.store.append_cycle_row(record, current_equity_usd)
        self.flush()
        return True

    def update_active_grids(
        self,
        active_states: Sequence[GridPositionState],
        last_prices: Dict[str, float],
        current_equity_usd: float,
    ) -> None:
        st = self._state
        longs, shorts, total_unr = 0, 0, 0.0
        open_grid_gross, open_grid_fees, open_grid_net_sum, open_entry_fees, open_funding_sum = 0.0, 0.0, 0.0, 0.0, 0.0
        open_peel_net_sum, open_peel_pct_sum = 0.0, 0.0
        details: List[Dict[str, Any]] = []

        for gs in active_states:
            if gs.side == "LONG":
                longs += 1
            else:
                shorts += 1
            px = last_prices.get(gs.symbol, gs.avg_entry_price or gs.entry_price or 0.0)
            unr = gs.unrealized_pnl_usd(px)
            grid_net = gs.realized_grid_net_pnl_usd()
            prof = gs.compute_capital_profile(px, self.maker_fee_rate)
            open_grid_gross += float(gs.realized_grid_pnl_usd)
            open_grid_fees += float(gs.accrued_fees_usd)
            open_entry_fees += float(gs.entry_fee_usd)
            open_funding_sum += float(gs.accrued_funding_usd or 0.0)
            open_grid_net_sum += grid_net
            open_peel_net_sum += float(gs.peel_realized_net_usd)
            open_peel_pct_sum += float(gs.peel_move_pct_sum)
            total_unr += unr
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
                    "open_limits": sum(1 for lvl in gs.levels if lvl.status == "OPEN"),
                    "grid_fills_count": gs.grid_fills_count,
                    "peels_count": int(gs.peels_count),
                    "avg_peel_usd": round(gs.avg_peel_usd(), 4),
                    "avg_peel_pct": round(gs.avg_peel_pct(), 3),
                    "peel_realized_net_usd": round(float(gs.peel_realized_net_usd), 4),
                    "peel_move_pct_sum": round(float(gs.peel_move_pct_sum), 4),
                    "accumulate_fills_count": max(0, int(gs.grid_fills_count) - int(gs.peels_count)),
                    "entry_fee_usd": round(float(gs.entry_fee_usd), 4),
                    "realized_grid_pnl_usd": round(float(gs.realized_grid_pnl_usd), 4),
                    "accrued_fees_usd": round(float(gs.accrued_fees_usd), 4),
                    "accrued_funding_usd": round(float(gs.accrued_funding_usd or 0.0), 4),
                    "realized_grid_net_usd": round(grid_net, 4),
                    "unrealized_pnl_usd": round(unr, 4),
                    "total_cycle_pnl_usd": round(grid_net + unr - float(gs.entry_fee_usd or 0.0) + float(gs.accrued_funding_usd or 0.0), 4),
                    "pos_capital_usd": round(float(prof["pos_usd"]), 2),
                    "open_unload_capital_usd": round(float(prof["open_unload_usd"]), 2),
                    "queued_unload_capital_usd": round(float(prof["queued_unload_usd"]), 2),
                    "open_unload_orders_count": int(prof["open_unload_count"]),
                    "queued_unload_orders_count": int(prof["queued_unload_count"]),
                    "open_unload_pct": round(float(prof["open_unload_pct"]), 1),
                    "queued_unload_pct": round(float(prof["queued_unload_pct"]), 1),
                    "open_acc_capital_usd": round(float(prof["open_acc_usd"]), 2),
                    "queued_acc_capital_usd": round(float(prof["queued_acc_usd"]), 2),
                    "open_acc_orders_count": int(prof["open_acc_count"]),
                    "queued_acc_orders_count": int(prof["queued_acc_count"]),
                    "open_acc_pct": round(float(prof["open_acc_pct"]), 1),
                    "queued_acc_pct": round(float(prof["queued_acc_pct"]), 1),
                    "planned_capital_usd": round(float(gs.allocated_notional_usd or 0.0), 2),
                    "cur_unload_pct": round(float(prof["cur_unload_pct"]), 1),
                    "cur_acc_pct": round(float(prof["cur_acc_pct"]), 1),
                    "plan_unload_pct": round(float(prof["plan_unload_pct"]), 1),
                    "plan_acc_pct": round(float(prof["plan_acc_pct"]), 1),
                    "near_step_pct": round(float(prof["near_step_pct"]), 2),
                    "near_step_pnl_usd": round(float(prof["near_step_pnl_usd"]), 4),
                    "avg_step_pct": round(float(prof["avg_step_pct"]), 2),
                    "planned_step_pnl_usd": round(float(prof["planned_step_pnl_usd"]), 4),
                    "grid_mode": gs.grid_mode,
                    "atr_cap_mode": gs.atr_cap_mode,
                    "rebuilds_count": gs.rebuilds_count,
                }
            )

        st["open_long_grids"] = longs
        st["open_short_grids"] = shorts
        st["open_realized_grid_gross_usd"] = round(open_grid_gross, 4)
        st["open_accrued_fees_usd"] = round(open_grid_fees, 4)
        st["open_entry_fees_usd"] = round(open_entry_fees, 4)
        st["open_funding_usd_total"] = round(open_funding_sum, 4)
        st["open_realized_grid_pnl_usd"] = round(open_grid_net_sum, 4)
        st["open_grid_fills_total"] = sum(int(gs.grid_fills_count) for gs in active_states)
        st["open_peels_total"] = sum(int(gs.peels_count) for gs in active_states)
        st["open_peel_realized_net_total"] = round(open_peel_net_sum, 4)
        st["open_peel_move_pct_total"] = round(open_peel_pct_sum, 4)
        st["unrealized_pnl_usd"] = round(total_unr, 4)
        st["active_grids_detail"] = details
        self._update_equity_extrema(current_equity_usd)

    def on_live_tick(self, current_equity_usd: float, has_active_grids: bool) -> None:
        now_ms = int(time.time() * 1000)
        if has_active_grids:
            prev_peak = float(self._state["peak_equity_usd"])
            prev_min = float(self._state["min_equity_usd"])
            self._update_equity_extrema(current_equity_usd, now_ms=now_ms)
            if float(self._state["peak_equity_usd"]) > prev_peak or float(self._state["min_equity_usd"]) < prev_min:
                now_m = time.monotonic()
                if (now_m - self._last_extrema_flush_mono) >= self.extrema_flush_sec:
                    self._last_extrema_flush_mono = now_m
                    self.flush()
        self.store.record_equity_snapshot(self.slot_id, current_equity_usd, now_ms=now_ms, force=False)

    def _update_equity_extrema(self, current_equity_usd: float, now_ms: Optional[int] = None) -> None:
        st = self._state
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

    def extract_equity_series(self) -> Tuple[List[datetime], List[float]]:
        st = self._state
        start_b = float(st["start_balance_usd"])
        cur_eq = float(st["current_equity_usd"])
        peak_eq = max(float(st["peak_equity_usd"]), cur_eq, start_b)
        ledger_pts = self.store.read_ledger_equity_points()
        peak_ts = st.get("peak_equity_ts_ms")
        if peak_ts is not None and peak_eq > start_b + 1e-4:
            ledger_pts.append((int(peak_ts), round(peak_eq, 4)))
        return self.store.extract_equity_series(
            scope_id=self.slot_id,
            start_balance=start_b,
            current_equity=cur_eq,
            start_ts_ms=st.get("started_ts_ms"),
            ledger_points=ledger_pts,
        )

    def flush(self) -> None:
        self.store.save_state(self._state)
