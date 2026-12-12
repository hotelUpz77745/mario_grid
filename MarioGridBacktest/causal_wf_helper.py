# Path: MarioGridBacktest/causal_wf_helper.py
# Role: Метрики CHERRY_ROD (BTC corr/beta/vol/ER), каузальный Walk-Forward отбор пула и маска входов без look-ahead

from __future__ import annotations

from bisect import bisect_left
import datetime
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np

from MarioGridBot.CORE.MARKOV.signal_engine import MarkovSignalEngine
from MarioGridBot.CORE.models import Candle, MarkovSignalEvent
from MarioGridBacktest.DATA.trade_source import DAY_MS, _iter_year_months
from MarioGridBacktest.run_fiveyear_1m import _aggregate_4h_candles, _load_symbol_1m_month


@dataclass(frozen=True, slots=True)
class PoolSelectorConfig:
    """Параметры строго каузального walk-forward селектора пула монет."""

    rebalance_interval_days: int
    min_history_days: int
    lookback_days: int
    target_pool_size: int
    min_median_atr_pct_ratio: float
    min_avg_daily_quote_vol_usd: float


class WalkForwardPoolSelector:
    """Каузальный дневной селектор пула (зеркало Mario/pool_selector.py: ER * ATR% * log1p(vol), 0 look-ahead)."""

    def __init__(self, cfg: PoolSelectorConfig, universe: Sequence[str]):
        self.cfg = cfg
        self.universe: List[str] = [s.upper().strip() for s in universe]
        self._daily_close: Dict[str, List[float]] = {s: [] for s in self.universe}
        self._daily_range_ratio: Dict[str, List[float]] = {s: [] for s in self.universe}
        self._daily_quote_vol: Dict[str, List[float]] = {s: [] for s in self.universe}
        self._cur_day: Dict[str, int] = {}
        self._acc_h: Dict[str, float] = {}
        self._acc_l: Dict[str, float] = {}
        self._acc_c: Dict[str, float] = {}
        self._acc_qvol: Dict[str, float] = {}

    def update_bar(self, symbol: str, close_ts_ms: int, high: float, low: float, close: float, volume: float) -> None:
        sym = symbol.upper().strip()
        if sym not in self._daily_close or close <= 0.0:
            return
        day_idx = (close_ts_ms - 1) // DAY_MS
        prev = self._cur_day.get(sym)
        if prev is None or day_idx > prev:
            if prev is not None:
                self._commit_day(sym)
            self._cur_day[sym] = day_idx
            self._acc_h[sym] = high
            self._acc_l[sym] = low
            self._acc_c[sym] = close
            self._acc_qvol[sym] = volume * close
        else:
            self._acc_h[sym] = max(self._acc_h[sym], high)
            self._acc_l[sym] = min(self._acc_l[sym], low)
            self._acc_c[sym] = close
            self._acc_qvol[sym] += volume * close

    def _commit_day(self, sym: str) -> None:
        c = self._acc_c[sym]
        if c <= 0.0:
            return
        self._daily_close[sym].append(c)
        self._daily_range_ratio[sym].append(max(0.0, (self._acc_h[sym] - self._acc_l[sym]) / c))
        self._daily_quote_vol[sym].append(self._acc_qvol[sym])

    def score_universe(self) -> List[Tuple[float, str]]:
        lb = max(20, self.cfg.lookback_days)
        scored: List[Tuple[float, str]] = []
        for sym in self.universe:
            closes = self._daily_close[sym]
            n_days = len(closes)
            if n_days < self.cfg.min_history_days:
                continue
            qvols = self._daily_quote_vol[sym][-min(30, n_days) :]
            avg_qvol = float(np.mean(qvols)) if qvols else 0.0
            if avg_qvol < self.cfg.min_avg_daily_quote_vol_usd:
                continue
            rngs = self._daily_range_ratio[sym][-min(lb, n_days) :]
            med_atr = float(np.median(rngs)) if rngs else 0.0
            if med_atr < self.cfg.min_median_atr_pct_ratio:
                continue
            tail_c = np.asarray(closes[-min(lb, n_days) :], dtype=np.float64)
            er_vals: List[float] = []
            if tail_c.shape[0] > 14:
                diffs = np.abs(np.diff(tail_c))
                for i in range(14, tail_c.shape[0]):
                    den = float(np.sum(diffs[i - 14 : i]))
                    if den > 0.0:
                        er_vals.append(abs(float(tail_c[i] - tail_c[i - 14])) / den)
            avg_er = float(np.mean(er_vals)) if er_vals else 0.0
            comp = avg_er * min(med_atr, 0.12) * max(1.0, float(np.log1p(avg_qvol / 1_000_000.0)))
            scored.append((comp, sym))
        scored.sort(reverse=True)
        return scored


def pearson_corr(x: Sequence[float], y: Sequence[float]) -> float:
    ax, ay = np.asarray(x, dtype=np.float64), np.asarray(y, dtype=np.float64)
    if ax.shape[0] < 5 or ax.shape[0] != ay.shape[0]:
        return 0.0
    sx, sy = float(np.std(ax)), float(np.std(ay))
    if sx <= 1e-12 or sy <= 1e-12:
        return 0.0
    c = float(np.cov(ax, ay, ddof=0)[0, 1]) / (sx * sy)
    return 0.0 if math.isnan(c) else c


def spearman_corr(x: Sequence[float], y: Sequence[float]) -> float:
    if len(x) < 5 or len(x) != len(y):
        return 0.0
    rx = np.argsort(np.argsort(np.asarray(x, dtype=np.float64)))
    ry = np.argsort(np.argsort(np.asarray(y, dtype=np.float64)))
    return pearson_corr(rx.astype(np.float64), ry.astype(np.float64))


def compute_btc_corr_stats(
    sym_cl: np.ndarray, btc_cl: np.ndarray, qvol: np.ndarray, rng: np.ndarray, er_win: int = 14
) -> Optional[Dict[str, float]]:
    """Метрики CHERRY_ROD (Pearson corr_btc, beta_btc, daily_vol%) + Kaufman ER и оборот на выровненных сутках."""
    mask = np.isfinite(sym_cl) & np.isfinite(btc_cl) & (sym_cl > 0.0) & (btc_cl > 0.0)
    idx = np.flatnonzero(mask)
    if idx.shape[0] < 20:
        return None
    sc, bc = sym_cl[idx], btc_cl[idx]
    consec = idx[1:] == (idx[:-1] + 1)
    r_s = ((sc[1:] - sc[:-1]) / sc[:-1])[consec]
    r_b = ((bc[1:] - bc[:-1]) / bc[:-1])[consec]
    if r_s.shape[0] < 15:
        return None
    std_s, std_b = float(np.std(r_s)), float(np.std(r_b))
    var_b = std_b * std_b
    if std_s <= 1e-12 or var_b <= 1e-12:
        return None
    cov = float(np.cov(r_s, r_b, ddof=0)[0, 1])
    corr, beta = cov / (std_s * std_b), cov / var_b
    diffs = np.abs(np.diff(sc))
    ers: List[float] = []
    for k in range(er_win, sc.shape[0]):
        den = float(np.sum(diffs[k - er_win : k]))
        if den > 0.0:
            ers.append(abs(float(sc[k] - sc[k - er_win])) / den)
    return {
        "days": int(idx.shape[0]),
        "corr_btc": round(float(corr), 4),
        "beta_btc": round(float(beta), 3),
        "daily_vol_pct": round(std_s * 100.0, 2),
        "med_range_pct": round(float(np.nanmedian(rng[idx])) * 100.0, 2),
        "avg_er": round(float(np.mean(ers)) if ers else 0.0, 4),
        "avg_qvol_m": round(float(np.mean(qvol[idx])) / 1e6, 2),
    }


def extract_daily_and_4h_from_1m(
    dirs: Sequence[Path], symbols: Sequence[str], start_ms: int, end_ms: int
) -> Tuple[List[int], Dict[str, np.ndarray], Dict[str, np.ndarray], Dict[str, np.ndarray], Dict[int, List[Candle]]]:
    """Читает 1m кэш 1 раз и строит выровненные дневные массивы Close/QVol/Range% + поток 4H свечей для WF."""
    months = _iter_year_months(start_ms, end_ms + 1)
    day_data: Dict[int, Dict[str, Tuple[float, float, float, float]]] = {}
    bars_by_close: Dict[int, List[Candle]] = {}
    syms_u = [s.upper().strip() for s in symbols]

    for sym in syms_u:
        ts_parts: List[np.ndarray] = []
        oh_parts: List[np.ndarray] = []
        for ym in months:
            ts_m, oh_m = _load_symbol_1m_month(dirs, sym, ym)
            if ts_m.shape[0] > 0:
                ts_parts.append(ts_m)
                oh_parts.append(oh_m)
        if not ts_parts:
            continue
        ts_all = np.concatenate(ts_parts)
        oh_all = np.concatenate(oh_parts)
        mask = (ts_all >= start_ms) & (ts_all <= end_ms)
        if not np.any(mask):
            continue
        ts_all, oh_all = ts_all[mask], oh_all[mask]
        _, uniq = np.unique(ts_all, return_index=True)
        ts_all, oh_all = ts_all[uniq], oh_all[uniq]
        candles = _aggregate_4h_candles(sym, ts_all, oh_all, end_ms + 1)
        for c in candles:
            bars_by_close.setdefault(int(c.close_ts_ms), []).append(c)
            d_idx = (c.close_ts_ms - 1) // DAY_MS
            dm = day_data.setdefault(d_idx, {})
            prev = dm.get(sym)
            qv = c.volume * c.close
            dm[sym] = (
                (c.high, c.low, c.close, qv)
                if prev is None
                else (max(prev[0], c.high), min(prev[1], c.low), c.close, prev[3] + qv)
            )

    days = sorted(day_data.keys())
    n_d = len(days)
    closes: Dict[str, np.ndarray] = {s: np.full(n_d, np.nan, dtype=np.float64) for s in syms_u}
    qvols: Dict[str, np.ndarray] = {s: np.zeros(n_d, dtype=np.float64) for s in syms_u}
    rngs: Dict[str, np.ndarray] = {s: np.full(n_d, np.nan, dtype=np.float64) for s in syms_u}
    for i, d in enumerate(days):
        for sym, (hi, lo, cl, qv) in day_data[d].items():
            if cl > 0.0:
                closes[sym][i] = cl
                qvols[sym][i] = qv
                rngs[sym][i] = max(0.0, (hi - lo) / cl)
    return days, closes, qvols, rngs, bars_by_close


def build_causal_grid_schedules(
    days: List[int],
    closes: Dict[str, np.ndarray],
    qvols: Dict[str, np.ndarray],
    rngs: Dict[str, np.ndarray],
    bars_by_close: Dict[int, List[Candle]],
    universe32: Sequence[str],
    tier1_14: Sequence[str],
    tier2_18: Sequence[str],
    sim_start_day: int,
    standalone_cycles: Dict[str, List[Dict[str, Any]]],
    rebalance_days: int = 90,
) -> Tuple[Dict[str, Dict[int, set[str]]], Dict[str, Any]]:
    """Строит строго каузальные (0 look-ahead) 90-дневные расписания активного пула по всем правилам отбора."""
    btc_cl = closes["BTCUSDT"]
    rebal_points = [d for d in range(sim_start_day, days[-1] + 1, rebalance_days)]
    t2_set = set(tier2_18)
    rules = (
        "WF_MARIO_TOP14",
        "WF_HIGH_ER_TOP14",
        "WF_CHERRY_CORR_TOP14",
        "WF_HIGH_CORR_TOP14",
        "WF_LOW_MID_CORR_TOP14",
        "WF_HIGH_ER_LOWCORR_TOP14",
        "WF_PAST_PF_180D_TOP14",
        "WF_PAST_PF_180D_TOP19",
    )
    schedules: Dict[str, Dict[int, set[str]]] = {r: {} for r in rules}
    snapshots: Dict[str, List[Dict[str, Any]]] = {r: [] for r in rules}

    wf_sel = WalkForwardPoolSelector(PoolSelectorConfig(rebalance_days, 45, 180, 14, 0.015, 5_000_000.0), universe32)
    sorted_bar_ts = sorted(bars_by_close.keys())
    ts_ptr = 0

    for r_day in rebal_points:
        r_ms = r_day * DAY_MS
        while ts_ptr < len(sorted_bar_ts) and sorted_bar_ts[ts_ptr] <= r_ms:
            for c in bars_by_close[sorted_bar_ts[ts_ptr]]:
                if c.symbol != "BTCUSDT":
                    wf_sel.update_bar(c.symbol, c.close_ts_ms, c.high, c.low, c.close, c.volume)
            ts_ptr += 1

        m_scores = wf_sel.score_universe()
        schedules["WF_MARIO_TOP14"][r_day] = {sym for _, sym in m_scores[:14]} if m_scores else set(tier1_14)

        end_pos = max(0, bisect_left(days, r_day))
        s180 = max(0, end_pos - 180)
        metrics: List[Dict[str, Any]] = []
        for sym in universe32:
            st = compute_btc_corr_stats(closes[sym][s180:end_pos], btc_cl[s180:end_pos], qvols[sym][s180:end_pos], rngs[sym][s180:end_pos])
            if st is None or st["days"] < 45 or st["avg_qvol_m"] < 5.0:
                continue
            st["symbol"] = sym
            metrics.append(st)

        if not metrics:
            for r in rules[1:]:
                schedules[r][r_day] = set(tier1_14)
        else:
            er_s = sorted(metrics, key=lambda x: x["avg_er"], reverse=True)
            schedules["WF_HIGH_ER_TOP14"][r_day] = {m["symbol"] for m in er_s[:14]}

            cherry = [m for m in metrics if m["corr_btc"] >= 0.45 and 0.50 <= m["beta_btc"] <= 2.20]
            cherry_s = sorted(cherry, key=lambda x: x["corr_btc"] / (max(0.5, x["daily_vol_pct"]) * max(0.8, x["beta_btc"])), reverse=True)
            schedules["WF_CHERRY_CORR_TOP14"][r_day] = {m["symbol"] for m in (cherry_s[:14] or metrics[:14])}

            hi_corr = sorted(metrics, key=lambda x: x["corr_btc"], reverse=True)
            schedules["WF_HIGH_CORR_TOP14"][r_day] = {m["symbol"] for m in hi_corr[:14]}

            lo_corr = sorted(metrics, key=lambda x: x["corr_btc"])
            schedules["WF_LOW_MID_CORR_TOP14"][r_day] = {m["symbol"] for m in lo_corr[:14]}

            er_lc = sorted(metrics, key=lambda x: (x["avg_er"] * min(x["med_range_pct"], 10.0)) / max(0.35, x["corr_btc"]), reverse=True)
            schedules["WF_HIGH_ER_LOWCORR_TOP14"][r_day] = {m["symbol"] for m in er_lc[:14]}

            for label, top_k in (("WF_PAST_PF_180D_TOP14", 14), ("WF_PAST_PF_180D_TOP19", 19)):
                cut_lo = r_ms - 180 * DAY_MS
                past_scores: List[Tuple[float, str]] = []
                for sym in universe32:
                    trs = [t for t in standalone_cycles.get(sym, []) if cut_lo <= int(t["closed_ts_ms"]) <= r_ms]
                    if len(trs) < 3:
                        continue
                    wins = sum(float(t["net_pnl_usd"]) for t in trs if float(t["net_pnl_usd"]) > 0.0)
                    loss = sum(-float(t["net_pnl_usd"]) for t in trs if float(t["net_pnl_usd"]) <= 0.0)
                    pf = wins / max(1.0, loss)
                    past_scores.append((pf + 0.002 * (wins - loss), sym))
                past_scores.sort(reverse=True)
                chosen = {s for _, s in past_scores[:top_k]}
                schedules[label][r_day] = chosen if len(chosen) >= 8 else set(tier1_14)

        dt_iso = datetime.datetime.fromtimestamp(r_ms / 1000.0, datetime.timezone.utc).strftime("%Y-%m-%d")
        for r in rules:
            pool = schedules[r][r_day]
            snapshots[r].append({"date": dt_iso, "t2_count": sum(1 for s in pool if s in t2_set), "pool": sorted(pool)})

    return schedules, {"rebalance_days": rebalance_days, "snapshots": snapshots}


class StaticSubsetMarkovEngine:
    """Маскирует новые входы Маркова до подмножества символов, сохраняя get_atr для открытых сеток."""

    def __init__(self, inner: MarkovSignalEngine, allowed_symbols: Sequence[str]):
        self.inner = inner
        self.allowed = {s.upper().strip() for s in allowed_symbols}

    def update_and_evaluate(self, symbol: str, candle: Candle) -> Optional[MarkovSignalEvent]:
        sig = self.inner.update_and_evaluate(symbol, candle)
        if sig is None or symbol.upper().strip() not in self.allowed:
            return None
        return sig

    def update_atr_only(self, symbol: str, candle: Candle) -> Optional[float]:
        return self.inner.update_atr_only(symbol, candle)

    def get_atr(self, symbol: str) -> Optional[float]:
        return self.inner.get_atr(symbol)

    def get_last_scan(self, symbol: str) -> Optional[Dict[str, Any]]:
        return self.inner.get_last_scan(symbol)


class CausalDynamicPoolMarkovEngine:
    """Строго каузальная обёртка Маркова: греет все 32 монеты, открывает сетки только из активного WF-пула."""

    def __init__(self, inner: MarkovSignalEngine, schedule: Dict[int, set[str]], fallback_pool: Sequence[str]):
        self.inner = inner
        self.days = sorted(schedule.keys())
        self.schedule = schedule
        self.fallback = {s.upper().strip() for s in fallback_pool}

    def _pool_for_ts(self, close_ts_ms: int) -> set[str]:
        day_idx = (close_ts_ms - 1) // DAY_MS
        chosen: Optional[set[str]] = None
        for d in self.days:
            if d <= day_idx:
                chosen = self.schedule[d]
            else:
                break
        return chosen if chosen is not None else self.fallback

    def update_and_evaluate(self, symbol: str, candle: Candle) -> Optional[MarkovSignalEvent]:
        sig = self.inner.update_and_evaluate(symbol, candle)
        if sig is None or symbol.upper().strip() not in self._pool_for_ts(candle.close_ts_ms):
            return None
        return sig

    def update_atr_only(self, symbol: str, candle: Candle) -> Optional[float]:
        return self.inner.update_atr_only(symbol, candle)

    def get_atr(self, symbol: str) -> Optional[float]:
        return self.inner.get_atr(symbol)

    def get_last_scan(self, symbol: str) -> Optional[Dict[str, Any]]:
        return self.inner.get_last_scan(symbol)


def compute_factor_correlations(coin_rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Сортированная по |Spearman PF| матрица связи факторов монеты с 5Y соло-доходностью MarioGrid."""
    factors = ["avg_er", "avg_qvol_m", "days", "daily_vol_pct", "beta_btc_5y", "corr_btc_6m", "corr_btc_5y", "med_range_pct"]
    pfs = [float(r["solo_5y"]["pf"]) for r in coin_rows]
    nets = [float(r["solo_5y"]["net_pnl_usd"]) for r in coin_rows]
    out: List[Dict[str, Any]] = []
    for f in factors:
        vals = [float(r[f]) for r in coin_rows]
        out.append({
            "factor": f,
            "spearman_vs_5y_pf": round(spearman_corr(vals, pfs), 4),
            "pearson_vs_5y_pf": round(pearson_corr(vals, pfs), 4),
            "spearman_vs_5y_net": round(spearman_corr(vals, nets), 4),
            "pearson_vs_5y_net": round(pearson_corr(vals, nets), 4),
        })
    return sorted(out, key=lambda x: abs(x["spearman_vs_5y_pf"]), reverse=True)
