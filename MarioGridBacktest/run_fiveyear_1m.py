# Path: MarioGridBacktest/run_fiveyear_1m.py
# Role: Пятилетний (2021-11-01..2026-11-18) Lockstep-бэктест чемпиона на 1m-свечах (read-only кэш Mario) и сравнение с Mario 5Y

from __future__ import annotations

import argparse
import asyncio
import concurrent.futures
import dataclasses
import datetime
import json
import os
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from MarioGridBot.CORE.config_loader import StrategyPassport
from MarioGridBot.CORE.models import Candle, PositionLifecycleState
from MarioGridBot.STORAGE.json_io import atomic_write_json
from MarioGridBacktest.DATA.trade_source import (
    DAY_MS,
    FOUR_H_MS,
    DayTickBatch,
    _iter_year_months,
    date_to_utc_start_ms,
    load_benchmark_4h_from_1m_cache,
    load_funding_rates,
    load_specs_from_exchange_info_file,
)
from MarioGridBacktest.ENGINE.backtest_runner import BacktestRunOutput, TickBacktestRunner, _group_funding_by_day
from MarioGridBacktest.ENGINE.report_builder import HAS_MPL
from MarioGridBacktest.ENGINE.sim_broker import SimExecutionConfig

if HAS_MPL:
    import matplotlib.dates as mdates
    import matplotlib.pyplot as plt


def _load_symbol_1m_month(
    dirs: Sequence[Path], sym: str, ym: str
) -> Tuple[np.ndarray, np.ndarray]:
    """Читает 1m .npz одного месяца (или суточный фоллбек) для монеты; возвращает пустые массивы до листинга."""
    fname = f"{sym}_1m_M_{ym}.npz"
    fpath = next((d / fname for d in dirs if (d / fname).exists()), None)
    if fpath is not None:
        with np.load(fpath, allow_pickle=False) as z:
            return z["ts_ms"].astype(np.int64), z["ohlcv"].astype(np.float64)

    y_i, m_i = int(ym[:4]), int(ym[5:7])
    d_cur = datetime.date(y_i, m_i, 1)
    ts_parts: List[np.ndarray] = []
    oh_parts: List[np.ndarray] = []
    while d_cur.month == m_i:
        dfname = f"{sym}_1m_D_{d_cur.isoformat()}.npz"
        dfp = next((d / dfname for d in dirs if (d / dfname).exists()), None)
        if dfp is not None:
            with np.load(dfp, allow_pickle=False) as z:
                ts_parts.append(z["ts_ms"].astype(np.int64))
                oh_parts.append(z["ohlcv"].astype(np.float64))
        d_cur += datetime.timedelta(days=1)
    if not ts_parts:
        return np.empty(0, dtype=np.int64), np.empty((0, 5), dtype=np.float64)
    return np.concatenate(ts_parts), np.concatenate(oh_parts)


def _aggregate_4h_candles(sym: str, ts_ms: np.ndarray, ohlcv: np.ndarray, max_close_ms: int) -> List[Candle]:
    """Агрегирует точные 4H OHLCV-свечи из отсортированных 1m-баров (0 look-ahead)."""
    if ts_ms.shape[0] == 0:
        return []
    bucket_ids = ts_ms // FOUR_H_MS
    change_pts = np.flatnonzero(bucket_ids[1:] != bucket_ids[:-1]) + 1
    starts = np.concatenate(([0], change_pts))
    ends = np.concatenate((change_pts, [ts_ms.shape[0]]))
    out: List[Candle] = []
    for s_i, e_i in zip(starts.tolist(), ends.tolist()):
        b_open = int(bucket_ids[s_i]) * FOUR_H_MS
        b_close = b_open + FOUR_H_MS
        if b_close > max_close_ms:
            continue
        sub = ohlcv[s_i:e_i]
        out.append(
            Candle(
                symbol=sym,
                open_ts_ms=b_open,
                close_ts_ms=b_close,
                open=float(sub[0, 0]),
                high=float(np.max(sub[:, 1])),
                low=float(np.min(sub[:, 2])),
                close=float(sub[-1, 3]),
                volume=float(np.sum(sub[:, 4])),
            )
        )
    return out


def _expand_1m_to_4pt_ticks(
    ts_ms: np.ndarray, ohlcv: np.ndarray
) -> Tuple[np.ndarray, np.ndarray]:
    """
    Консервативная 4-точечная внутриминутная траектория (0 look-ahead):
    - зелёная свеча (C >= O): O -> L -> H -> C
    - красная свеча (C < O):  O -> H -> L -> C
    """
    n = int(ts_ms.shape[0])
    if n == 0:
        return np.empty(0, dtype=np.int64), np.empty(0, dtype=np.float64)
    o = ohlcv[:, 0]
    h = ohlcv[:, 1]
    l = ohlcv[:, 2]
    c = ohlcv[:, 3]
    green = c >= o

    ticks_ts = np.empty((n, 4), dtype=np.int64)
    ticks_ts[:, 0] = ts_ms
    ticks_ts[:, 1] = ts_ms + 15_000
    ticks_ts[:, 2] = ts_ms + 35_000
    ticks_ts[:, 3] = ts_ms + 59_000

    ticks_px = np.empty((n, 4), dtype=np.float64)
    ticks_px[:, 0] = o
    ticks_px[:, 1] = np.where(green, l, h)
    ticks_px[:, 2] = np.where(green, h, l)
    ticks_px[:, 3] = c
    return ticks_ts.ravel(), ticks_px.ravel()


def load_month_day_batches_1m(
    dirs: Sequence[Path],
    symbols: Tuple[str, ...],
    ym: str,
    window_start_ms: int,
    window_end_ms: int,
) -> List[DayTickBatch]:
    """Загружает 1 календарный месяц 1m-данных по всем монетам и режет его на суточные DayTickBatch."""
    y_i, m_i = int(ym[:4]), int(ym[5:7])
    m_start_d = datetime.date(y_i, m_i, 1)
    m_next_d = (m_start_d.replace(day=28) + datetime.timedelta(days=4)).replace(day=1)
    m_start_ms = max(window_start_ms, int(datetime.datetime(y_i, m_i, 1, tzinfo=datetime.timezone.utc).timestamp() * 1000))
    m_end_ms = min(window_end_ms, int(datetime.datetime(m_next_d.year, m_next_d.month, 1, tzinfo=datetime.timezone.utc).timestamp() * 1000))
    if m_end_ms <= m_start_ms:
        return []

    sym_day_ticks: Dict[int, Dict[int, Tuple[np.ndarray, np.ndarray]]] = {}
    sym_day_bars: Dict[int, Dict[str, List[Candle]]] = {}

    for s_idx, sym in enumerate(symbols):
        ts_raw, oh_raw = _load_symbol_1m_month(dirs, sym, ym)
        if ts_raw.shape[0] == 0:
            continue
        mask = (ts_raw >= m_start_ms) & (ts_raw < m_end_ms)
        if not np.any(mask):
            continue
        ts_m = ts_raw[mask]
        oh_m = oh_raw[mask]
        _, uniq = np.unique(ts_m, return_index=True)
        ts_m = ts_m[uniq]
        oh_m = oh_m[uniq]

        day_ids = ts_m // DAY_MS
        ch = np.flatnonzero(day_ids[1:] != day_ids[:-1]) + 1
        starts = np.concatenate(([0], ch))
        ends = np.concatenate((ch, [ts_m.shape[0]]))

        for s_i, e_i in zip(starts.tolist(), ends.tolist()):
            d_ms = int(day_ids[s_i]) * DAY_MS
            ts_d = ts_m[s_i:e_i]
            oh_d = oh_m[s_i:e_i]
            t4, p4 = _expand_1m_to_4pt_ticks(ts_d, oh_d)
            sym_day_ticks.setdefault(d_ms, {})[s_idx] = (t4, p4)
            sym_day_bars.setdefault(d_ms, {})[sym] = _aggregate_4h_candles(sym, ts_d, oh_d, d_ms + DAY_MS)

    batches: List[DayTickBatch] = []
    cur_ms = (m_start_ms // DAY_MS) * DAY_MS
    while cur_ms < m_end_ms:
        d_str = datetime.datetime.fromtimestamp(cur_ms / 1000.0, datetime.timezone.utc).strftime("%Y-%m-%d")
        d_ticks = sym_day_ticks.get(cur_ms, {})
        d_bars = sym_day_bars.get(cur_ms, {})
        bars_4h = {sym: d_bars.get(sym, []) for sym in symbols}

        if not d_ticks:
            batches.append(
                DayTickBatch(d_str, cur_ms, cur_ms + DAY_MS, symbols, np.empty(0, dtype=np.int32), np.empty(0, dtype=np.int64), np.empty(0, dtype=np.float64), bars_4h, 0)
            )
        else:
            s_parts, t_parts, p_parts = [], [], []
            for s_idx, (t4, p4) in d_ticks.items():
                s_parts.append(np.full(t4.shape[0], s_idx, dtype=np.int32))
                t_parts.append(t4)
                p_parts.append(p4)
            all_s = np.concatenate(s_parts)
            all_t = np.concatenate(t_parts)
            all_p = np.concatenate(p_parts)
            order = np.argsort(all_t, kind="mergesort")
            batches.append(
                DayTickBatch(d_str, cur_ms, cur_ms + DAY_MS, symbols, all_s[order], all_t[order], all_p[order], bars_4h, int(all_t.shape[0]))
            )
        cur_ms += DAY_MS
    return batches


def load_warmup_4h_graceful(
    dirs: Sequence[Path], symbols: Sequence[str], warmup_start_ms: int, test_start_ms: int
) -> Dict[str, List[Candle]]:
    """Загружает 4H-прогрев до test_start_ms, корректно возвращая [] для ещё не залищенных монет (например SUI в 2021)."""
    months = _iter_year_months(warmup_start_ms, test_start_ms)
    out: Dict[str, List[Candle]] = {}
    for sym_raw in symbols:
        sym = sym_raw.upper().strip()
        ts_parts, oh_parts = [], []
        for ym in months:
            ts_m, oh_m = _load_symbol_1m_month(dirs, sym, ym)
            if ts_m.shape[0] > 0:
                ts_parts.append(ts_m)
                oh_parts.append(oh_m)
        if not ts_parts:
            out[sym] = []
            continue
        ts_all = np.concatenate(ts_parts)
        oh_all = np.concatenate(oh_parts)
        mask = (ts_all >= warmup_start_ms) & (ts_all < test_start_ms)
        ts_all, oh_all = ts_all[mask], oh_all[mask]
        if ts_all.shape[0] == 0:
            out[sym] = []
            continue
        _, uniq = np.unique(ts_all, return_index=True)
        out[sym] = _aggregate_4h_candles(sym, ts_all[uniq], oh_all[uniq], test_start_ms)
    return out


def load_mario_5y_benchmarks(mario_reports_dir: Path | str) -> List[Dict[str, Any]]:
    """Загружает эталонные 5-летние метрики Mario (2021-11-01..2026-11-18, $1k start, 14 монет)."""
    rdir = Path(mario_reports_dir)
    out: List[Dict[str, Any]] = []

    def _pack(name: str, rec: Dict[str, Any], neg_fees: bool = False) -> Dict[str, Any]:
        return {
            "name": name, "end_equity_usd": float(rec["end_equity_usd"]), "net_pnl_usd": float(rec["net_pnl_usd"]),
            "roi_pct": float(rec["roi_pct"]), "max_dd_pct": float(rec["max_dd_pct"]), "min_equity_usd": float(rec["min_equity_usd"]),
            "trades": int(rec["trades"]), "wr_pct": float(rec["wr_pct"]), "pf": float(rec["pf"]),
            "fees_usd": (-abs(float(rec["fees_usd"])) if neg_fees else float(rec["fees_usd"])),
            "funding_usd": float(rec["funding_usd"]), "avg_trade_pnl_usd": float(rec.get("avg_trade_pnl_usd", 0.0)),
            "avg_trade_roi_pct": float(rec.get("avg_trade_roi_pct", 0.0)), "hold_avg_h": float(rec.get("hold_avg_h", 0.0)),
            "positive_months": str(rec["positive_months"]), "by_yr": dict(rec.get("by_yr", {})),
        }

    a_path = rdir / "alpha14_final_metrics.json"
    if a_path.exists():
        rec = json.loads(a_path.read_text(encoding="utf-8")).get("5y_1k", {})
        if rec:
            out.append(_pack("Mario Alpha14 R15 (5Y, risk 1.5%)", rec, neg_fees=True))
    ev_path = rdir / "exit_variants_3passports_study.json"
    if ev_path.exists():
        variants = json.loads(ev_path.read_text(encoding="utf-8")).get("variants", {})
        for key, label in (("V2_PROFIT_TRAIL10", "Mario V2_PROFIT_TRAIL10 (5Y, reinv 12%)"), ("BASE", "Mario BASE (5Y, reinv 12%)")):
            rec = variants.get(key, {}).get("5y", {})
            if rec:
                out.append(_pack(label, rec))
    return out


def build_5y_atr_variants(runner: TickBacktestRunner, study_round: int) -> List[StrategyPassport]:
    """Строит набор вариантов для 5Y ATR-исследования (Mario-scale risk=1.5% без потолка для честного сравнения)."""
    p_map = {p.strategy_id: p for p in runner.build_passports()}
    base = p_map["atr_grid_cap15_curpx_r3d"]
    sz_r15 = dataclasses.replace(
        base.sizing, mode="risk_parity_grid", risk_per_trade_equity_ratio=0.015,
        risk_min_notional_usd=60.0, risk_max_notional_usd=1_000_000.0, risk_apply_multipliers=True,
    )

    if study_round == 1:
        specs = [
            ("R1_cap15_curpx_r3d", p_map["atr_grid_cap15_curpx_r3d"]),
            ("R1_cap15_entry_r3d", p_map["atr_grid_cap15_entry_r3d"]),
            ("R1_widen_curpx_r3d", p_map["atr_grid_widen_curpx_r3d"]),
            ("R1_strict_curpx_r3d", p_map["atr_grid_strict_curpx_r3d"]),
            ("R1_cap20_curpx_r3d", dataclasses.replace(base, grid=dataclasses.replace(base.grid, max_sl_span_ratio=0.20))),
            ("R1_cap15_no_rebuild", dataclasses.replace(base, grid=dataclasses.replace(base.grid, rebuild_interval_days=None))),
            ("R1_cap15_noratchet", dataclasses.replace(base, grid=dataclasses.replace(base.grid, sl_ratchet_only=False))),
        ]
        return [dataclasses.replace(p, slot_id=f"5y_{sid}", strategy_id=sid, sizing=sz_r15) for sid, p in specs]

    if study_round == 2:
        ms_on = dataclasses.replace(base.market_sentinel, enabled=True)
        g = base.grid
        r2_specs = [
            ("R2_4x8_r3d_s15", dataclasses.replace(g, sl_atr_mult=4.0, tp_atr_mult=8.0, target_step_ratio=0.015, max_sl_span_ratio=0.25), base.market_sentinel),
            ("R2_4x12_r3d_s15", dataclasses.replace(g, sl_atr_mult=4.0, tp_atr_mult=12.0, target_step_ratio=0.015, max_sl_span_ratio=0.25), base.market_sentinel),
            ("R2_5x15_r3d_s20", dataclasses.replace(g, sl_atr_mult=5.0, tp_atr_mult=15.0, target_step_ratio=0.020, max_sl_span_ratio=0.30), base.market_sentinel),
            ("R2_5x20_r3d_s20", dataclasses.replace(g, sl_atr_mult=5.0, tp_atr_mult=20.0, target_step_ratio=0.020, max_sl_span_ratio=0.30), base.market_sentinel),
            ("R2_6x18_r3d_s20", dataclasses.replace(g, sl_atr_mult=6.0, tp_atr_mult=18.0, target_step_ratio=0.020, max_sl_span_ratio=0.35), base.market_sentinel),
            ("R2_5x15_noreb_s20", dataclasses.replace(g, sl_atr_mult=5.0, tp_atr_mult=15.0, target_step_ratio=0.020, max_sl_span_ratio=0.30, rebuild_interval_days=None), base.market_sentinel),
            ("R2_5x15_oneway_s20", dataclasses.replace(g, sl_atr_mult=5.0, tp_atr_mult=15.0, target_step_ratio=0.020, max_sl_span_ratio=0.30, rebuy_on_unload_fill=False), base.market_sentinel),
            ("R2_5x15_r7d_s20", dataclasses.replace(g, sl_atr_mult=5.0, tp_atr_mult=15.0, target_step_ratio=0.020, max_sl_span_ratio=0.30, rebuild_interval_days=7), base.market_sentinel),
            ("R2_5x15_r3d_btcON", dataclasses.replace(g, sl_atr_mult=5.0, tp_atr_mult=15.0, target_step_ratio=0.020, max_sl_span_ratio=0.30), ms_on),
        ]
        return [
            dataclasses.replace(base, slot_id=f"5y_{sid}", strategy_id=sid, sizing=sz_r15, grid=gr, market_sentinel=ms)
            for sid, gr, ms in r2_specs
        ]

    if study_round == 3:
        g = base.grid
        r3_specs = [
            ("R3_5x20_r3d_s10", dataclasses.replace(g, sl_atr_mult=5.0, tp_atr_mult=20.0, target_step_ratio=0.010, max_sl_span_ratio=0.30)),
            ("R3_5x20_r3d_s15", dataclasses.replace(g, sl_atr_mult=5.0, tp_atr_mult=20.0, target_step_ratio=0.015, max_sl_span_ratio=0.30)),
            ("R3_5x25_r3d_s20", dataclasses.replace(g, sl_atr_mult=5.0, tp_atr_mult=25.0, target_step_ratio=0.020, max_sl_span_ratio=0.30)),
            ("R3_5x30_r3d_s20", dataclasses.replace(g, sl_atr_mult=5.0, tp_atr_mult=30.0, target_step_ratio=0.020, max_sl_span_ratio=0.30)),
            ("R3_45x225_r3d_s20", dataclasses.replace(g, sl_atr_mult=4.5, tp_atr_mult=22.5, target_step_ratio=0.020, max_sl_span_ratio=0.30)),
            ("R3_5x25_r3d_s25", dataclasses.replace(g, sl_atr_mult=5.0, tp_atr_mult=25.0, target_step_ratio=0.025, max_sl_span_ratio=0.30)),
            ("R3_5x25_r4d_s20", dataclasses.replace(g, sl_atr_mult=5.0, tp_atr_mult=25.0, target_step_ratio=0.020, max_sl_span_ratio=0.30, rebuild_interval_days=4)),
        ]
        return [dataclasses.replace(base, slot_id=f"5y_{sid}", strategy_id=sid, sizing=sz_r15, grid=gr) for sid, gr in r3_specs]

    # Round 4: Финалисты для строгого IS (3Y) / OOS (2Y) сплита (+ контроль One-Way на 5:30)
    g = base.grid
    r4_specs = [
        ("F_5x20_r3d_s20", dataclasses.replace(g, sl_atr_mult=5.0, tp_atr_mult=20.0, target_step_ratio=0.020, max_sl_span_ratio=0.30)),
        ("F_5x25_r3d_s20", dataclasses.replace(g, sl_atr_mult=5.0, tp_atr_mult=25.0, target_step_ratio=0.020, max_sl_span_ratio=0.30)),
        ("F_5x30_r3d_s20", dataclasses.replace(g, sl_atr_mult=5.0, tp_atr_mult=30.0, target_step_ratio=0.020, max_sl_span_ratio=0.30)),
        ("F_5x30_oneway_s20", dataclasses.replace(g, sl_atr_mult=5.0, tp_atr_mult=30.0, target_step_ratio=0.020, max_sl_span_ratio=0.30, rebuy_on_unload_fill=False)),
    ]
    return [dataclasses.replace(base, slot_id=f"5y_{sid}", strategy_id=sid, sizing=sz_r15, grid=gr) for sid, gr in r4_specs]


def _yearly_pnl_from_monthly(monthly: Dict[str, float]) -> Dict[str, float]:
    by_yr: Dict[str, float] = {}
    for ym, val in monthly.items():
        yr = ym[:4]
        by_yr[yr] = round(by_yr.get(yr, 0.0) + float(val), 2)
    return dict(sorted(by_yr.items()))


def _calc_cagr(start_eq: float, end_eq: float, days: int) -> float:
    if start_eq <= 0.0 or end_eq <= 0.0 or days <= 0:
        return -100.0
    years = days / 365.25
    return ((end_eq / start_eq) ** (1.0 / years) - 1.0) * 100.0


def _save_5y_png(eq_series: Dict[str, List[Tuple[int, float]]], png_path: Path, title: str) -> Optional[Path]:
    if not HAS_MPL or not eq_series:
        return None
    fig, ax = plt.subplots(figsize=(12, 6), dpi=130)
    fig.patch.set_facecolor("#0f1419")
    ax.set_facecolor("#151c24")
    palette = ["#26a69a", "#42a5f5", "#ffca28", "#ab47bc", "#ef5350", "#66bb6a", "#ffa726"]
    for idx, (sid, pts) in enumerate(eq_series.items()):
        if not pts:
            continue
        xs = [datetime.datetime.fromtimestamp(t / 1000.0, datetime.timezone.utc) for t, _ in pts]
        ys = [max(1.0, eq) for _, eq in pts]
        ax.plot(xs, ys, label=f"{sid} (${ys[-1]:,.0f})", linewidth=1.8, color=palette[idx % len(palette)])
    ax.set_yscale("log")
    ax.axhline(1000.0, color="#78909c", linestyle="--", linewidth=1.0, alpha=0.7)
    ax.set_title(title, color="#eceff1", fontsize=12, pad=10)
    ax.set_ylabel("Equity USDT (log scale)", color="#cfd8dc")
    ax.tick_params(colors="#b0bec5")
    ax.grid(color="#263238", linestyle=":", linewidth=0.8)
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y-%m"))
    fig.autofmt_xdate()
    ax.legend(facecolor="#151c24", edgecolor="#37474f", labelcolor="#eceff1", fontsize=9)
    for sp in ax.spines.values():
        sp.set_color("#37474f")
    fig.tight_layout()
    fig.savefig(png_path, facecolor=fig.get_facecolor())
    plt.close(fig)
    return png_path


class Intrabar1mBacktestRunner(TickBacktestRunner):
    """1m-4pt раннер поверх TickBacktestRunner: честное исполнение SL по цене уровня (как в Mario 1m) и остановка при нулевом капитале."""

    @staticmethod
    async def _handle_symbol_tick(slot, sym: str, sym_idx: int, px: float, ts_ms: int, symbols: Sequence[str]) -> None:
        slot.broker.sim_now_ms = ts_ms
        slot.broker.update_price(sym, px)
        slot.fsm.on_price_tick(sym, px)
        await slot.broker.process_tick_for_symbol(sym, px, ts_ms)
        pair = slot.fsm.states[sym]
        for side in ("LONG", "SHORT"):
            st = pair[side]  # type: ignore[index]
            if st.lifecycle == PositionLifecycleState.ACTIVE and st.stop_loss_price is not None:
                breached = (px <= st.stop_loss_price) if side == "LONG" else (px >= st.stop_loss_price)
                if breached:
                    # Внутриминутный SL срабатывает ровно на уровне stop_loss_price (+0.01% slippage в брокере), а не на дне минутной тени
                    sl_px = float(st.stop_loss_price)
                    slot.broker.update_price(sym, sl_px)
                    slot.fsm.on_price_tick(sym, sl_px)
                    await slot.fsm.check_stop_losses()
                    slot.broker.update_price(sym, px)
                    slot.fsm.on_price_tick(sym, px)
                    break
        if slot.fsm.get_equity_usd() <= 0.0 and slot.fsm.count_active_grids() == 0:
            slot.fsm.set_trading_enabled(False)
        slot.refresh_triggers(symbols, sym_idx)


def _run_single_variant_sync(
    args_tuple: Tuple[str, str, int, StrategyPassport, Path]
) -> Tuple[Dict[str, Any], List[Tuple[int, float]], int, int]:
    """Изолированный воркер для одного паспорта (собственный чистый JIT-коридор + параллельное использование ядер CPU)."""
    os.environ["MARIOGRID_SILENT"] = "1"
    start_date, end_date, warmup_days, variant, bt_dir = args_tuple
    return asyncio.run(_run_single_variant_async(start_date, end_date, warmup_days, variant, bt_dir))


async def _run_single_variant_async(
    start_date: str, end_date: str, warmup_days: int, variant: StrategyPassport, bt_dir: Path
) -> Tuple[Dict[str, Any], List[Tuple[int, float]], int, int]:
    runner = Intrabar1mBacktestRunner(bt_dir)
    ds = runner.cfg["data_sources"]
    ex_cfg = runner.cfg["execution"]
    sim_cfg = SimExecutionConfig.from_dict(ex_cfg)
    min_notional_safety = float(ex_cfg["min_notional_safety_pct"]) / 100.0
    dirs = [Path(d) for d in ds["warmup_1m_dirs"] if Path(d).exists()]
    specs = load_specs_from_exchange_info_file(ds["specs_file"])
    symbols = tuple(variant.symbols)

    test_start_ms = date_to_utc_start_ms(start_date)
    test_end_ms = date_to_utc_start_ms(end_date) + DAY_MS
    warmup_start_ms = test_start_ms - warmup_days * DAY_MS

    sl = runner._build_slot(variant, sim_cfg, specs, min_notional_safety)
    warmup_bars = load_warmup_4h_graceful(dirs, symbols, warmup_start_ms, test_start_ms)
    raw_funding = load_funding_rates(ds["funding_dir"], symbols, test_start_ms, test_end_ms)
    funding_by_day = _group_funding_by_day(symbols, test_start_ms, test_end_ms, None, raw_funding)

    bench_test_map: Optional[Dict[int, Candle]] = None
    if variant.market_sentinel.enabled and variant.market_sentinel.btc_sentiment_enabled:
        btc_all = load_benchmark_4h_from_1m_cache(ds["warmup_1m_dirs"], "BTCUSDT", warmup_start_ms, test_end_ms)
        for bc in btc_all:
            if bc.close_ts_ms <= test_start_ms:
                sl.market_sentinel.update_benchmark(bc)
        bench_test_map = {int(c.close_ts_ms): c for c in btc_all if c.close_ts_ms > test_start_ms}

    last_prices_arr = np.zeros(len(symbols), dtype=np.float64)
    for col, sym in enumerate(symbols):
        w_list = warmup_bars.get(sym, [])
        if w_list:
            last_prices_arr[col] = float(w_list[-1].close)
            for c in w_list:
                sl.aggregator.record_closed_candle(c)
                sl.markov_engine.update_and_evaluate(sym, c)
            sl.broker.update_price(sym, w_list[-1].close)
            sl.fsm.on_price_tick(sym, w_list[-1].close)
    sl.metrics.record_equity_point(test_start_ms, sl.fsm.get_equity_usd())

    months = _iter_year_months(test_start_ms, test_end_ms)
    total_ticks = 0
    total_days = 0
    for ym in months:
        for batch in load_month_day_batches_1m(dirs, symbols, ym, test_start_ms, test_end_ms):
            total_ticks += await runner.process_day_batch(
                batch=batch, slots=[sl], last_prices_arr=last_prices_arr,
                day_funding_events=funding_by_day.get(batch.day_start_ms, []),
                precompiled_signals=None, bench_bars_by_close=bench_test_map, use_jit=True, raw_mode=False,
            )
            total_days += 1

    open_before = sl.fsm.count_active_grids()
    await runner._close_open_grids_end_of_sim([sl], test_end_ms)
    sl.metrics.record_equity_point(test_end_ms, sl.fsm.get_equity_usd())
    sm = sl.metrics.build_summary(
        end_equity_usd=sl.fsm.get_equity_usd(), realized_balance_usd=sl.fsm.realized_balance_usd,
        open_grids_count=open_before, total_ticks_scanned=total_ticks,
        event_ticks_processed=sl.event_ticks, period_days=total_days,
    )
    sm["cagr_pct"] = round(_calc_cagr(1000.0, float(sm["end_equity_usd"]), total_days), 2)
    sm["calmar_roi_dd"] = round(float(sm["roi_pct"]) / float(sm["max_dd_pct"]), 2) if float(sm["max_dd_pct"]) > 0 else 0.0
    sm["geom_calmar"] = round(float(sm["cagr_pct"]) / float(sm["max_dd_pct"]), 2) if float(sm["max_dd_pct"]) > 0 else 0.0
    sm["by_yr"] = _yearly_pnl_from_monthly(sm["monthly_pnl_usd"])
    m_sum = sum(float(v) for v in sm["monthly_pnl_usd"].values())
    c_sum = sum(float(v["net_pnl_usd"]) for v in sm["per_coin"].values())
    realized_net = float(sm["realized_balance_usd"]) - 1000.0
    if abs(m_sum - realized_net) > 0.50 or abs(c_sum - realized_net) > 0.50:
        raise AssertionError(f"Accounting mismatch {sm['strategy_id']}: realized={realized_net:.2f}, m={m_sum:.2f}, c={c_sum:.2f}")
    return sm, list(sl.metrics.equity_points), total_ticks, total_days


async def run_5y(
    start_date: str, end_date: str, warmup_days: int, study_round: int = 1,
    custom_variants: Optional[List[StrategyPassport]] = None, tag: Optional[str] = None, workers: int = 4,
) -> List[Dict[str, Any]]:
    t0 = time.perf_counter()
    bt_dir = Path(__file__).resolve().parent
    runner = Intrabar1mBacktestRunner(bt_dir)
    variants = custom_variants if custom_variants is not None else build_5y_atr_variants(runner, study_round)
    ds = runner.cfg["data_sources"]
    months = _iter_year_months(date_to_utc_start_ms(start_date), date_to_utc_start_ms(end_date) + DAY_MS)
    max_w = max(1, min(int(workers), len(variants)))
    print(f"Starting 5Y ATR-Grid R{study_round} ({start_date}..{end_date}, {len(months)}M, {len(variants)} variants, workers={max_w})", flush=True)

    tasks_args = [(start_date, end_date, warmup_days, v, bt_dir) for v in variants]
    summaries: List[Dict[str, Any]] = []
    eq_series: Dict[str, List[Tuple[int, float]]] = {}
    total_ticks, total_days = 0, 0
    if max_w == 1:
        results = [_run_single_variant_sync(a) for a in tasks_args]
    else:
        with concurrent.futures.ProcessPoolExecutor(max_workers=max_w) as pool:
            results = list(pool.map(_run_single_variant_sync, tasks_args))
    for sm, pts, n_t, n_d in results:
        summaries.append(sm)
        eq_series[sm["strategy_id"]] = pts
        total_ticks, total_days = n_t, n_d

    elapsed = round(time.perf_counter() - t0, 2)
    mario_5y = load_mario_5y_benchmarks(ds["mario_reports_dir"])
    for b in mario_5y:
        b["cagr_pct"] = round(_calc_cagr(1000.0, b["end_equity_usd"], 1844), 2)
        b["calmar_roi_dd"] = round(b["roi_pct"] / b["max_dd_pct"], 2) if b["max_dd_pct"] > 0 else 0.0
        b["geom_calmar"] = round(b["cagr_pct"] / b["max_dd_pct"], 2) if b["max_dd_pct"] > 0 else 0.0

    rdir = (bt_dir / str(runner.cfg["paths"]["reports_dir"])).resolve()
    rdir.mkdir(parents=True, exist_ok=True)
    prefix = tag or f"fiveyear_atr_r{study_round}"
    atomic_write_json(
        rdir / f"{prefix}.json",
        {"period": {"start_date": start_date, "end_date": end_date, "days": total_days, "months": len(months)},
         "total_4pt_ticks": total_ticks, "elapsed_sec": elapsed, "mariogrid_5y": summaries, "mario_5y_benchmarks": mario_5y},
    )
    _save_5y_png(eq_series, rdir / f"{prefix}.png", f"MarioGrid ATR-Range R{study_round} ({start_date} .. {end_date}, log)")

    md_lines = [
        f"# MarioGrid ATR-Range 5Y Study R{study_round} vs Mario Forecast ({start_date} .. {end_date})",
        "",
        "## 1. Сводная таблица (старт `$1,000`, 14 монет, risk 1.5%, 8h funding)",
        "",
        "| Стратегия | End Eq | ROI% | CAGR% | MaxDD% | Calmar | GeomC | Циклов | WR% | PF | Fees | Fund | +Мес |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |",
    ]
    for s in summaries:
        md_lines.append(
            f"| **{s['strategy_id']}** | `${s['end_equity_usd']:,.2f}` | `{s['roi_pct']:+.1f}%` | `{s['cagr_pct']:+.1f}%` | "
            f"`{s['max_dd_pct']:.1f}%` | `{s['calmar_roi_dd']:.2f}` | `{s['geom_calmar']:.2f}` | `{s['cycles']}` | "
            f"`{s['wr_pct']:.1f}%` | `{s['pf']:.2f}` | `${s['fees_usd']:+,.0f}` | `${s['funding_usd']:+,.0f}` | `{s['positive_months']}` |"
        )
    for b in mario_5y:
        md_lines.append(
            f"| *{b['name']}* | `${b['end_equity_usd']:,.2f}` | `{b['roi_pct']:+.1f}%` | `{b['cagr_pct']:+.1f}%` | "
            f"`{b['max_dd_pct']:.1f}%` | `{b['calmar_roi_dd']:.2f}` | `{b['geom_calmar']:.2f}` | `{b['trades']}` | "
            f"`{b['wr_pct']:.1f}%` | `{b['pf']:.2f}` | `${b['fees_usd']:+,.0f}` | `${b['funding_usd']:+,.0f}` | `{b['positive_months']}` |"
        )

    md_lines.extend([
        "", "## 2. Cycle Edge & Декомпозиция Trend vs Ping-Pong", "",
        "| Стратегия | Avg Cyc `$` | Avg ROI% | Avg R | Payoff | Hold h | Reb | Dir Gross `$` | PP Micro `$` | Extra Fee `$` | Net PP Alpha `$` |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ])
    for s in summaries:
        md_lines.append(
            f"| **{s['strategy_id']}** | `${s['avg_cycle_pnl_usd']:+.2f}` | `{s['avg_cycle_roi_pct']:+.2f}%` | `{s['avg_r_multiple']:+.3f}R` | "
            f"`{s['payoff_ratio']:.2f}` | `{s['hold_avg_h']:.1f}h` | `{s['rebuilds_total']}` | `${s['directional_gross_usd']:+,.0f}` | "
            f"`${s['pingpong_micro_gross_usd']:+,.0f}` | `${s['extra_grid_fees_usd']:+,.0f}` | `${s['net_pingpong_alpha_usd']:+,.0f}` |"
        )
    for b in mario_5y:
        md_lines.append(
            f"| *{b['name']}* | `${b['avg_trade_pnl_usd']:+.2f}` | `{b['avg_trade_roi_pct']:+.2f}%` | `—` | `—` | `{b['hold_avg_h']:.1f}h` | `0` | `—` | `0` | `0` | `0` |"
        )

    md_lines.extend(["", "## 3. Погодовой PnL (`$`)", "", "| Стратегия | 2021 | 2022 | 2023 | 2024 | 2025 | 2026 |", "| :--- | ---: | ---: | ---: | ---: | ---: | ---: |"])
    for s in summaries:
        yr = s["by_yr"]
        md_lines.append(f"| **{s['strategy_id']}** | " + " | ".join(f"`${yr.get(y, 0.0):+,.0f}`" for y in ("2021", "2022", "2023", "2024", "2025", "2026")) + " |")
    for b in mario_5y:
        yr = b["by_yr"]
        md_lines.append(f"| *{b['name']}* | " + " | ".join(f"`${float(yr.get(y, 0.0)):+,.0f}`" for y in ("2021", "2022", "2023", "2024", "2025", "2026")) + " |")

    md_path = rdir / f"{prefix}.md"
    md_path.write_text("\n".join(md_lines) + "\n", encoding="utf-8")
    print("\n" + "\n".join(md_lines))
    print(f"\nAccounting invariant: PASSED | Elapsed: {elapsed:.1f}s | Saved: {md_path}")
    return summaries


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", type=str, default="2021-11-01")
    ap.add_argument("--end", type=str, default="2026-11-18")
    ap.add_argument("--warmup-days", type=int, default=61)
    ap.add_argument("--round", type=int, default=1)
    ap.add_argument("--tag", type=str, default=None)
    ap.add_argument("--workers", type=int, default=4)
    args = ap.parse_args()
    asyncio.run(run_5y(args.start, args.end, args.warmup_days, study_round=args.round, tag=args.tag, workers=args.workers))
