# Path: MarioGridBacktest/run_grid_pools_wf_btc_study.py
# Role: Сравнение пулов MarioGrid (T1_14 | T2_18 | ALL_32) на 5Y/IS/OOS/6M-aggTrades + BTC-корреляция и каузальный WF

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import time
from bisect import bisect_left
from concurrent.futures import ProcessPoolExecutor
from dataclasses import replace
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

import numpy as np

os.environ.setdefault("MARIOGRID_SILENT", "1")
ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from MarioGridBot.CORE.config_loader import StrategyPassport, StrictConfigLoader
from MarioGridBot.CORE.models import Candle
from MarioGridBot.STORAGE.json_io import atomic_write_json
from MarioGridBacktest.DATA.alt_pool_sync import MARIO14, RANK20_40_MIX18
from MarioGridBacktest.DATA.trade_source import (
    DAY_MS,
    _iter_year_months,
    date_to_utc_start_ms,
    load_benchmark_4h_from_1m_cache,
    load_funding_rates,
    load_specs_from_exchange_info_file,
)
from MarioGridBacktest.ENGINE.backtest_runner import TickBacktestRunner, _group_funding_by_day
from MarioGridBacktest.ENGINE.sim_broker import SimExecutionConfig
from MarioGridBacktest.causal_wf_helper import (
    CausalDynamicPoolMarkovEngine,
    build_causal_grid_schedules,
    compute_btc_corr_stats,
    compute_factor_correlations,
    extract_daily_and_4h_from_1m,
)
from MarioGridBacktest.run_alt_pool_study import (
    ALT_1M_DIRS,
    ALT_AGG_DIR,
    ALT_FUND_DIR,
    ALT_SPECS_FILE,
    BT_DIR,
    COCAND_TRADES_DIR,
    HRON_TRADES_DIR,
    MARIO_REPORTS_DIR,
    _extract_subwindow_metrics,
    _find_eq_at_date,
    _save_6m_png,
)
from MarioGridBacktest.run_fiveyear_1m import (
    Intrabar1mBacktestRunner,
    _calc_cagr,
    _save_5y_png,
    _yearly_pnl_from_monthly,
    load_month_day_batches_1m,
    load_warmup_4h_graceful,
)

ALL_32: Tuple[str, ...] = MARIO14 + RANK20_40_MIX18
MARIO_CLASS_REPORTS_DIR = Path(r"C:\Users\user\Desktop\My_Pro\HP_EliteBook_735_old\MY\Mario\MarioBacktest\REPORTS")


def _build_study_cfg(
    cfg_path: Path, symbols: Tuple[str, ...], start_date: str, end_date: str, warmup_days: int, cache_sub: str = "CACHE"
) -> Path:
    cfg = dict(StrictConfigLoader.read_json(BT_DIR / "CFG" / "backtest.json"))
    cfg["paths"] = {"strategies_dir": "../MarioGridBot/CFG/strategies", "cache_dir": cache_sub, "reports_dir": "REPORTS"}
    cfg["period"] = {"start_date": start_date, "end_date": end_date, "warmup_days": int(warmup_days)}
    cfg["data_sources"] = {
        "trades_dirs": [str(HRON_TRADES_DIR), str(COCAND_TRADES_DIR), str(ALT_AGG_DIR)],
        "warmup_1m_dirs": [str(d) for d in ALT_1M_DIRS],
        "funding_dir": str(ALT_FUND_DIR),
        "specs_file": str(ALT_SPECS_FILE),
        "mario_reports_dir": str(MARIO_REPORTS_DIR),
    }
    cfg["symbols"] = list(symbols)
    cfg["passports"] = ["atr_grid_5x30_curpx_r3d.json"]
    atomic_write_json(cfg_path, cfg)
    return cfg_path


def _make_variant(
    base: StrategyPassport,
    sid: str,
    symbols: Tuple[str, ...],
    max_open_grids: int,
    eq_risk_ratio: float,
    min_notional: float,
    max_notional: float,
) -> StrategyPassport:
    sizing = replace(
        base.sizing,
        mode="risk_parity_grid",
        risk_per_trade_equity_ratio=float(eq_risk_ratio),
        risk_min_notional_usd=float(min_notional),
        risk_max_notional_usd=float(max_notional),
        risk_apply_multipliers=True,
    )
    return replace(base, slot_id=sid, strategy_id=sid, symbols=symbols, max_open_grids=int(max_open_grids), sizing=sizing)


async def _run_1m_group_async(
    start_date: str,
    end_date: str,
    warmup_days: int,
    cfg_path: Path,
    load_symbols: Tuple[str, ...],
    slot_specs: Sequence[Tuple[StrategyPassport, Optional[Dict[int, set[str]]], Optional[int]]],
    collect_cycles: bool = False,
) -> List[Tuple[Dict[str, Any], List[Tuple[int, float]], List[Dict[str, Any]]]]:
    runner = Intrabar1mBacktestRunner(BT_DIR, cfg_path=cfg_path)
    ex = runner.cfg["execution"]
    sim_cfg = SimExecutionConfig.from_dict(ex)
    min_safety = float(ex["min_notional_safety_pct"]) / 100.0
    specs = load_specs_from_exchange_info_file(ALT_SPECS_FILE)

    test_start_ms = date_to_utc_start_ms(start_date)
    test_end_ms = date_to_utc_start_ms(end_date) + DAY_MS - 1
    warmup_start_ms = test_start_ms - int(warmup_days) * DAY_MS
    period_days = (test_end_ms + 1 - test_start_ms) // DAY_MS

    slots = []
    eq_series_map: Dict[str, List[Tuple[int, float]]] = {}
    pool_size_map: Dict[str, int] = {}
    for passport, sched, rep_pool_size in slot_specs:
        sl = runner._build_slot(passport, sim_cfg, specs, min_safety)
        if sched is not None:
            sl.markov_engine = CausalDynamicPoolMarkovEngine(sl.markov_engine, sched, MARIO14)  # type: ignore[assignment]
        slots.append(sl)
        eq_series_map[passport.strategy_id] = [(test_start_ms, float(passport.start_balance_usd))]
        pool_size_map[passport.strategy_id] = rep_pool_size if rep_pool_size is not None else len(passport.symbols)

    warmup_bars = load_warmup_4h_graceful(ALT_1M_DIRS, load_symbols, warmup_start_ms, test_start_ms)
    bench_bars = load_benchmark_4h_from_1m_cache(ALT_1M_DIRS, "BTCUSDT", warmup_start_ms, test_end_ms + 1)
    bench_by_close = {b.close_ts_ms: b for b in bench_bars if b.close_ts_ms > test_start_ms}

    warm_events: List[Tuple[int, str, Candle]] = []
    for sym, bars in warmup_bars.items():
        for c in bars:
            warm_events.append((int(c.close_ts_ms), sym, c))
    warm_events.sort(key=lambda x: (x[0], x[1]))

    last_prices_arr = np.zeros(len(load_symbols), dtype=np.float64)
    for idx, sym in enumerate(load_symbols):
        bars = warmup_bars.get(sym, [])
        if bars:
            last_prices_arr[idx] = float(bars[-1].close)

    for sl in slots:
        for b in bench_bars:
            if b.close_ts_ms <= test_start_ms:
                sl.market_sentinel.update_benchmark(b)
        for _, sym, c in warm_events:
            sl.aggregator.record_closed_candle(c)
            sl.markov_engine.update_and_evaluate(sym, c)
        for sym in load_symbols:
            bars = warmup_bars.get(sym, [])
            if bars:
                px0 = float(bars[-1].close)
                sl.broker.update_price(sym, px0)
                sl.fsm.last_prices[sym] = px0
        sl.metrics.record_equity_point(test_start_ms, sl.fsm.get_equity_usd())

    raw_funding = load_funding_rates(ALT_FUND_DIR, load_symbols, test_start_ms, test_end_ms)
    funding_by_day = _group_funding_by_day(load_symbols, test_start_ms, test_end_ms, None, raw_funding)

    total_ticks = 0
    for ym in _iter_year_months(test_start_ms, test_end_ms + 1):
        batches = load_month_day_batches_1m(ALT_1M_DIRS, load_symbols, ym, test_start_ms, test_end_ms + 1)
        for batch in batches:
            active_slots = [sl for sl in slots if sl.fsm.get_equity_usd() > 0.0]
            dead_slots = [sl for sl in slots if sl.fsm.get_equity_usd() <= 0.0]
            for sl in dead_slots:
                eq_series_map[sl.passport.strategy_id].append((batch.day_end_ms - 1, 0.0))
            if active_slots:
                total_ticks += int(batch.raw_tick_count)
                await runner.process_day_batch(
                    batch,
                    active_slots,
                    last_prices_arr,
                    funding_by_day.get(batch.day_start_ms, []),
                    precompiled_signals=None,
                    bench_bars_by_close=bench_by_close,
                    use_jit=True,
                    raw_mode=False,
                )
                for sl in active_slots:
                    eq_now = float(sl.fsm.get_equity_usd())
                    sl.metrics.record_equity_point(batch.day_end_ms - 1, eq_now)
                    eq_series_map[sl.passport.strategy_id].append((batch.day_end_ms - 1, eq_now))

    await runner._close_open_grids_end_of_sim(slots, test_end_ms)
    out: List[Tuple[Dict[str, Any], List[Tuple[int, float]], List[Dict[str, Any]]]] = []
    for sl in slots:
        sid = sl.passport.strategy_id
        end_eq = float(sl.fsm.get_equity_usd())
        summ = sl.metrics.build_summary(
            end_equity_usd=end_eq,
            realized_balance_usd=float(sl.fsm.realized_balance_usd),
            open_grids_count=sl.fsm.count_active_grids(),
            total_ticks_scanned=total_ticks,
            event_ticks_processed=sl.event_ticks,
            period_days=period_days,
        )
        summ["pool_size"] = pool_size_map[sid]
        summ["max_open_grids"] = sl.passport.max_open_grids
        summ["cagr_pct"] = round(_calc_cagr(float(sl.passport.start_balance_usd), end_eq, period_days), 2)
        dd, roi = float(summ["max_dd_pct"]), float(summ["roi_pct"])
        summ["calmar"] = round(roi / dd, 2) if dd > 0.0 else 0.0
        summ["geom_calmar"] = round(float(summ["cagr_pct"]) / dd, 2) if dd > 0.0 else 0.0
        summ["yearly_pnl_usd"] = _yearly_pnl_from_monthly(summ["monthly_pnl_usd"])
        eq_pts = eq_series_map[sid]
        summ["eq_2026_11_18"] = _find_eq_at_date(eq_pts, "2026-11-18")
        summ["is_3y"] = _extract_subwindow_metrics(eq_pts, "2021-11-01", "2024-10-31")
        summ["oos_2y"] = _extract_subwindow_metrics(eq_pts, "2024-11-01", "2026-12-08")
        summ["last6m_in_5y"] = _extract_subwindow_metrics(eq_pts, "2026-06-08", end_date)
        cyc_list = (
            [{"closed_ts_ms": int(c.closed_ts_ms), "net_pnl_usd": float(c.net_pnl_usd)} for c in sl.metrics.cycles]
            if collect_cycles
            else []
        )
        out.append((summ, eq_pts, cyc_list))
    return out


def _solo_worker(args: Tuple[str, Path, Path]) -> Tuple[str, Dict[str, Any], Dict[str, Any], List[Dict[str, Any]]]:
    os.environ["MARIOGRID_SILENT"] = "1"
    sym, cfg5_path, cfg6_path = args
    app_cfg = StrictConfigLoader.read_json(ROOT_DIR / "MarioGridBot" / "CFG" / "app.json")
    base = StrictConfigLoader.load_strategy_passport(
        ROOT_DIR / "MarioGridBot" / "CFG" / "strategies" / "atr_grid_5x30_curpx_r3d.json",
        slot_id=f"SOLO_{sym}",
        slot_cfg=app_cfg["active_strategies"]["markov_grid_main"],
    )
    p = _make_variant(base, f"SOLO_{sym}", (sym,), 2, 0.015, 60.0, 1000.0)
    r5 = asyncio.run(_run_1m_group_async("2021-11-01", "2026-12-08", 61, cfg5_path, (sym,), [(p, None, 1)], collect_cycles=True))[0]
    r6 = asyncio.run(_run_1m_group_async("2026-06-08", "2026-12-08", 220, cfg6_path, (sym,), [(p, None, 1)], collect_cycles=False))[0]
    return sym, r5[0], r6[0], r5[2]


def _group_worker(
    args: Tuple[str, Tuple[str, ...], Path, List[Tuple[StrategyPassport, Optional[Dict[int, set[str]]], Optional[int]]]]
) -> Tuple[str, List[Tuple[Dict[str, Any], List[Tuple[int, float]]]]]:
    os.environ["MARIOGRID_SILENT"] = "1"
    g_name, load_syms, cfg5_path, specs = args
    res = asyncio.run(_run_1m_group_async("2021-11-01", "2026-12-08", 61, cfg5_path, load_syms, specs, collect_cycles=False))
    return g_name, [(s, pts) for s, pts, _ in res]


class PoolMaskAwareTickRunner(TickBacktestRunner):
    """Расширяет TickBacktestRunner поддержкой каузальных динамических пулов и маски входов без look-ahead математикой."""

    def __init__(self, bt_dir: Path, cfg_path: Path, sched_map: Dict[str, Dict[int, set[str]]]):
        super().__init__(bt_dir, cfg_path=cfg_path)
        self._sched_map = sched_map

    def _build_slot(self, passport: StrategyPassport, sim_cfg: SimExecutionConfig, specs: Any, min_safety: float):
        sl = super()._build_slot(passport, sim_cfg, specs, min_safety)
        if passport.strategy_id in self._sched_map:
            sl.markov_engine = CausalDynamicPoolMarkovEngine(  # type: ignore[assignment]
                sl.markov_engine, self._sched_map[passport.strategy_id], MARIO14
            )
        return sl


def _build_portfolio_variants(base: StrategyPassport, schedules: Dict[str, Dict[int, set[str]]]) -> Dict[str, Tuple[Tuple[str, ...], List[Tuple[StrategyPassport, Optional[Dict[int, set[str]]], Optional[int]]]]]:
    g_t1 = [
        (_make_variant(base, "T1_14_RP12_c10", MARIO14, 10, 0.012, 60.0, 1000.0), None, 14),
        (_make_variant(base, "T1_14_RP15_c10", MARIO14, 10, 0.015, 60.0, 1000.0), None, 14),
        (_make_variant(base, "T1_14_RP15_nocap_c10", MARIO14, 10, 0.015, 60.0, 1_000_000.0), None, 14),
        (_make_variant(base, "T1_14_LIVE25_c10", MARIO14, 10, 0.025, 150.0, 1000.0), None, 14),
    ]
    g_t2 = [
        (_make_variant(base, "T2_18_RP12_c10", RANK20_40_MIX18, 10, 0.012, 60.0, 1000.0), None, 18),
        (_make_variant(base, "T2_18_RP15_c10", RANK20_40_MIX18, 10, 0.015, 60.0, 1000.0), None, 18),
        (_make_variant(base, "T2_18_RP15_nocap_c10", RANK20_40_MIX18, 10, 0.015, 60.0, 1_000_000.0), None, 18),
        (_make_variant(base, "T2_18_LIVE25_c10", RANK20_40_MIX18, 10, 0.025, 150.0, 1000.0), None, 18),
    ]
    g_all = [
        (_make_variant(base, "ALL_32_RP12_c10", ALL_32, 10, 0.012, 60.0, 1000.0), None, 32),
        (_make_variant(base, "ALL_32_RP12_c15", ALL_32, 15, 0.012, 60.0, 1000.0), None, 32),
        (_make_variant(base, "ALL_32_RP12_c20", ALL_32, 20, 0.012, 60.0, 1000.0), None, 32),
        (_make_variant(base, "ALL_32_RP15_c10", ALL_32, 10, 0.015, 60.0, 1000.0), None, 32),
        (_make_variant(base, "ALL_32_RP15_c15", ALL_32, 15, 0.015, 60.0, 1000.0), None, 32),
        (_make_variant(base, "ALL_32_RP15_nocap_c15", ALL_32, 15, 0.015, 60.0, 1_000_000.0), None, 32),
        (_make_variant(base, "ALL_32_LIVE25_c10", ALL_32, 10, 0.025, 150.0, 1000.0), None, 32),
        (_make_variant(base, "ALL_32_LIVE25_c15", ALL_32, 15, 0.025, 150.0, 1000.0), None, 32),
    ]
    g_wf12 = [
        (_make_variant(base, "WF_MARIO_TOP14_RP12_c10", ALL_32, 10, 0.012, 60.0, 1000.0), schedules["WF_MARIO_TOP14"], 14),
        (_make_variant(base, "WF_HIGH_ER_TOP14_RP12_c10", ALL_32, 10, 0.012, 60.0, 1000.0), schedules["WF_HIGH_ER_TOP14"], 14),
        (_make_variant(base, "WF_PAST_PF_180D_TOP14_RP12_c10", ALL_32, 10, 0.012, 60.0, 1000.0), schedules["WF_PAST_PF_180D_TOP14"], 14),
        (_make_variant(base, "WF_CHERRY_CORR_TOP14_RP12_c10", ALL_32, 10, 0.012, 60.0, 1000.0), schedules["WF_CHERRY_CORR_TOP14"], 14),
    ]
    g_wf15 = [
        (_make_variant(base, "WF_MARIO_TOP14_RP15_c10", ALL_32, 10, 0.015, 60.0, 1000.0), schedules["WF_MARIO_TOP14"], 14),
        (_make_variant(base, "WF_HIGH_ER_TOP14_RP15_c10", ALL_32, 10, 0.015, 60.0, 1000.0), schedules["WF_HIGH_ER_TOP14"], 14),
        (_make_variant(base, "WF_PAST_PF_180D_TOP14_RP15_c10", ALL_32, 10, 0.015, 60.0, 1000.0), schedules["WF_PAST_PF_180D_TOP14"], 14),
        (_make_variant(base, "WF_PAST_PF_180D_TOP19_RP15_c12", ALL_32, 12, 0.015, 60.0, 1000.0), schedules["WF_PAST_PF_180D_TOP19"], 19),
        (_make_variant(base, "WF_CHERRY_CORR_TOP14_RP15_c10", ALL_32, 10, 0.015, 60.0, 1000.0), schedules["WF_CHERRY_CORR_TOP14"], 14),
        (_make_variant(base, "WF_HIGH_ER_LOWCORR_TOP14_RP15_c10", ALL_32, 10, 0.015, 60.0, 1000.0), schedules["WF_HIGH_ER_LOWCORR_TOP14"], 14),
        (_make_variant(base, "WF_HIGH_CORR_TOP14_RP15_c10", ALL_32, 10, 0.015, 60.0, 1000.0), schedules["WF_HIGH_CORR_TOP14"], 14),
        (_make_variant(base, "WF_LOW_MID_CORR_TOP14_RP15_c10", ALL_32, 10, 0.015, 60.0, 1000.0), schedules["WF_LOW_MID_CORR_TOP14"], 14),
    ]
    return {"T1": (MARIO14, g_t1), "T2": (RANK20_40_MIX18, g_t2), "ALL32": (ALL_32, g_all), "WF12": (ALL_32, g_wf12), "WF15": (ALL_32, g_wf15)}


def _load_classic_mario_5y_table(mario_reports_dir: Path) -> List[Dict[str, Any]]:
    """Читает свежие 5Y/IS/OOS/6M бенчмарки классического Mario Alpha14 (T1_14, T2_18, ALL_32) без хардкода."""
    rows: List[Dict[str, Any]] = []
    wf_p = mario_reports_dir / "causal_pool_btc_corr_study.json"
    if wf_p.exists():
        wf = json.loads(wf_p.read_text(encoding="utf-8"))
        for r in wf.get("walk_forward_results", []):
            if r.get("id") in ("BENCH_STATIC_T1_14", "BENCH_STATIC_ALL_32", "WF_PAST_PF_180D_TOP19"):
                rows.append({
                    "name": f"Mario Alpha14 ({r['id']})",
                    "pool": 14 if "T1_14" in r["id"] else (19 if "TOP19" in r["id"] else 32),
                    "slots": 10,
                    "5y": r["5y"], "is_3y": r["is_3y"], "oos_2y": r["oos_2y"], "6m": r["6m"],
                })
    t2_p = mario_reports_dir / "tier1_tier2_pool_study.json"
    if t2_p.exists():
        t2d = json.loads(t2_p.read_text(encoding="utf-8"))
        for st_key in ("t2", "smart"):
            for r in t2d.get("stages", {}).get(st_key, {}).get("rows", []):
                rid = str(r.get("id", ""))
                if rid in ("T2_18__Alpha14__RP2.0_PR10_ss5", "T2_18__Alpha14__RP1.5_PR10_m60", "T2_18__Alpha14__RP1.2_PR10_m60", "SMART_T1+T2M5_19__Alpha14__RP2.0_PR13_ss6"):
                    rows.append({
                        "name": f"Mario Classic ({rid})",
                        "pool": int(r.get("syms_n", 18)), "slots": 10,
                        "5y": r["5y"], "is_3y": r.get("is_3y"), "oos_2y": r.get("oos_2y"), "6m": r["6m"],
                    })
    return rows


def _render_report_md(
    summaries_5y: Sequence[Dict[str, Any]],
    summaries_6m: Dict[str, Dict[str, Any]],
    factor_corrs: Sequence[Dict[str, Any]],
    coin_rows: Sequence[Dict[str, Any]],
    classic_rows: Sequence[Dict[str, Any]],
    ticks_info: Dict[str, Any],
) -> str:
    lines = [
        "# MarioGrid Pools (T1_14 | T2_18 | ALL_32), Causal Walk-Forward & BTC Correlation Study (Sorted)",
        "",
        "- **Паспорт:** `atr_grid_5x30_curpx_r3d.json` | **5Y окно (`1m-4pt`):** `2021-11-01 .. 2026-12-08` (IS `3Y: ..2024-10-31`, OOS `2Y: 2024-11-01..`)",
        f"- **6M окно (сырые `aggTrades`):** `2026-06-08 .. 2026-12-08` (220d 4H прогрев; тики T1=`{ticks_info.get('t1', 0):,}`, T2=`{ticks_info.get('t2', 0):,}`, ALL32+WF=`{ticks_info.get('all32', 0):,}`)",
        "",
        "## 1. Все пулы (`T1 | T2 | T1+T2`) и каузальные WF-правила (сортировка по 5Y Equity)",
        "",
        "| # | Вариант | Пул | Слоты | 5Y EndEq | 5Y DD% | ROI/DD | GeomC | 5Y PF | Циклов | WR% | IS 3Y (`ROI% / DD%`) | OOS 2Y (`ROI% / DD%`) | 6M aggTrades (`EndEq / ROI% / DD% / PF`) |",
        "|---:|:---|---:|---:|---:|---:|---:|---:|---:|---:|---:|:---:|:---:|:---:|",
    ]
    sorted_5y = sorted(summaries_5y, key=lambda x: float(x["end_equity_usd"]), reverse=True)
    for idx, s in enumerate(sorted_5y, start=1):
        sid = s["strategy_id"]
        is3, oos2 = s["is_3y"], s["oos_2y"]
        r6 = summaries_6m.get(sid)
        c6 = f"`${r6['end_equity_usd']:,.2f}` ({r6['roi_pct']:+.1f}% / {r6['max_dd_pct']:.1f}% / PF {r6['pf']:.2f})" if r6 else "—"
        lines.append(
            f"| {idx} | **{sid}** | `{s['pool_size']}` | `{s['max_open_grids']}` | `${s['end_equity_usd']:,.2f}` | `{s['max_dd_pct']:.1f}%` | `{s['calmar']:.2f}` | `{s['geom_calmar']:.2f}` | `{s['pf']:.2f}` | "
            f"`{s['cycles']}` | `{s['wr_pct']:.1f}%` | `{is3['roi_pct']:+.1f}% / {is3['max_dd_pct']:.1f}%` | `{oos2['roi_pct']:+.1f}% / {oos2['max_dd_pct']:.1f}%` | {c6} |"
        )
    for c in sorted(classic_rows, key=lambda x: float(x["5y"]["end_eq"]), reverse=True):
        r5, ri, ro, r6 = c["5y"], c.get("is_3y"), c.get("oos_2y"), c.get("6m")
        dd5 = float(r5["max_dd_pct"])
        roi_dd = (float(r5["roi_pct"]) / dd5) if dd5 > 0.0 else 0.0
        s_is = f"{ri['roi_pct']:+.1f}% / {ri['max_dd_pct']:.1f}%" if isinstance(ri, dict) else "—"
        s_oos = f"{ro['roi_pct']:+.1f}% / {ro['max_dd_pct']:.1f}%" if isinstance(ro, dict) else "—"
        s_6m = f"`${r6['end_eq']:,.2f}` ({r6['roi_pct']:+.1f}% / {r6['max_dd_pct']:.1f}% / PF {r6['pf']:.2f})" if isinstance(r6, dict) else "—"
        lines.append(
            f"| — | *{c['name']}* | `{c['pool']}` | `{c['slots']}` | `${r5['end_eq']:,.2f}` | `{dd5:.1f}%` | `{roi_dd:.2f}` | `{r5['calmar']:.2f}` | `{r5['pf']:.2f}` | "
            f"`{r5['trades']}` | `{r5['wr_pct']:.1f}%` | {s_is} | {s_oos} | {s_6m} |"
        )

    lines.extend(["", "## 2. Погодовой PnL топ-конфигураций (`$`)", "", "| Вариант | 2021 | 2022 | 2023 | 2024 | 2025 | 2026 | Avg Cyc 5Y |", "|:---|---:|---:|---:|---:|---:|---:|---:|"])
    for s in sorted_5y[:16]:
        yp = s["yearly_pnl_usd"]
        vals = " | ".join(f"`${yp.get(str(y), 0.0):+,.0f}`" for y in range(2021, 2027))
        lines.append(f"| **{s['strategy_id']}** | {vals} | `${s['avg_cycle_pnl_usd']:+.2f}` |")

    lines.extend(["", "## 3. Корреляция факторов с 5Y соло-доходностью `MarioGrid` (сортировка по `|Spearman PF|`)", "", "| # | Factor | Spearman vs 5Y PF | Pearson vs 5Y PF | Spearman vs 5Y Net | Pearson vs 5Y Net |", "|---:|:---|---:|---:|---:|---:|"])
    for idx, fc in enumerate(factor_corrs, start=1):
        lines.append(
            f"| {idx} | `{fc['factor']}` | `{fc['spearman_vs_5y_pf']:+.4f}` | `{fc['pearson_vs_5y_pf']:+.4f}` | `{fc['spearman_vs_5y_net']:+.4f}` | `{fc['pearson_vs_5y_net']:+.4f}` |"
        )

    lines.extend(["", "## 4. Соло-профиль всех 32 монет (`RP 1.5% eq, min=$60, max=$1,000`, сортировка по `5Y Solo Net`)", "", "| # | Symbol | Tier | Corr BTC (5Y) | Corr BTC (6M) | Beta BTC | Daily Vol% | Avg ER | Avg QVol (`$M`) | 5Y Solo Net | 5Y PF | 5Y Cyc | 6M Solo Net | 6M PF |", "|---:|:---|:---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"])
    for idx, r in enumerate(sorted(coin_rows, key=lambda x: float(x["solo_5y"]["net_pnl_usd"]), reverse=True), start=1):
        s5, s6 = r["solo_5y"], r["solo_6m"]
        lines.append(
            f"| {idx} | `{r['symbol']}` | `{r['tier']}` | `{r['corr_btc_5y']:+.3f}` | `{r['corr_btc_6m']:+.3f}` | `{r['beta_btc_5y']:.2f}` | `{r['daily_vol_pct']:.2f}%` | `{r['avg_er']:.3f}` | `{r['avg_qvol_m']:.1f}` | "
            f"`${s5['net_pnl_usd']:+,.2f}` | `{s5['pf']:.2f}` | `{s5['cycles']}` | `${s6['net_pnl_usd']:+,.2f}` | `{s6['pf']:.2f}` |"
        )
    return "\n".join(lines)


def main() -> None:
    p = argparse.ArgumentParser(description="MarioGrid T1 vs T2 vs ALL32 + Causal WF + BTC Correlation Study")
    p.add_argument("--phase", choices=("all", "solo", "5y", "6m"), default="all")
    p.add_argument("--workers", type=int, default=6)
    args = p.parse_args()

    t0 = time.perf_counter()
    rdir, cdir = BT_DIR / "REPORTS", BT_DIR / "CACHE"
    out_json, out_md = rdir / "grid_pools_wf_btc_study.json", rdir / "grid_pools_wf_btc_study.md"
    cfg5_all = _build_study_cfg(cdir / "study_cfg_5y_all32.json", ALL_32, "2021-11-01", "2026-12-08", 61)
    cfg6_1m = _build_study_cfg(cdir / "study_cfg_6m_1m32.json", ALL_32, "2026-06-08", "2026-12-08", 220)

    state: Dict[str, Any] = json.loads(out_json.read_text(encoding="utf-8")) if out_json.exists() else {}

    test_start_ms = date_to_utc_start_ms("2021-11-01")
    test_end_ms = date_to_utc_start_ms("2026-12-08") + DAY_MS - 1
    warmup_start_ms = test_start_ms - 61 * DAY_MS
    d_6m = (date_to_utc_start_ms("2026-06-08") - 1) // DAY_MS
    sim_start_day = (test_start_ms - 1) // DAY_MS

    print("Step 1/4: Extracting aligned 1m->daily series and 4H bars for 33 symbols...", flush=True)
    days, closes, qvols, rngs, bars_by_close = extract_daily_and_4h_from_1m(ALT_1M_DIRS, ALL_32 + ("BTCUSDT",), warmup_start_ms, test_end_ms)
    pos_sim = bisect_left(days, sim_start_day)
    pos_6m = bisect_left(days, d_6m)

    if args.phase in ("all", "solo") or "coin_profiles" not in state:
        print(f"Step 2/4: Running 32 standalone coins (5Y + 6M) with {args.workers} workers...", flush=True)
        coin_rows: List[Dict[str, Any]] = []
        standalone_cycles: Dict[str, List[Dict[str, Any]]] = {}
        with ProcessPoolExecutor(max_workers=max(1, args.workers)) as pool:
            for sym, s5, s6, cyc in pool.map(_solo_worker, [(s, cfg5_all, cfg6_1m) for s in ALL_32]):
                standalone_cycles[sym] = cyc
                st5 = compute_btc_corr_stats(closes[sym][pos_sim:], closes["BTCUSDT"][pos_sim:], qvols[sym][pos_sim:], rngs[sym][pos_sim:]) or {}
                st6 = compute_btc_corr_stats(closes[sym][pos_6m:], closes["BTCUSDT"][pos_6m:], qvols[sym][pos_6m:], rngs[sym][pos_6m:]) or {}
                row = {
                    "symbol": sym, "tier": "T1" if sym in MARIO14 else "T2",
                    "days": st5.get("days", 0), "corr_btc_5y": st5.get("corr_btc", 0.0), "corr_btc_6m": st6.get("corr_btc", 0.0),
                    "beta_btc_5y": st5.get("beta_btc", 0.0), "daily_vol_pct": st5.get("daily_vol_pct", 0.0),
                    "med_range_pct": st5.get("med_range_pct", 0.0), "avg_er": st5.get("avg_er", 0.0), "avg_qvol_m": st5.get("avg_qvol_m", 0.0),
                    "solo_5y": s5, "solo_6m": s6,
                }
                coin_rows.append(row)
                print(f"  [SOLO {row['tier']}] {sym:12s} | corr5Y={row['corr_btc_5y']:+.3f} ER={row['avg_er']:.3f} | 5Y Net=${s5['net_pnl_usd']:+8.2f} PF={s5['pf']:4.2f} | 6M Net=${s6['net_pnl_usd']:+7.2f}", flush=True)
        state["coin_profiles"] = sorted(coin_rows, key=lambda x: float(x["solo_5y"]["net_pnl_usd"]), reverse=True)
        state["standalone_cycles"] = standalone_cycles
        state["factor_correlations"] = compute_factor_correlations(coin_rows)
        atomic_write_json(out_json, state)

    schedules, wf_meta = build_causal_grid_schedules(
        days, closes, qvols, rngs, bars_by_close, ALL_32, MARIO14, RANK20_40_MIX18, sim_start_day, state["standalone_cycles"], rebalance_days=90
    )
    state["wf_meta"] = wf_meta
    app_cfg = StrictConfigLoader.read_json(ROOT_DIR / "MarioGridBot" / "CFG" / "app.json")
    base = StrictConfigLoader.load_strategy_passport(ROOT_DIR / "MarioGridBot" / "CFG" / "strategies" / "atr_grid_5x30_curpx_r3d.json", "base", app_cfg["active_strategies"]["markov_grid_main"])
    groups = _build_portfolio_variants(base, schedules)

    if args.phase in ("all", "5y") or "summaries_5y" not in state:
        print("Step 3/4: Running grouped 5Y (1m-4pt) Pool & WF variants...", flush=True)
        tasks_5y = [(g_name, l_syms, cfg5_all, g_specs) for g_name, (l_syms, g_specs) in groups.items()]
        summaries_5y: List[Dict[str, Any]] = []
        eq_5y: Dict[str, List[Tuple[int, float]]] = {}
        with ProcessPoolExecutor(max_workers=min(5, max(1, args.workers))) as pool:
            for g_name, results in pool.map(_group_worker, tasks_5y):
                for summ, pts in results:
                    summaries_5y.append(summ)
                    eq_5y[summ["strategy_id"]] = pts
                    print(f"  [5Y-{g_name}] {summ['strategy_id']:32s} | End=${summ['end_equity_usd']:10,.2f} | DD={summ['max_dd_pct']:5.1f}% | Cal={summ['calmar']:5.2f} | PF={summ['pf']:.2f} | IS={summ['is_3y']['roi_pct']:+6.1f}% | OOS={summ['oos_2y']['roi_pct']:+6.1f}%", flush=True)
        state["summaries_5y"] = summaries_5y
        atomic_write_json(out_json, state)
        top_eq = {s["strategy_id"]: eq_5y[s["strategy_id"]] for s in sorted(summaries_5y, key=lambda x: float(x["end_equity_usd"]), reverse=True)[:7]}
        _save_5y_png(top_eq, rdir / "grid_pools_wf_btc_5y.png", "MarioGrid Top Pools (T1 | T2 | ALL32 | WF) 5Y Equity (Log Scale)")

    if args.phase in ("all", "6m") or "summaries_6m" not in state:
        print("Step 4/4: Running 6M real-tick raw aggTrades (T1, T2, ALL32 + WF)...", flush=True)
        sched_map_6m = {p.strategy_id: sc for _l, specs_l in groups.values() for p, sc, _r in specs_l if sc is not None}
        ticks_info: Dict[str, int] = {}
        s6m_list: List[Dict[str, Any]] = []
        eq6m_all: Dict[str, List[Tuple[int, float]]] = {}

        pass_defs = [
            ("t1", MARIO14, [p for p, _sc, _r in groups["T1"][1]], False, "CACHE/study_t1_6m"),
            ("t2", RANK20_40_MIX18, [p for p, _sc, _r in groups["T2"][1]], False, "CACHE/study_t2_6m"),
            ("all32", ALL_32, [p for g in ("ALL32", "WF12", "WF15") for p, _sc, _r in groups[g][1]], True, "CACHE/study_all32_6m"),
        ]
        for key, syms, p_list, force_rec, c_sub in pass_defs:
            cfg6 = _build_study_cfg(cdir / f"study_cfg_6m_{key}.json", syms, "2026-06-08", "2026-12-08", 220, cache_sub=c_sub)
            out_6 = asyncio.run(PoolMaskAwareTickRunner(BT_DIR, cfg6, sched_map_6m).run(start_date="2026-06-08", end_date="2026-12-08", custom_passports=p_list, use_jit=True, raw_mode=False, force_recompile=force_rec))
            ticks_info[key] = out_6.total_ticks_scanned
            s6m_list.extend(out_6.summaries)
            eq6m_all.update(out_6.equity_series)
            for r in out_6.summaries:
                dd = float(r["max_dd_pct"])
                print(f"  [6M-{key}] {r['strategy_id']:32s} | End=${r['end_equity_usd']:9,.2f} ({r['roi_pct']:+6.1f}%) | DD={dd:5.2f}% | Cal={r['roi_pct']/dd if dd>0 else 0:5.2f} | PF={r['pf']:.2f}", flush=True)

        state["summaries_6m"] = s6m_list
        state["ticks_info"] = ticks_info
        top6 = {r["strategy_id"]: eq6m_all[r["strategy_id"]] for r in sorted(s6m_list, key=lambda x: float(x["end_equity_usd"]), reverse=True)[:6] if r["strategy_id"] in eq6m_all}
        _save_6m_png(top6, rdir / "grid_pools_wf_btc_6m.png")

    classic_rows = _load_classic_mario_5y_table(MARIO_CLASS_REPORTS_DIR)
    state["elapsed_sec"] = round(time.perf_counter() - t0, 2)
    atomic_write_json(out_json, state)
    by_6m = {r["strategy_id"]: r for r in state.get("summaries_6m", [])}
    out_md.write_text(_render_report_md(state["summaries_5y"], by_6m, state["factor_correlations"], state["coin_profiles"], classic_rows, state.get("ticks_info", {})), encoding="utf-8")
    print(f"\nDONE in {state['elapsed_sec']:.1f}s -> {out_md}", flush=True)


if __name__ == "__main__":
    main()
