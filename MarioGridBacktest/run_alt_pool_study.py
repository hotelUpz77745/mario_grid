# Path: MarioGridBacktest/run_alt_pool_study.py
# Role: Пятилетний (1m-4pt) и полугодовой потиковый (aggTrades) бэктест atr_grid_5x30_curpx_r3d на пуле Rank 20-40 (без Mario14)

from __future__ import annotations

import argparse
import asyncio
import datetime
import json
import os
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from dataclasses import replace
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np

os.environ.setdefault("MARIOGRID_SILENT", "1")
ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from MarioGridBot.CORE.config_loader import StrategyPassport, StrictConfigLoader
from MarioGridBot.CORE.models import Candle
from MarioGridBacktest.DATA.alt_pool_sync import MARIO14, RANK20_40_MIX18, TIER2_CLASSIC17_5Y, sync_aggtrades_range
from MarioGridBacktest.DATA.trade_source import (
    DAY_MS,
    _iter_year_months,
    date_to_utc_start_ms,
    load_benchmark_4h_from_1m_cache,
    load_funding_rates,
    load_specs_from_exchange_info_file,
)
from MarioGridBacktest.ENGINE.backtest_runner import TickBacktestRunner, _group_funding_by_day
from MarioGridBacktest.ENGINE.report_builder import load_mario_6m_benchmarks
from MarioGridBacktest.ENGINE.sim_broker import SimExecutionConfig
from MarioGridBacktest.run_fiveyear_1m import (
    HAS_MPL,
    Intrabar1mBacktestRunner,
    _calc_cagr,
    _save_5y_png,
    _yearly_pnl_from_monthly,
    load_mario_5y_benchmarks,
    load_month_day_batches_1m,
    load_warmup_4h_graceful,
)
from MarioGridBot.STORAGE.json_io import atomic_write_json

ROOT_DIR = Path(__file__).resolve().parent.parent
BT_DIR = Path(__file__).resolve().parent
ALT_1M_DIRS: Tuple[Path, ...] = (
    BT_DIR / "CACHE" / "alt_pool_1m",
    Path(r"C:\Users\user\Desktop\My_Pro\HP_EliteBook_735_old\MY\Mario\MarioBacktest\DATA\cache_1m"),
    Path(r"C:\Users\user\Desktop\My_Pro\HP_EliteBook_735_old\MY\CHERRY_ROD\CherryRodBacktest\DATA\cache_1m"),
)
ALT_FUND_DIR = BT_DIR / "CACHE" / "alt_pool_funding"
ALT_SPECS_FILE = BT_DIR / "CACHE" / "alt_pool_specs.json"
ALT_AGG_DIR = BT_DIR / "CACHE" / "alt_pool_aggtrades"
HRON_TRADES_DIR = Path(r"C:\Users\user\Desktop\My_Pro\HP_EliteBook_735_old\MY\HRON_3\cron3TradeBacktest\DATA\trades")
COCAND_TRADES_DIR = Path(r"C:\Users\user\Desktop\My_Pro\HP_EliteBook_735_old\MY\Cocand\BACKTEST\DATA\trades")
MARIO_REPORTS_DIR = Path(r"C:\Users\user\Desktop\My_Pro\HP_EliteBook_735_old\MY\Mario\MarioBacktest\REPORTS")


def _clone_passport(
    base: StrategyPassport,
    strategy_id: str,
    symbols: Tuple[str, ...],
    max_open_grids: int,
    sizing_profile: str,
) -> StrategyPassport:
    if sizing_profile == "rp15":
        sizing = replace(
            base.sizing,
            mode="risk_parity_grid",
            risk_per_trade_equity_ratio=0.015,
            risk_min_notional_usd=60.0,
            risk_max_notional_usd=1_000_000.0,
            risk_apply_multipliers=True,
        )
    elif sizing_profile == "live25":
        sizing = replace(
            base.sizing,
            mode="risk_parity_grid",
            risk_per_trade_equity_ratio=0.025,
            risk_min_notional_usd=150.0,
            risk_max_notional_usd=1000.0,
            risk_apply_multipliers=True,
        )
    elif sizing_profile == "fix25":
        sizing = replace(
            base.sizing,
            mode="risk_parity_grid",
            risk_per_trade_usd=25.0,
            risk_per_trade_equity_ratio=None,
            risk_min_notional_usd=100.0,
            risk_max_notional_usd=700.0,
            risk_apply_multipliers=True,
        )
    else:
        raise ValueError(f"Unknown sizing_profile: {sizing_profile}")
    return replace(
        base,
        slot_id=strategy_id,
        strategy_id=strategy_id,
        symbols=symbols,
        max_open_grids=int(max_open_grids),
        sizing=sizing,
    )


def build_alt_cfg_file(cfg_path: Path, symbols: Tuple[str, ...], start_date: str, end_date: str, warmup_days: int) -> Path:
    base_cfg = StrictConfigLoader.read_json(BT_DIR / "CFG" / "backtest.json")
    cfg = dict(base_cfg)
    cfg["period"] = {
        "start_date": start_date,
        "end_date": end_date,
        "warmup_days": int(warmup_days),
    }
    cfg["data_sources"] = {
        "trades_dirs": [str(HRON_TRADES_DIR), str(ALT_AGG_DIR)],
        "warmup_1m_dirs": [str(d) for d in ALT_1M_DIRS],
        "funding_dir": str(ALT_FUND_DIR),
        "specs_file": str(ALT_SPECS_FILE),
        "mario_reports_dir": str(MARIO_REPORTS_DIR),
    }
    cfg["symbols"] = list(symbols)
    cfg["passports"] = ["atr_grid_5x30_curpx_r3d.json"]
    atomic_write_json(cfg_path, cfg)
    return cfg_path


def _extract_subwindow_metrics(
    eq_pts: Sequence[Tuple[int, float]],
    sub_start_date: str,
    sub_end_date: str,
) -> Dict[str, Any]:
    s_ms = date_to_utc_start_ms(sub_start_date)
    e_ms = date_to_utc_start_ms(sub_end_date) + DAY_MS - 1
    before = [eq for ts, eq in eq_pts if ts < s_ms]
    win = [(ts, eq) for ts, eq in eq_pts if s_ms <= ts <= e_ms]
    if not win:
        return {"start_eq": 0.0, "end_eq": 0.0, "pnl_usd": 0.0, "roi_pct": 0.0, "max_dd_pct": 0.0}
    start_eq = float(before[-1]) if before else float(win[0][1])
    end_eq = float(win[-1][1])
    peak = start_eq
    max_dd_pct = 0.0
    for _, eq in win:
        if eq > peak:
            peak = eq
        if peak > 0.0:
            dd = (peak - eq) / peak * 100.0
            if dd > max_dd_pct:
                max_dd_pct = dd
    roi = ((end_eq / start_eq) - 1.0) * 100.0 if start_eq > 0.0 else 0.0
    return {
        "start_eq": round(start_eq, 2),
        "end_eq": round(end_eq, 2),
        "pnl_usd": round(end_eq - start_eq, 2),
        "roi_pct": round(roi, 2),
        "max_dd_pct": round(max_dd_pct, 2),
    }


def _find_eq_at_date(eq_pts: Sequence[Tuple[int, float]], date_str: str) -> Optional[float]:
    target_end = date_to_utc_start_ms(date_str) + DAY_MS - 1
    cand = [eq for ts, eq in eq_pts if ts <= target_end]
    return round(float(cand[-1]), 2) if cand else None


async def _run_1m_variant_async(
    start_date: str,
    end_date: str,
    warmup_days: int,
    variant: StrategyPassport,
    cfg_path: Path,
) -> Tuple[Dict[str, Any], List[Tuple[int, float]]]:
    runner = Intrabar1mBacktestRunner(BT_DIR, cfg_path=cfg_path)
    ex = runner.cfg["execution"]
    sim_cfg = SimExecutionConfig.from_dict(ex)
    min_safety = float(ex["min_notional_safety_pct"]) / 100.0
    specs = load_specs_from_exchange_info_file(ALT_SPECS_FILE)

    test_start_ms = date_to_utc_start_ms(start_date)
    test_end_ms = date_to_utc_start_ms(end_date) + DAY_MS - 1
    warmup_start_ms = test_start_ms - int(warmup_days) * DAY_MS
    period_days = ((test_end_ms + 1 - test_start_ms) // DAY_MS)

    slot = runner._build_slot(variant, sim_cfg, specs, min_safety)
    warmup_bars = load_warmup_4h_graceful(ALT_1M_DIRS, variant.symbols, warmup_start_ms, test_start_ms)
    bench_bars = load_benchmark_4h_from_1m_cache(
        ALT_1M_DIRS, variant.market_sentinel.benchmark_symbol, warmup_start_ms, test_end_ms + 1
    )
    for b in bench_bars:
        if b.close_ts_ms <= test_start_ms:
            slot.market_sentinel.update_benchmark(b)
    bench_by_close = {b.close_ts_ms: b for b in bench_bars if b.close_ts_ms > test_start_ms}

    warm_events: List[Tuple[int, str, Candle]] = []
    for sym, bars in warmup_bars.items():
        for c in bars:
            warm_events.append((int(c.close_ts_ms), sym, c))
    warm_events.sort(key=lambda x: (x[0], x[1]))
    for _, sym, c in warm_events:
        slot.aggregator.record_closed_candle(c)
        sig = slot.markov_engine.update_and_evaluate(sym, c)
        scan = slot.markov_engine.get_last_scan(sym)
        if scan and scan.get("regime_state"):
            slot.market_sentinel.update_symbol(sym, c, str(scan["regime_state"]))

    last_prices_arr = np.zeros(len(variant.symbols), dtype=np.float64)
    for idx, sym in enumerate(variant.symbols):
        bars = warmup_bars.get(sym, [])
        if bars:
            last_prices_arr[idx] = float(bars[-1].close)
            slot.broker.update_price(sym, float(bars[-1].close))
            slot.fsm.last_prices[sym] = float(bars[-1].close)

    raw_funding = load_funding_rates(ALT_FUND_DIR, variant.symbols, test_start_ms, test_end_ms)
    funding_by_day = _group_funding_by_day(variant.symbols, test_start_ms, test_end_ms, None, raw_funding)

    total_ticks = 0
    eq_pts: List[Tuple[int, float]] = [(test_start_ms, float(variant.start_balance_usd))]
    months = _iter_year_months(test_start_ms, test_end_ms + 1)

    for ym in months:
        batches = load_month_day_batches_1m(ALT_1M_DIRS, variant.symbols, ym, test_start_ms, test_end_ms + 1)
        for batch in batches:
            if slot.fsm.get_equity_usd() <= 0.0:
                eq_pts.append((batch.day_end_ms - 1, 0.0))
                continue
            total_ticks += int(batch.raw_tick_count)
            await runner.process_day_batch(
                batch,
                [slot],
                last_prices_arr,
                funding_by_day.get(batch.day_start_ms, []),
                precompiled_signals=None,
                bench_bars_by_close=bench_by_close,
                use_jit=True,
                raw_mode=False,
            )
            eq_now = float(slot.fsm.get_equity_usd())
            slot.metrics.record_equity_point(batch.day_end_ms - 1, eq_now)
            eq_pts.append((batch.day_end_ms - 1, eq_now))

    await runner._close_open_grids_end_of_sim([slot], test_end_ms)
    end_eq = float(slot.fsm.get_equity_usd())
    summary = slot.metrics.build_summary(
        end_equity_usd=end_eq,
        realized_balance_usd=float(slot.fsm.realized_balance_usd),
        open_grids_count=slot.fsm.count_active_grids(),
        total_ticks_scanned=total_ticks,
        event_ticks_processed=slot.event_ticks,
        period_days=period_days,
    )
    summary["pool_size"] = len(variant.symbols)
    summary["max_open_grids"] = variant.max_open_grids
    summary["cagr_pct"] = round(_calc_cagr(float(variant.start_balance_usd), end_eq, period_days), 2)
    dd = float(summary["max_dd_pct"])
    roi = float(summary["roi_pct"])
    summary["calmar"] = round(roi / dd, 2) if dd > 0.0 else 0.0
    summary["geom_calmar"] = round(float(summary["cagr_pct"]) / dd, 2) if dd > 0.0 else 0.0
    summary["yearly_pnl_usd"] = _yearly_pnl_from_monthly(summary["monthly_pnl_usd"])
    summary["eq_2026_11_18"] = _find_eq_at_date(eq_pts, "2026-11-18")
    summary["last6m_in_5y"] = _extract_subwindow_metrics(eq_pts, "2026-06-08", end_date)
    return summary, eq_pts


def _run_1m_variant_sync(args: Tuple[str, str, int, StrategyPassport, Path]) -> Tuple[Dict[str, Any], List[Tuple[int, float]]]:
    s_date, e_date, warm, variant, cfg_path = args
    return asyncio.run(_run_1m_variant_async(s_date, e_date, warm, variant, cfg_path))


def _render_5y_md(summaries: Sequence[Dict[str, Any]], mario_5y: Sequence[Dict[str, Any]], period_label: str) -> str:
    lines = [
        f"# MarioGrid Tier-2 Rank 20-40 Non-Mario 5Y Study ({period_label})",
        "",
        "- **Движок:** `Intrabar1mBacktestRunner` (1m-4pt, 0 look-ahead, 8h Funding, реальные спецификации Binance Futures)",
        "- **Паспорт:** `atr_grid_5x30_curpx_r3d.json` (без изменений)",
        f"- **RANK20_40_MIX18 (`18` монет):** `{', '.join(RANK20_40_MIX18)}`",
        f"- **TIER2_CLASSIC17_5Y (`17` монет):** `{', '.join(TIER2_CLASSIC17_5Y)}`",
        "",
        "## 1. Полная пятилетка (`2021-11-01 .. 2026-12-08`, старт `$1,000`)",
        "",
        "| Вариант | Монет | End Eq | ROI% | CAGR% | MaxDD% | Calmar | GeomC | Циклов | WR% | PF | Avg Cyc `$` | Avg R | Payoff | +Мес | Last-6M в 5Y (`ROI% / DD%`) |",
        "| :--- | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: | :---: |",
    ]
    for s in sorted(summaries, key=lambda x: float(x["end_equity_usd"]), reverse=True):
        s6 = s["last6m_in_5y"]
        lines.append(
            f"| **{s['strategy_id']}** | `{s['pool_size']}` | `${s['end_equity_usd']:,.2f}` | `{s['roi_pct']:+.1f}%` | "
            f"`{s['cagr_pct']:+.1f}%` | `{s['max_dd_pct']:.1f}%` | `{s['calmar']:.2f}` | `{s['geom_calmar']:.2f}` | "
            f"`{s['cycles']}` | `{s['wr_pct']:.1f}%` | `{s['pf']:.2f}` | `${s['avg_cycle_pnl_usd']:+.2f}` | "
            f"`{s['avg_r_multiple']:+.3f}R` | `{s['payoff_ratio']:.2f}` | `{s['positive_months']}` | "
            f"`${s6['pnl_usd']:+,.0f}` (`{s6['roi_pct']:+.1f}% / {s6['max_dd_pct']:.1f}%`) |"
        )
    for b in mario_5y:
        b_dd = float(b["max_dd_pct"])
        b_cagr = _calc_cagr(1000.0, float(b["end_equity_usd"]), 1844)
        b_cal = (float(b["roi_pct"]) / b_dd) if b_dd > 0.0 else 0.0
        b_gc = (b_cagr / b_dd) if b_dd > 0.0 else 0.0
        b_tr = b.get("trades", b.get("trades_or_cycles", 0))
        b_avg = float(b.get("avg_trade_pnl_usd", b.get("avg_trade_usd", 0.0)))
        lines.append(
            f"| *{b['name']}* | `14` | `${b['end_equity_usd']:,.2f}` | `{b['roi_pct']:+.1f}%` | "
            f"`{b_cagr:+.1f}%` | `{b_dd:.1f}%` | `{b_cal:.2f}` | `{b_gc:.2f}` | "
            f"`{b_tr}` | `{b['wr_pct']:.1f}%` | `{b['pf']:.2f}` | `${b_avg:+.2f}` | "
            f"`—` | `—` | `—` | `—` |"
        )

    lines.extend(["", "## 2. Погодовой PnL (`$`)", "", "| Вариант | 2021 | 2022 | 2023 | 2024 | 2025 | 2026 |", "| :--- | ---: | ---: | ---: | ---: | ---: | ---: |"])
    for s in sorted(summaries, key=lambda x: float(x["end_equity_usd"]), reverse=True):
        yp = s["yearly_pnl_usd"]
        vals = " | ".join(f"`${yp.get(str(y), 0.0):+,.0f}`" for y in range(2021, 2027))
        lines.append(f"| **{s['strategy_id']}** | {vals} |")

    lines.extend(["", "## 3. Топ и низ монет (`RANK20_40_MIX18`, `T2_18_RP15_c10`)", ""])
    rep = next((s for s in summaries if s["strategy_id"] == "T2_18_RP15_c10"), summaries[0])
    coins = sorted(rep["per_coin"].items(), key=lambda kv: float(kv[1]["net_pnl_usd"]), reverse=True)
    lines.append("| Монета | Циклы | WR% | Fills | Net PnL (`$`) | Fees (`$`) | Funding (`$`) |")
    lines.append("| :--- | ---: | ---: | ---: | ---: | ---: | ---: |")
    for sym, cd in coins:
        wr_c = (cd["wins"] / cd["cycles"] * 100.0) if cd["cycles"] > 0 else 0.0
        lines.append(
            f"| `{sym}` | `{cd['cycles']}` | `{wr_c:.1f}%` | `{cd['fills']}` | "
            f"`${cd['net_pnl_usd']:+,.2f}` | `${-abs(cd['fees_usd']):+.2f}` | `${cd['funding_usd']:+.2f}` |"
        )
    return "\n".join(lines)


def _render_6m_md(
    summaries: Sequence[Dict[str, Any]],
    m14_6m: Sequence[Dict[str, Any]],
    mario_6m: Sequence[Dict[str, Any]],
    check_1m: Optional[Dict[str, Any]],
    total_ticks: int,
    elapsed_sec: float,
) -> str:
    lines = [
        "# MarioGrid Tier-2 Rank 20-40 Non-Mario 6M Tick-by-Tick Report (2026-06-08 .. 2026-12-08)",
        "",
        f"- **Движок:** `TickBacktestRunner` по сырым `aggTrades` (`{total_ticks:,}` трейдов, время прогона `{elapsed_sec:.1f}s`, `220d` 4H прогрев, 8h Funding)",
        f"- **Пул (`18` монет, Rank #20-#40 без `Mario14` и Top-15):** `{', '.join(RANK20_40_MIX18)}`",
        "",
        "## 1. Сводная таблица за 6 месяцев (старт `$1,000`, сырые `aggTrades`)",
        "",
        "| Стратегия / Пул | End Eq | Net PnL | ROI% | MaxDD% | Calmar | Циклов | Fills | Rebuilds | WR% | PF | Avg Cyc `$` | Avg R | Payoff | Fees | Fund | +Мес |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |",
    ]
    for s in sorted(summaries, key=lambda x: float(x["end_equity_usd"]), reverse=True):
        dd = float(s["max_dd_pct"])
        cal = float(s["roi_pct"]) / dd if dd > 0.0 else 0.0
        lines.append(
            f"| **{s['strategy_id']}** | `${s['end_equity_usd']:,.2f}` | `${s['net_pnl_usd']:+,.2f}` | `{s['roi_pct']:+.2f}%` | "
            f"`{dd:.2f}%` | `{cal:.2f}` | `{s['cycles']}` | `{s['grid_fills_total']}` | `{s['rebuilds_total']}` | "
            f"`{s['wr_pct']:.1f}%` | `{s['pf']:.2f}` | `${s['avg_cycle_pnl_usd']:+.2f}` | `{s['avg_r_multiple']:+.3f}R` | "
            f"`{s['payoff_ratio']:.2f}` | `${s['fees_usd']:+.2f}` | `${s['funding_usd']:+.2f}` | `{s['positive_months']}` |"
        )
    if check_1m is not None:
        dd = float(check_1m["max_dd_pct"])
        cal = float(check_1m["roi_pct"]) / dd if dd > 0.0 else 0.0
        lines.append(
            f"| *1m-4pt Calibration (`T2_18_RP15_c10`)* | `${check_1m['end_equity_usd']:,.2f}` | `${check_1m['net_pnl_usd']:+,.2f}` | "
            f"`{check_1m['roi_pct']:+.2f}%` | `{dd:.2f}%` | `{cal:.2f}` | `{check_1m['cycles']}` | `{check_1m['grid_fills_total']}` | "
            f"`{check_1m['rebuilds_total']}` | `{check_1m['wr_pct']:.1f}%` | `{check_1m['pf']:.2f}` | `${check_1m['avg_cycle_pnl_usd']:+.2f}` | "
            f"`{check_1m['avg_r_multiple']:+.3f}R` | `{check_1m['payoff_ratio']:.2f}` | `${check_1m['fees_usd']:+.2f}` | `${check_1m['funding_usd']:+.2f}` | `{check_1m['positive_months']}` |"
        )
    for s in m14_6m:
        dd = float(s["max_dd_pct"])
        cal = float(s["roi_pct"]) / dd if dd > 0.0 else 0.0
        lines.append(
            f"| *Control Mario14: {s['strategy_id']}* | `${s['end_equity_usd']:,.2f}` | `${s['net_pnl_usd']:+,.2f}` | `{s['roi_pct']:+.2f}%` | "
            f"`{dd:.2f}%` | `{cal:.2f}` | `{s['cycles']}` | `{s['grid_fills_total']}` | `{s.get('rebuilds_total', 0)}` | "
            f"`{s['wr_pct']:.1f}%` | `{s['pf']:.2f}` | `${s['avg_cycle_pnl_usd']:+.2f}` | `{s['avg_r_multiple']:+.3f}R` | "
            f"`{s['payoff_ratio']:.2f}` | `${s['fees_usd']:+.2f}` | `${s['funding_usd']:+.2f}` | `{s['positive_months']}` |"
        )
    for b in mario_6m:
        dd = float(b["max_dd_pct"])
        cal = float(b["roi_pct"]) / dd if dd > 0.0 else 0.0
        lines.append(
            f"| *Mario14 Bench: {b['name']}* | `${b['end_equity_usd']:,.2f}` | `${b['net_pnl_usd']:+,.2f}` | `{b['roi_pct']:+.2f}%` | "
            f"`{dd:.2f}%` | `{cal:.2f}` | `{b['trades_or_cycles']}` | `—` | `—` | `{b['wr_pct']:.1f}%` | `{b['pf']:.2f}` | "
            f"`—` | `—` | `—` | `${b['fees_usd']:+.2f}` | `${b['funding_usd']:+.2f}` | `{b['positive_months']}` |"
        )

    lines.extend(["", "## 2. Помесячный PnL (`$`) и разбор монет (`T2_18_6M_live25_c10` / `T2_18_6M_RP15_c10`)", ""])
    for s in sorted(summaries, key=lambda x: float(x["end_equity_usd"]), reverse=True):
        lines.append(f"- **`{s['strategy_id']}`** (`DirGross=${s['directional_gross_usd']:+.2f}`, `PPMicro=${s['pingpong_micro_gross_usd']:+.2f}`): `{json.dumps(s['monthly_pnl_usd'], ensure_ascii=False)}` | `exits={json.dumps(s['exit_reasons'])}`")

    rep = next((s for s in summaries if s["strategy_id"] == "T2_18_6M_live25_c10"), summaries[0])
    lines.extend(["", f"### Вклад всех 18 монет (`{rep['strategy_id']}`)", "", "| Монета | Циклы | WR% | Fills | Net PnL (`$`) | Fees (`$`) | Funding (`$`) |", "| :--- | ---: | ---: | ---: | ---: | ---: | ---: |"])
    for sym, cd in sorted(rep["per_coin"].items(), key=lambda kv: float(kv[1]["net_pnl_usd"]), reverse=True):
        wr_c = (cd["wins"] / cd["cycles"] * 100.0) if cd["cycles"] > 0 else 0.0
        lines.append(
            f"| `{sym}` | `{cd['cycles']}` | `{wr_c:.1f}%` | `{cd['fills']}` | "
            f"`${cd['net_pnl_usd']:+,.2f}` | `${-abs(cd['fees_usd']):+.2f}` | `${cd['funding_usd']:+.2f}` |"
        )
    return "\n".join(lines)


def _save_6m_png(eq_series: Dict[str, List[Tuple[int, float]]], png_path: Path) -> Optional[Path]:
    if not HAS_MPL or not eq_series:
        return None
    import matplotlib.dates as mdates
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(11, 5.5), dpi=130)
    fig.patch.set_facecolor("#0f1419")
    ax.set_facecolor("#151c24")
    palette = ["#26a69a", "#42a5f5", "#ffca28", "#ab47bc", "#ef5350"]
    for idx, (sid, pts) in enumerate(sorted(eq_series.items(), key=lambda kv: kv[1][-1][1] if kv[1] else 0.0, reverse=True)):
        if not pts:
            continue
        xs = [datetime.datetime.fromtimestamp(t / 1000.0, tz=datetime.timezone.utc) for t, _ in pts]
        ys = [eq for _, eq in pts]
        ax.plot(xs, ys, label=f"{sid} (${ys[-1]:,.0f})", linewidth=1.9, color=palette[idx % len(palette)])
    ax.axhline(1000.0, color="#78909c", linestyle="--", linewidth=1.0, alpha=0.7)
    ax.set_title("MarioGrid Rank 20-40 Non-Mario 6M Real-Tick Equity (2026-06-08 .. 2026-12-08)", color="#eceff1", fontsize=12)
    ax.set_ylabel("Equity (USDT)", color="#cfd8dc")
    ax.tick_params(colors="#b0bec5")
    ax.grid(color="#263238", linestyle=":", linewidth=0.8)
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y-%m-%d"))
    fig.autofmt_xdate()
    ax.legend(facecolor="#151c24", edgecolor="#37474f", labelcolor="#eceff1", fontsize=9)
    for sp in ax.spines.values():
        sp.set_color("#37474f")
    png_path.parent.mkdir(parents=True, exist_ok=True)
    fig.tight_layout()
    fig.savefig(png_path, facecolor=fig.get_facecolor())
    plt.close(fig)
    return png_path


def run_5y_suite(workers: int = 4) -> None:
    t0 = time.time()
    app_cfg = StrictConfigLoader.read_json(ROOT_DIR / "MarioGridBot" / "CFG" / "app.json")
    slot_cfg = app_cfg["active_strategies"]["markov_grid_main"]
    base = StrictConfigLoader.load_strategy_passport(
        ROOT_DIR / "MarioGridBot" / "CFG" / "strategies" / "atr_grid_5x30_curpx_r3d.json",
        slot_id="base",
        slot_cfg=slot_cfg,
    )
    cfg_path = build_alt_cfg_file(BT_DIR / "CACHE" / "alt_pool_backtest_cfg_5y.json", RANK20_40_MIX18, "2021-11-01", "2026-12-08", 61)
    variants = [
        _clone_passport(base, "M14_RP15_c10", MARIO14, 10, "rp15"),
        _clone_passport(base, "T2_CL17_RP15_c10", TIER2_CLASSIC17_5Y, 10, "rp15"),
        _clone_passport(base, "T2_CL17_live25_c10", TIER2_CLASSIC17_5Y, 10, "live25"),
        _clone_passport(base, "T2_18_RP15_c10", RANK20_40_MIX18, 10, "rp15"),
        _clone_passport(base, "T2_18_RP15_c15", RANK20_40_MIX18, 15, "rp15"),
        _clone_passport(base, "T2_18_live25_c10", RANK20_40_MIX18, 10, "live25"),
        _clone_passport(base, "T2_18_fix25_c10", RANK20_40_MIX18, 10, "fix25"),
    ]
    tasks = [("2021-11-01", "2026-12-08", 61, v, cfg_path) for v in variants]
    summaries: List[Dict[str, Any]] = []
    eq_series: Dict[str, List[Tuple[int, float]]] = {}
    with ProcessPoolExecutor(max_workers=max(1, int(workers))) as pool:
        for summ, pts in pool.map(_run_1m_variant_sync, tasks):
            summaries.append(summ)
            eq_series[summ["strategy_id"]] = pts
            print(
                f"  [5Y DONE] {summ['strategy_id']:20s} | EndEq=${summ['end_equity_usd']:10,.2f} | "
                f"DD={summ['max_dd_pct']:5.1f}% | Cal={summ['calmar']:5.2f} | PF={summ['pf']:.2f} | eq@11-18={summ['eq_2026_11_18']}",
                flush=True,
            )

    mario_5y = load_mario_5y_benchmarks(MARIO_REPORTS_DIR)
    reports_dir = BT_DIR / "REPORTS"
    atomic_write_json(
        reports_dir / "alt_pool_5y.json",
        {
            "period": "2021-11-01..2026-12-08",
            "elapsed_sec": round(time.time() - t0, 2),
            "rank20_40_mix18": list(RANK20_40_MIX18),
            "tier2_classic17_5y": list(TIER2_CLASSIC17_5Y),
            "summaries": summaries,
            "mario_5y_benchmarks": mario_5y,
        },
    )
    md = _render_5y_md(summaries, mario_5y, "2021-11-01 .. 2026-12-08")
    (reports_dir / "alt_pool_5y.md").write_text(md, encoding="utf-8")
    _save_5y_png(eq_series, reports_dir / "alt_pool_5y.png", "MarioGrid Rank 20-40 Non-Mario 5Y vs Mario14 (Log Scale)")
    print(f"\n5Y Study completed in {time.time() - t0:.1f}s -> REPORTS/alt_pool_5y.{{md,json,png}}", flush=True)


def run_6m_tick_suite() -> None:
    t0 = time.time()
    sync_info = sync_aggtrades_range(
        symbols=RANK20_40_MIX18,
        start_date="2026-06-08",
        end_date="2026-12-08",
        cache_dir=ALT_AGG_DIR,
        read_only_dirs=[HRON_TRADES_DIR, COCAND_TRADES_DIR],
        max_workers=12,
        verbose=True,
    )
    if sync_info["error_count"] > 0:
        raise RuntimeError(f"aggTrades incomplete: {sync_info['errors'][:5]}")

    app_cfg = StrictConfigLoader.read_json(ROOT_DIR / "MarioGridBot" / "CFG" / "app.json")
    slot_cfg = app_cfg["active_strategies"]["markov_grid_main"]
    base = StrictConfigLoader.load_strategy_passport(
        ROOT_DIR / "MarioGridBot" / "CFG" / "strategies" / "atr_grid_5x30_curpx_r3d.json",
        slot_id="base",
        slot_cfg=slot_cfg,
    )
    cfg_path = build_alt_cfg_file(BT_DIR / "CACHE" / "alt_pool_backtest_cfg_6m.json", RANK20_40_MIX18, "2026-06-08", "2026-12-08", 220)
    passports_6m = [
        _clone_passport(base, "T2_18_6M_RP15_c10", RANK20_40_MIX18, 10, "rp15"),
        _clone_passport(base, "T2_18_6M_RP15_c15", RANK20_40_MIX18, 15, "rp15"),
        _clone_passport(base, "T2_18_6M_live25_c10", RANK20_40_MIX18, 10, "live25"),
        _clone_passport(base, "T2_18_6M_fix25_c10", RANK20_40_MIX18, 10, "fix25"),
    ]
    runner = TickBacktestRunner(BT_DIR, cfg_path=cfg_path)
    out = asyncio.run(
        runner.run(
            start_date="2026-06-08",
            end_date="2026-12-08",
            custom_passports=passports_6m,
            use_jit=True,
            raw_mode=False,
            force_recompile=True,
        )
    )
    check_1m_summ, _ = _run_1m_variant_sync(("2026-06-08", "2026-12-08", 220, passports_6m[0], cfg_path))

    m14_json = BT_DIR / "REPORTS" / "halfyear_champion_vs_mario_v3.json"
    m14_6m: List[Dict[str, Any]] = []
    if m14_json.exists():
        raw_m14 = json.loads(m14_json.read_text(encoding="utf-8"))
        m14_6m = [s for s in raw_m14.get("summaries", []) if s["strategy_id"] in ("Grid_5x30_r3d_RP25fix_c700", "Grid_5x30_r3d_RP15_comp", "Grid_5x30_r3d_live_c1000")]
    mario_6m = load_mario_6m_benchmarks(MARIO_REPORTS_DIR)

    reports_dir = BT_DIR / "REPORTS"
    atomic_write_json(
        reports_dir / "alt_pool_6m.json",
        {
            "period": "2026-06-08..2026-12-08",
            "total_ticks_scanned": out.total_ticks_scanned,
            "elapsed_sec": round(time.time() - t0, 2),
            "sync_info": sync_info,
            "rank20_40_mix18": list(RANK20_40_MIX18),
            "summaries": out.summaries,
            "check_1m_rp15_c10": check_1m_summ,
            "mario14_grid_6m": m14_6m,
            "mario_6m_benchmarks": mario_6m,
        },
    )
    md = _render_6m_md(out.summaries, m14_6m, mario_6m, check_1m_summ, out.total_ticks_scanned, time.time() - t0)
    (reports_dir / "alt_pool_6m.md").write_text(md, encoding="utf-8")
    _save_6m_png(out.equity_series, reports_dir / "alt_pool_6m.png")
    print(f"\n6M Tick Study ({out.total_ticks_scanned:,} ticks) finished in {time.time() - t0:.1f}s -> REPORTS/alt_pool_6m.{{md,json,png}}", flush=True)


def main() -> None:
    p = argparse.ArgumentParser(description="MarioGrid Non-Mario Rank 20-40 5Y + 6M Tick Study")
    p.add_argument("--phase", choices=("5y", "6m", "all"), default="5y")
    p.add_argument("--workers", type=int, default=4)
    args = p.parse_args()
    if args.phase in ("5y", "all"):
        run_5y_suite(workers=args.workers)
    if args.phase in ("6m", "all"):
        run_6m_tick_suite()


if __name__ == "__main__":
    main()
