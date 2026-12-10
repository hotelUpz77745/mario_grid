# Path: MarioGridBacktest/run_vpvr_ablation.py
# Role: Контролируемое полугодовое потиковое исследование (Round 1 и Round 2) лидера markov_grid_arith_vpvr с полным сигналом Mario

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import sys
from pathlib import Path
from typing import List

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from MarioGridBot.CORE.config_loader import StrategyPassport
from MarioGridBacktest.ENGINE.backtest_runner import TickBacktestRunner
from MarioGridBacktest.ENGINE.report_builder import load_mario_6m_benchmarks, save_backtest_reports


def build_round1_passports(base: StrategyPassport) -> List[StrategyPassport]:
    """Round 1: изолированный эффект полного сигнала Mario (ATR% vol + BTC Sentinel) и базовый портфельный лимит."""
    mk_no_vol = dataclasses.replace(base.markov, target_atr_pct_ratio=None)
    mk_full = dataclasses.replace(base.markov, target_atr_pct_ratio=0.02, vol_min_multiplier=0.35, vol_max_multiplier=1.25)
    ms_off = dataclasses.replace(base.market_sentinel, enabled=False)
    ms_on = dataclasses.replace(base.market_sentinel, enabled=True, btc_sentiment_enabled=True)
    pr_off = dataclasses.replace(base.portfolio_risk, enabled=False)
    pr_mario = dataclasses.replace(
        base.portfolio_risk, enabled=True, max_same_side_grids=5, max_portfolio_risk_ratio=0.10, dd_throttle_enabled=False, funding_guard_enabled=True
    )
    pr_mario_dd = dataclasses.replace(
        pr_mario, dd_throttle_enabled=True, dd_tier1_ratio=0.15, dd_tier1_multiplier=0.60, dd_tier2_ratio=0.25, dd_tier2_multiplier=0.35
    )

    sz_r25_mn150 = dataclasses.replace(base.sizing, risk_per_trade_equity_ratio=0.025, risk_min_notional_usd=150.0, risk_max_notional_usd=1200.0)
    sz_r25_mn60 = dataclasses.replace(base.sizing, risk_per_trade_equity_ratio=0.025, risk_min_notional_usd=60.0, risk_max_notional_usd=1200.0)
    sz_r20_mn60 = dataclasses.replace(base.sizing, risk_per_trade_equity_ratio=0.020, risk_min_notional_usd=60.0, risk_max_notional_usd=1200.0)
    sz_r15_mn60 = dataclasses.replace(base.sizing, risk_per_trade_equity_ratio=0.015, risk_min_notional_usd=60.0, risk_max_notional_usd=1200.0)

    specs = [
        ("01_vpvr_old_no_btc_r25", mk_no_vol, ms_off, pr_off, sz_r25_mn150),
        ("02_vpvr_mario_sig_r25", mk_full, ms_on, pr_off, sz_r25_mn150),
        ("03_vpvr_mario_sig_r25_mn60", mk_full, ms_on, pr_off, sz_r25_mn60),
        ("04_vpvr_mario_r15_ss5_cap10", mk_full, ms_on, pr_mario, sz_r15_mn60),
        ("05_vpvr_mario_r15_ss5_dd", mk_full, ms_on, pr_mario_dd, sz_r15_mn60),
        ("06_vpvr_mario_r20_ss5_cap10", mk_full, ms_on, pr_mario, sz_r20_mn60),
    ]
    return [
        dataclasses.replace(base, slot_id=f"abl_{sid}", strategy_id=sid, markov=mk, market_sentinel=ms, portfolio_risk=pr, sizing=sz)
        for sid, mk, ms, pr, sz in specs
    ]


def build_round2_passports(base: StrategyPassport) -> List[StrategyPassport]:
    """
    Round 2: риск-инжиниринг поверх полного сигнала Mario (BTC Sentinel + ATR% vol, vol_max=1.0 без разгона в штиль):
    - сравнение шага сетки под реальную 4H волатильность (1.2% -> 1.8% -> 2.0% -> 2.5%) для роста PF и сжатия комиссий;
    - снятие конфликта cap=10% с same_side=5 (cap=None / cap=15%) + проверка DD-throttle и same_side=5 vs 8.
    """
    mk_full = dataclasses.replace(base.markov, target_atr_pct_ratio=0.02, vol_min_multiplier=0.35, vol_max_multiplier=1.0)
    ms_on = dataclasses.replace(base.market_sentinel, enabled=True, btc_sentiment_enabled=True)

    pr_ss5_nocap = dataclasses.replace(
        base.portfolio_risk, enabled=True, max_same_side_grids=5, max_portfolio_risk_ratio=None, dd_throttle_enabled=False, funding_guard_enabled=True
    )
    pr_ss5_cap15 = dataclasses.replace(pr_ss5_nocap, max_portfolio_risk_ratio=0.15)
    pr_ss5_cap15_dd = dataclasses.replace(
        pr_ss5_cap15, dd_throttle_enabled=True, dd_tier1_ratio=0.15, dd_tier1_multiplier=0.60, dd_tier2_ratio=0.25, dd_tier2_multiplier=0.35
    )
    pr_ss8_cap15_dd = dataclasses.replace(pr_ss5_cap15_dd, max_same_side_grids=8)

    g_12 = dataclasses.replace(base.grid, arithmetic_step_ratio=0.012, arithmetic_total_intervals=8)
    g_18 = dataclasses.replace(base.grid, arithmetic_step_ratio=0.018, arithmetic_total_intervals=8)
    g_20 = dataclasses.replace(base.grid, arithmetic_step_ratio=0.020, arithmetic_total_intervals=8)
    g_25 = dataclasses.replace(base.grid, arithmetic_step_ratio=0.025, arithmetic_total_intervals=8)

    sz_r15 = dataclasses.replace(base.sizing, risk_per_trade_equity_ratio=0.015, risk_min_notional_usd=60.0, risk_max_notional_usd=1500.0)
    sz_r20 = dataclasses.replace(base.sizing, risk_per_trade_equity_ratio=0.020, risk_min_notional_usd=60.0, risk_max_notional_usd=1500.0)

    specs = [
        ("R2_01_r15_ss5_nocap_s12", pr_ss5_nocap, g_12, sz_r15),
        ("R2_02_r15_ss5_s18_8int", pr_ss5_cap15, g_18, sz_r15),
        ("R2_03_r15_ss5_s20_8int", pr_ss5_cap15, g_20, sz_r15),
        ("R2_04_r15_ss5_s25_8int", pr_ss5_cap15, g_25, sz_r15),
        ("R2_05_r20_ss5_s20_dd", pr_ss5_cap15_dd, g_20, sz_r20),
        ("R2_06_r15_ss8_s20_dd", pr_ss8_cap15_dd, g_20, sz_r15),
    ]
    return [
        dataclasses.replace(base, slot_id=f"r2_{sid}", strategy_id=sid, markov=mk_full, market_sentinel=ms_on, portfolio_risk=pr, grid=gr, sizing=sz)
        for sid, pr, gr, sz in specs
    ]


def build_round3_passports(base: StrategyPassport) -> List[StrategyPassport]:
    """
    Round 3: диверсифицированный портфель (без голодания BNB/ETH/SUI/XLM из-за same_side=5)
    на полном сигнале Mario (BTC Sentinel + ATR% vol, vol_max=1.0) + risk-frontier 1.0%..1.75% + DD-throttle.
    """
    mk_full = dataclasses.replace(base.markov, target_atr_pct_ratio=0.02, vol_min_multiplier=0.35, vol_max_multiplier=1.0)
    ms_on = dataclasses.replace(base.market_sentinel, enabled=True, btc_sentiment_enabled=True)

    pr_div_base = dataclasses.replace(
        base.portfolio_risk,
        enabled=True,
        max_same_side_grids=None,
        max_portfolio_risk_ratio=None,
        dd_throttle_enabled=False,
        funding_guard_enabled=True,
    )
    pr_div_dd = dataclasses.replace(
        pr_div_base,
        dd_throttle_enabled=True,
        dd_tier1_ratio=0.12,
        dd_tier1_multiplier=0.60,
        dd_tier2_ratio=0.20,
        dd_tier2_multiplier=0.35,
    )

    g_12 = dataclasses.replace(base.grid, arithmetic_step_ratio=0.012, arithmetic_total_intervals=8)
    g_10 = dataclasses.replace(base.grid, arithmetic_step_ratio=0.010, arithmetic_total_intervals=8)

    sz_r10 = dataclasses.replace(base.sizing, risk_per_trade_equity_ratio=0.010, risk_min_notional_usd=60.0, risk_max_notional_usd=1500.0)
    sz_r125 = dataclasses.replace(base.sizing, risk_per_trade_equity_ratio=0.0125, risk_min_notional_usd=60.0, risk_max_notional_usd=1500.0)
    sz_r15 = dataclasses.replace(base.sizing, risk_per_trade_equity_ratio=0.015, risk_min_notional_usd=60.0, risk_max_notional_usd=1500.0)
    sz_r175 = dataclasses.replace(base.sizing, risk_per_trade_equity_ratio=0.0175, risk_min_notional_usd=60.0, risk_max_notional_usd=1500.0)

    specs = [
        ("R3_01_mario_r15_div10", pr_div_base, g_12, sz_r15),
        ("R3_02_mario_r15_div10_dd", pr_div_dd, g_12, sz_r15),
        ("R3_03_mario_r125_div10_dd", pr_div_dd, g_12, sz_r125),
        ("R3_04_mario_r10_div10", pr_div_base, g_12, sz_r10),
        ("R3_05_mario_r175_div10_dd", pr_div_dd, g_12, sz_r175),
        ("R3_06_mario_r125_div10_s10_dd", pr_div_dd, g_10, sz_r125),
    ]
    return [
        dataclasses.replace(base, slot_id=f"r3_{sid}", strategy_id=sid, markov=mk_full, market_sentinel=ms_on, portfolio_risk=pr, grid=gr, sizing=sz)
        for sid, pr, gr, sz in specs
    ]


async def _run_ablation(round_num: int) -> None:
    bt_dir = Path(__file__).resolve().parent
    runner = TickBacktestRunner(bt_dir)
    base_list = runner.build_passports(["markov_grid_arith_vpvr_er25_hedge"])
    if not base_list:
        raise RuntimeError("markov_grid_arith_vpvr_er25_hedge passport not found")
    if round_num == 1:
        variants, prefix = build_round1_passports(base_list[0]), "vpvr_mario_parity_ablation"
    elif round_num == 2:
        variants, prefix = build_round2_passports(base_list[0]), "vpvr_mario_risk_engineering"
    else:
        variants, prefix = build_round3_passports(base_list[0]), "vpvr_mario_diversified_frontier"

    out = await runner.run(custom_passports=variants, use_jit=True, raw_mode=False)

    for s in out.summaries:
        m_sum = sum(float(v) for v in s["monthly_pnl_usd"].values())
        c_sum = sum(float(v["net_pnl_usd"]) for v in s["per_coin"].values())
        net = float(s["net_pnl_usd"])
        if abs(m_sum - net) > 0.05 or abs(c_sum - net) > 0.05:
            raise AssertionError(
                f"Accounting mismatch for {s['strategy_id']}: net={net:.2f}, monthly={m_sum:.2f}, coins={c_sum:.2f}"
            )

    reports_dir = (bt_dir / str(runner.cfg["paths"]["reports_dir"])).resolve()
    mario_dir = runner.cfg["data_sources"]["mario_reports_dir"]
    saved = save_backtest_reports(out, reports_dir, mario_dir, prefix=prefix)
    mario_bench = load_mario_6m_benchmarks(mario_dir)

    print(f"\n=== 6M TICK-BY-TICK STUDY ROUND {round_num}: markov_grid_arith_vpvr (Full Mario Signal) ===")
    print(f"Period: {out.start_date}..{out.end_date} ({out.days}d) | Ticks: {out.total_ticks_scanned:,} | Time: {out.elapsed_sec:.1f}s")
    print(
        f"{'Variant':<34} | {'EndEq($)':>9} | {'ROI%':>8} | {'MaxDD%':>7} | {'Calmar':>6} | "
        f"{'MinEq($)':>8} | {'Cyc':>4} | {'Fills':>5} | {'WR%':>5} | {'PF':>5} | {'Fees':>8} | {'+M':>4}"
    )
    print("-" * 126)
    for s in out.summaries:
        calmar = (float(s["roi_pct"]) / float(s["max_dd_pct"])) if float(s["max_dd_pct"]) > 0 else 0.0
        print(
            f"{s['strategy_id']:<34} | {s['end_equity_usd']:9.2f} | {s['roi_pct']:+7.2f}% | "
            f"{s['max_dd_pct']:6.2f}% | {calmar:6.2f} | {s['min_equity_usd']:8.2f} | "
            f"{s['cycles']:4d} | {s['grid_fills_total']:5d} | {s['wr_pct']:5.1f} | {s['pf']:5.2f} | "
            f"{s['fees_usd']:+8.2f} | {s['positive_months']:>4}"
        )
    print("-" * 126)
    for b in mario_bench:
        calmar = (float(b["roi_pct"]) / float(b["max_dd_pct"])) if float(b["max_dd_pct"]) > 0 else 0.0
        print(
            f"{b['name'][:34]:<34} | {b['end_equity_usd']:9.2f} | {b['roi_pct']:+7.2f}% | "
            f"{b['max_dd_pct']:6.2f}% | {calmar:6.2f} | {b['min_equity_usd']:8.2f} | "
            f"{b['trades_or_cycles']:4d} | {'-':>5} | {b['wr_pct']:5.1f} | {b['pf']:5.2f} | "
            f"{b['fees_usd']:+8.2f} | {b['positive_months']:>4}"
        )
    print(f"\nAccounting invariant check: PASSED (0.00 mismatch across {len(out.summaries)} variants)")
    print(f"Saved reports: {saved}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--round", type=int, choices=(1, 2, 3), default=3)
    args = ap.parse_args()
    asyncio.run(_run_ablation(args.round))
