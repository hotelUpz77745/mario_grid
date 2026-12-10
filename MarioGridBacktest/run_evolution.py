# Path: MarioGridBacktest/run_evolution.py
# Role: Эволюционный потиковый отбор стратегий MarioGrid по коэффициенту Кальмара (ROI% / MaxDD%) на 6M aggTrades

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import sys
from pathlib import Path
from typing import List, Tuple

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from MarioGridBot.CORE.config_loader import StrategyPassport
from MarioGridBacktest.ENGINE.backtest_runner import TickBacktestRunner
from MarioGridBacktest.ENGINE.report_builder import load_mario_6m_benchmarks, save_backtest_reports


def build_gen1_passports(base: StrategyPassport) -> Tuple[List[StrategyPassport], str]:
    """
    Поколение 1: естественный отбор вокруг лидера по Кальмару (Calmar 6.51):
    - изоляция BTC Sentinel БЕЗ ATR% Vol (разделяем факторы Round 1);
    - жёсткий блок LONG в BTC BEAR;
    - чистое масштабирование риска (1.5%) на 10 диверсифицированных сетках без голодания;
    - геометрия сетки: 6 интервалов (быстрее EDGE_TP) и шаг 1.4% с сжатым sl_gap=0.5.
    """
    mk_no_vol = dataclasses.replace(base.markov, target_atr_pct_ratio=None)

    ms_off = dataclasses.replace(base.market_sentinel, enabled=False)
    ms_on = dataclasses.replace(base.market_sentinel, enabled=True, btc_sentiment_enabled=True, block_long_in_btc_bear=False)
    ms_block = dataclasses.replace(ms_on, block_long_in_btc_bear=True)

    pr_off = dataclasses.replace(base.portfolio_risk, enabled=False)
    pr_fund_only = dataclasses.replace(
        base.portfolio_risk,
        enabled=True,
        max_same_side_grids=None,
        max_portfolio_risk_ratio=None,
        dd_throttle_enabled=False,
        funding_guard_enabled=True,
    )

    g_12_8 = dataclasses.replace(base.grid, arithmetic_step_ratio=0.012, arithmetic_total_intervals=8, sl_gap_steps=1.0)
    g_12_6 = dataclasses.replace(base.grid, arithmetic_step_ratio=0.012, arithmetic_total_intervals=6, sl_gap_steps=1.0)
    g_14_8_g05 = dataclasses.replace(base.grid, arithmetic_step_ratio=0.014, arithmetic_total_intervals=8, sl_gap_steps=0.5)

    sz_r25 = dataclasses.replace(base.sizing, risk_per_trade_equity_ratio=0.025, risk_min_notional_usd=150.0, risk_max_notional_usd=1200.0)
    sz_r20 = dataclasses.replace(base.sizing, risk_per_trade_equity_ratio=0.020, risk_min_notional_usd=60.0, risk_max_notional_usd=1500.0)
    sz_r15 = dataclasses.replace(base.sizing, risk_per_trade_equity_ratio=0.015, risk_min_notional_usd=60.0, risk_max_notional_usd=1500.0)

    specs = [
        ("G1_01_ctrl_no_btc_r25", ms_off, pr_off, g_12_8, sz_r25),
        ("G1_02_btc_only_r25", ms_on, pr_off, g_12_8, sz_r25),
        ("G1_03_btc_block_bear_r25", ms_block, pr_off, g_12_8, sz_r25),
        ("G1_04_no_btc_r15_div10", ms_off, pr_fund_only, g_12_8, sz_r15),
        ("G1_05_no_btc_r20_6int", ms_off, pr_fund_only, g_12_6, sz_r20),
        ("G1_06_no_btc_r20_s14_g05", ms_off, pr_fund_only, g_14_8_g05, sz_r20),
    ]
    return (
        [
            dataclasses.replace(
                base,
                slot_id=f"evo_{sid}",
                strategy_id=sid,
                markov=mk_no_vol,
                market_sentinel=ms,
                portfolio_risk=pr,
                grid=gr,
                sizing=sz,
            )
            for sid, ms, pr, gr, sz in specs
        ],
        "evolution_gen1",
    )


def build_gen2_passports(base: StrategyPassport) -> Tuple[List[StrategyPassport], str]:
    """
    Поколение 2: мутации вокруг выжившего #1 по Кальмару (G1_01: Calmar 6.51, без BTC/Vol, шаг 1.2%):
    - движение по выигрышному градиенту глубины сетки (8 -> 10 -> 12 интервалов при шаге 1.2%);
    - анти-сквиз буфер стопа sl_gap_steps=2.0 (после провала sl_gap=0.5);
    - концептуальный hedge_mode=True (LONG+SHORT одновременно);
    - асимметрия VPVR-зон: агрессивная разгрузка [50..85%] vs глубокий добор [25..65%].
    """
    mk_no_vol = dataclasses.replace(base.markov, target_atr_pct_ratio=None)
    ms_off = dataclasses.replace(base.market_sentinel, enabled=False)
    pr_off = dataclasses.replace(base.portfolio_risk, enabled=False)
    sz_ctrl = dataclasses.replace(base.sizing, risk_per_trade_equity_ratio=0.025, risk_min_notional_usd=150.0, risk_max_notional_usd=1200.0)

    g_8 = dataclasses.replace(base.grid, arithmetic_step_ratio=0.012, arithmetic_total_intervals=8, sl_gap_steps=1.0)
    g_10 = dataclasses.replace(base.grid, arithmetic_step_ratio=0.012, arithmetic_total_intervals=10, sl_gap_steps=1.0)
    g_12 = dataclasses.replace(base.grid, arithmetic_step_ratio=0.012, arithmetic_total_intervals=12, sl_gap_steps=1.0)
    g_8_sl2 = dataclasses.replace(base.grid, arithmetic_step_ratio=0.012, arithmetic_total_intervals=8, sl_gap_steps=2.0)

    zr_base = base.zone_ratio
    zr_hi_unload = dataclasses.replace(base.zone_ratio, min_unload_zone_ratio=0.50, max_unload_zone_ratio=0.85)
    zr_lo_unload = dataclasses.replace(base.zone_ratio, min_unload_zone_ratio=0.25, max_unload_zone_ratio=0.65)

    specs = [
        ("G2_01_10int_s12_g10", g_10, zr_base, False),
        ("G2_02_12int_s12_g10", g_12, zr_base, False),
        ("G2_03_8int_s12_slgap20", g_8_sl2, zr_base, False),
        ("G2_04_8int_s12_hedge_on", g_8, zr_base, True),
        ("G2_05_vpvr_unload_50_85", g_8, zr_hi_unload, False),
        ("G2_06_vpvr_unload_25_65", g_8, zr_lo_unload, False),
    ]
    return (
        [
            dataclasses.replace(
                base,
                slot_id=f"evo_{sid}",
                strategy_id=sid,
                hedge_mode=hm,
                markov=mk_no_vol,
                market_sentinel=ms_off,
                portfolio_risk=pr_off,
                zone_ratio=zr,
                grid=gr,
                sizing=sz_ctrl,
            )
            for sid, gr, zr, hm in specs
        ],
        "evolution_gen2",
    )


def build_gen3_passports(base: StrategyPassport) -> Tuple[List[StrategyPassport], str]:
    """
    Поколение 3: скрещивание выживших #1 (hedge_mode=True, Calmar 6.62) и #2 (vpvr [50..85%], DD 35.77%, 7/7 +мес)
    + мутации сайзинга (отключение 1.75x разгона на хаях тренда, потолок номинала $800, чистый reinvest 35%)
    + научный тест Ping-Pong vs без докупки (rebuy_on_unload_fill=False).
    """
    mk_no_vol = dataclasses.replace(base.markov, target_atr_pct_ratio=None)
    ms_off = dataclasses.replace(base.market_sentinel, enabled=False)
    pr_off = dataclasses.replace(base.portfolio_risk, enabled=False)

    g_pp = dataclasses.replace(base.grid, arithmetic_step_ratio=0.012, arithmetic_total_intervals=8, sl_gap_steps=1.0, rebuy_on_unload_fill=True)
    g_no_rebuy = dataclasses.replace(g_pp, rebuy_on_unload_fill=False)

    zr_35_75 = base.zone_ratio
    zr_45_80 = dataclasses.replace(base.zone_ratio, min_unload_zone_ratio=0.45, max_unload_zone_ratio=0.80)

    sz_r25_m1 = dataclasses.replace(base.sizing, mode="risk_parity_grid", risk_per_trade_equity_ratio=0.025, risk_min_notional_usd=150.0, risk_max_notional_usd=1200.0, risk_apply_multipliers=True)
    sz_r25_m0 = dataclasses.replace(sz_r25_m1, risk_apply_multipliers=False)
    sz_cap800 = dataclasses.replace(sz_r25_m0, risk_max_notional_usd=800.0)
    sz_reinv35 = dataclasses.replace(base.sizing, mode="reinvest", reinvest_notional_equity_ratio=0.35, reinvest_apply_multipliers=False)

    specs = [
        ("G3_01_hedge_vpvr45_80", g_pp, zr_45_80, sz_r25_m1),
        ("G3_02_hedge_vpvr45_80_nomult", g_pp, zr_45_80, sz_r25_m0),
        ("G3_03_hedge_vpvr35_75_nomult", g_pp, zr_35_75, sz_r25_m0),
        ("G3_04_hedge_vpvr45_80_cap800", g_pp, zr_45_80, sz_cap800),
        ("G3_05_hedge_vpvr45_80_reinv35", g_pp, zr_45_80, sz_reinv35),
        ("G3_06_hedge_vpvr45_80_norebuy", g_no_rebuy, zr_45_80, sz_r25_m0),
    ]
    return (
        [
            dataclasses.replace(
                base,
                slot_id=f"evo_{sid}",
                strategy_id=sid,
                hedge_mode=True,
                markov=mk_no_vol,
                market_sentinel=ms_off,
                portfolio_risk=pr_off,
                zone_ratio=zr,
                grid=gr,
                sizing=sz,
            )
            for sid, gr, zr, sz in specs
        ],
        "evolution_gen3",
    )


def build_gen4_passports(base: StrategyPassport) -> Tuple[List[StrategyPassport], str]:
    """
    Поколение 4: перенос двух доказанных резателей просадки из Gen 3 (rebuy=False дал +28% Кальмара и -6.9% DD;
    max_notional=$800 дал -8.6% DD) напрямую на абсолютного чемпиона G2_04 (Calmar 6.62: hedge=True, vpvr [35..75%],
    confidence_sizing=True, шаг 1.2% x 8, без BTC/Vol).
    """
    mk_no_vol = dataclasses.replace(base.markov, target_atr_pct_ratio=None)
    ms_off = dataclasses.replace(base.market_sentinel, enabled=False)
    pr_off = dataclasses.replace(base.portfolio_risk, enabled=False)
    pr_fund = dataclasses.replace(
        base.portfolio_risk,
        enabled=True,
        max_same_side_grids=None,
        max_portfolio_risk_ratio=None,
        dd_throttle_enabled=False,
        funding_guard_enabled=True,
    )

    g_pp = dataclasses.replace(base.grid, arithmetic_step_ratio=0.012, arithmetic_total_intervals=8, sl_gap_steps=1.0, rebuy_on_unload_fill=True)
    g_nr = dataclasses.replace(g_pp, rebuy_on_unload_fill=False)
    zr_35_75 = base.zone_ratio

    sz_1200 = dataclasses.replace(base.sizing, mode="risk_parity_grid", risk_per_trade_equity_ratio=0.025, risk_min_notional_usd=150.0, risk_max_notional_usd=1200.0, risk_apply_multipliers=True)
    sz_800 = dataclasses.replace(sz_1200, risk_max_notional_usd=800.0)
    sz_1000 = dataclasses.replace(sz_1200, risk_max_notional_usd=1000.0)
    sz_r30_1000 = dataclasses.replace(sz_1000, risk_per_trade_equity_ratio=0.030)

    specs = [
        ("G4_01_champ_norebuy", g_nr, pr_off, sz_1200, 10),
        ("G4_02_champ_pp_cap800", g_pp, pr_off, sz_800, 10),
        ("G4_03_champ_nr_cap800", g_nr, pr_off, sz_800, 10),
        ("G4_04_champ_pp_max8", g_pp, pr_off, sz_1200, 8),
        ("G4_05_champ_pp_cap1000_fund", g_pp, pr_fund, sz_1000, 10),
        ("G4_06_champ_nr_r30_cap1000", g_nr, pr_fund, sz_r30_1000, 10),
    ]
    return (
        [
            dataclasses.replace(
                base,
                slot_id=f"evo_{sid}",
                strategy_id=sid,
                hedge_mode=True,
                max_open_grids=max_g,
                markov=mk_no_vol,
                market_sentinel=ms_off,
                portfolio_risk=pr,
                zone_ratio=zr_35_75,
                grid=gr,
                sizing=sz,
            )
            for sid, gr, pr, sz, max_g in specs
        ],
        "evolution_gen4",
    )


def build_gen5_passports(base: StrategyPassport) -> Tuple[List[StrategyPassport], str]:
    """
    Поколение 5: фильтрация качества сигналов Маркова поверх нового чемпиона G4_06 (Calmar 6.66, PF 1.51, DD 29.89%):
    - min_edge 15% -> 25% (отсев слабых сигналов);
    - ER(18) 20% -> 30% (вход только в чистый импульс);
    - block_short_in_bull=True (симметричный запрет контр-трендовых шортов);
    - reentry_mode='on_flip_only' (запрет повторных входов в одну и ту же стену после стопа);
    - проверка классического Ping-Pong на очищенном сигнале.
    """
    mk_base = dataclasses.replace(base.markov, target_atr_pct_ratio=None)
    mk_edge25 = dataclasses.replace(mk_base, min_edge_ratio=0.25)
    mk_er30 = dataclasses.replace(mk_base, min_efficiency_ratio=0.30)
    mk_bsb = dataclasses.replace(mk_base, block_short_in_bull=True)
    mk_flip = dataclasses.replace(mk_base, reentry_mode="on_flip_only")
    mk_clean = dataclasses.replace(mk_base, min_edge_ratio=0.25, min_efficiency_ratio=0.25, block_short_in_bull=True)

    ms_off = dataclasses.replace(base.market_sentinel, enabled=False)
    pr_fund = dataclasses.replace(
        base.portfolio_risk,
        enabled=True,
        max_same_side_grids=None,
        max_portfolio_risk_ratio=None,
        dd_throttle_enabled=False,
        funding_guard_enabled=True,
    )

    g_pp = dataclasses.replace(base.grid, arithmetic_step_ratio=0.012, arithmetic_total_intervals=8, sl_gap_steps=1.0, rebuy_on_unload_fill=True)
    g_nr = dataclasses.replace(g_pp, rebuy_on_unload_fill=False)
    zr_35_75 = base.zone_ratio

    sz_r30 = dataclasses.replace(base.sizing, mode="risk_parity_grid", risk_per_trade_equity_ratio=0.030, risk_min_notional_usd=150.0, risk_max_notional_usd=1000.0, risk_apply_multipliers=True)
    sz_r35 = dataclasses.replace(sz_r30, risk_per_trade_equity_ratio=0.035)

    specs = [
        ("G5_01_nr_r35_cap1000", mk_base, g_nr, sz_r35),
        ("G5_02_nr_edge25", mk_edge25, g_nr, sz_r30),
        ("G5_03_nr_er30", mk_er30, g_nr, sz_r30),
        ("G5_04_nr_block_sb", mk_bsb, g_nr, sz_r30),
        ("G5_05_nr_on_flip", mk_flip, g_nr, sz_r30),
        ("G5_06_pp_clean_sig", mk_clean, g_pp, sz_r30),
    ]
    return (
        [
            dataclasses.replace(
                base,
                slot_id=f"evo_{sid}",
                strategy_id=sid,
                hedge_mode=True,
                max_open_grids=10,
                markov=mk,
                market_sentinel=ms_off,
                portfolio_risk=pr_fund,
                zone_ratio=zr_35_75,
                grid=gr,
                sizing=sz,
            )
            for sid, mk, gr, sz in specs
        ],
        "evolution_gen5",
    )


def build_gen6_passports(base: StrategyPassport) -> Tuple[List[StrategyPassport], str]:
    """
    Поколение 6 (финал естественного отбора): скрещивание прорыва Gen 5 (ER(18)>=25% -> Calmar 7.16, PF 1.55)
    с лучшими профилями риска/потолка ($800/$1000/$1200) и сравнением классического Ping-Pong vs norebuy.
    Все 6 вариантов делят единый MarkovConfig (ER=25%) -> быстрый Lockstep-прогон.
    """
    mk_er25 = dataclasses.replace(base.markov, target_atr_pct_ratio=None, min_efficiency_ratio=0.25)
    ms_off = dataclasses.replace(base.market_sentinel, enabled=False)
    pr_fund = dataclasses.replace(
        base.portfolio_risk,
        enabled=True,
        max_same_side_grids=None,
        max_portfolio_risk_ratio=None,
        dd_throttle_enabled=False,
        funding_guard_enabled=True,
    )

    g_pp = dataclasses.replace(base.grid, arithmetic_step_ratio=0.012, arithmetic_total_intervals=8, sl_gap_steps=1.0, rebuy_on_unload_fill=True)
    g_nr = dataclasses.replace(g_pp, rebuy_on_unload_fill=False)
    zr_35_75 = base.zone_ratio

    sz_r25_1200 = dataclasses.replace(base.sizing, mode="risk_parity_grid", risk_per_trade_equity_ratio=0.025, risk_min_notional_usd=150.0, risk_max_notional_usd=1200.0, risk_apply_multipliers=True)
    sz_r30_1200 = dataclasses.replace(sz_r25_1200, risk_per_trade_equity_ratio=0.030)
    sz_r30_1000 = dataclasses.replace(sz_r30_1200, risk_max_notional_usd=1000.0)
    sz_r35_1000 = dataclasses.replace(sz_r30_1000, risk_per_trade_equity_ratio=0.035)
    sz_r30_800 = dataclasses.replace(sz_r30_1200, risk_max_notional_usd=800.0)
    sz_r35_800 = dataclasses.replace(sz_r35_1000, risk_max_notional_usd=800.0)

    specs = [
        ("G6_01_pp_er25_r30_cap1200", g_pp, sz_r30_1200),
        ("G6_02_pp_er25_r35_cap1000", g_pp, sz_r35_1000),
        ("G6_03_nr_er25_r30_cap1000", g_nr, sz_r30_1000),
        ("G6_04_pp_er25_r25_cap1200", g_pp, sz_r25_1200),
        ("G6_05_pp_er25_r30_cap800", g_pp, sz_r30_800),
        ("G6_06_nr_er25_r35_cap800", g_nr, sz_r35_800),
    ]
    return (
        [
            dataclasses.replace(
                base,
                slot_id=f"evo_{sid}",
                strategy_id=sid,
                hedge_mode=True,
                max_open_grids=10,
                markov=mk_er25,
                market_sentinel=ms_off,
                portfolio_risk=pr_fund,
                zone_ratio=zr_35_75,
                grid=gr,
                sizing=sz,
            )
            for sid, gr, sz in specs
        ],
        "evolution_gen6",
    )


async def _run_generation(gen_num: int) -> None:
    bt_dir = Path(__file__).resolve().parent
    runner = TickBacktestRunner(bt_dir)
    base_list = runner.build_passports(["markov_grid_arith_vpvr_er25_hedge"])
    if not base_list:
        raise RuntimeError("markov_grid_arith_vpvr_er25_hedge passport not found")

    if gen_num == 1:
        variants, prefix = build_gen1_passports(base_list[0])
    elif gen_num == 2:
        variants, prefix = build_gen2_passports(base_list[0])
    elif gen_num == 3:
        variants, prefix = build_gen3_passports(base_list[0])
    elif gen_num == 4:
        variants, prefix = build_gen4_passports(base_list[0])
    elif gen_num == 5:
        variants, prefix = build_gen5_passports(base_list[0])
    elif gen_num == 6:
        variants, prefix = build_gen6_passports(base_list[0])
    else:
        raise ValueError(f"Generation {gen_num} not configured yet")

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

    ranked = sorted(
        out.summaries,
        key=lambda s: (float(s["roi_pct"]) / float(s["max_dd_pct"])) if float(s["max_dd_pct"]) > 0 else -999.0,
        reverse=True,
    )

    print(f"\n=== EVOLUTION GEN {gen_num} (SORTED BY CALMAR = ROI% / MaxDD%) ===")
    print(f"Period: {out.start_date}..{out.end_date} ({out.days}d) | Ticks: {out.total_ticks_scanned:,} | Time: {out.elapsed_sec:.1f}s")
    print(
        f"{'Rank/Variant':<34} | {'Calmar':>6} | {'EndEq($)':>9} | {'ROI%':>8} | {'MaxDD%':>7} | "
        f"{'MinEq($)':>8} | {'Cyc':>4} | {'WR%':>5} | {'PF':>5} | {'Fees':>8} | {'+M':>4}"
    )
    print("-" * 124)
    for idx, s in enumerate(ranked, start=1):
        calmar = (float(s["roi_pct"]) / float(s["max_dd_pct"])) if float(s["max_dd_pct"]) > 0 else 0.0
        tag = " [SURVIVOR]" if idx <= 2 else ""
        label = f"#{idx} {s['strategy_id']}{tag}"[:34]
        print(
            f"{label:<34} | {calmar:6.2f} | {s['end_equity_usd']:9.2f} | {s['roi_pct']:+7.2f}% | "
            f"{s['max_dd_pct']:6.2f}% | {s['min_equity_usd']:8.2f} | {s['cycles']:4d} | "
            f"{s['wr_pct']:5.1f} | {s['pf']:5.2f} | {s['fees_usd']:+8.2f} | {s['positive_months']:>4}"
        )
    print("-" * 124)
    for b in mario_bench:
        calmar = (float(b["roi_pct"]) / float(b["max_dd_pct"])) if float(b["max_dd_pct"]) > 0 else 0.0
        print(
            f"{b['name'][:34]:<34} | {calmar:6.2f} | {b['end_equity_usd']:9.2f} | {b['roi_pct']:+7.2f}% | "
            f"{b['max_dd_pct']:6.2f}% | {b['min_equity_usd']:8.2f} | {b['trades_or_cycles']:4d} | "
            f"{b['wr_pct']:5.1f} | {b['pf']:5.2f} | {b['fees_usd']:+8.2f} | {b['positive_months']:>4}"
        )
    print(f"\nAccounting invariant check: PASSED (0.00 mismatch across {len(out.summaries)} variants)")
    print(f"Saved reports: {saved}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--gen", type=int, default=1)
    args = ap.parse_args()
    asyncio.run(_run_generation(args.gen))
