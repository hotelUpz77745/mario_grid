# Path: MarioGridBacktest/run_flex_frontier_ab.py
# Role: 4-вариантный добор к аудиту: изоляция 1.5-2.0% шага (E2/E3), RP 2.5% без Flex (E1) и 20C на RP 2.5% (E4)

from __future__ import annotations

import asyncio
import json
import sys
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import replace
from pathlib import Path
from typing import Any, Dict, List, Sequence, Tuple

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from MarioGridBot.CORE.config_loader import StrategyPassport, StrictConfigLoader
from MarioGridBot.STORAGE.json_io import atomic_write_json
from MarioGridBacktest.DATA.alt_pool_sync import MARIO14
from MarioGridBacktest.ENGINE.backtest_runner import TickBacktestRunner
from MarioGridBacktest.run_drop_and_flex_study import _load_mario_rows, _run_1m_sync

BT_DIR = Path(__file__).resolve().parent


def _build_frontier(base: StrategyPassport, symbols_20: Tuple[str, ...]) -> List[StrategyPassport]:
    t1_14 = tuple(MARIO14)
    g_12_50 = replace(base.grid, max_tp_span_ratio=0.50)
    g_15_20 = replace(base.grid, min_step_ratio=0.015, max_step_ratio=0.020, target_step_ratio=0.0175, max_total_intervals=35, max_tp_span_ratio=0.50)
    pr_ss5 = replace(base.portfolio_risk, max_same_side_grids=5)

    sz_rp15 = replace(base.sizing, mode="risk_parity_grid", risk_per_trade_equity_ratio=0.015, risk_per_trade_usd=15.0, risk_min_notional_usd=60.0, risk_max_notional_usd=1_000_000.0)
    sz_rp25 = replace(base.sizing, mode="risk_parity_grid", risk_per_trade_equity_ratio=0.025, risk_per_trade_usd=25.0, risk_min_notional_usd=100.0, risk_max_notional_usd=1_000_000.0)

    specs = [
        ("E1_T14_capTP50_RP25_SS5", t1_14, g_12_50, pr_ss5, sz_rp25),
        ("E2_T14_s15_20_I35_RP15", t1_14, g_15_20, pr_ss5, sz_rp15),
        ("E3_T14_s15_20_I35_RP25", t1_14, g_15_20, pr_ss5, sz_rp25),
        ("E4_20C_capTP50_RP25_SS5", symbols_20, g_12_50, pr_ss5, sz_rp25),
    ]
    return [replace(base, slot_id=sid, strategy_id=sid, symbols=syms, grid=g, portfolio_risk=pr, sizing=sz) for sid, syms, g, pr, sz in specs]


def _render_md(s5y: Sequence[Dict[str, Any]], s6m: Sequence[Dict[str, Any]], t5: float, t6: float) -> str:
    by6 = {s["strategy_id"]: s for s in s6m}
    lines = [
        "# MarioGrid Frontier A/B: Шаг 1.5–2.0% vs 1.0–2.0%, RP 2.5% и Flex",
        "",
        f"- **5Y (`1m-4pt`):** `{t5:.1f}s` | **6M (`aggTrades`):** `{t6:.1f}s`",
        "",
        "| Вариант | Пул | 5Y EndEq | MaxDD% | GeomC | Calmar | PF | Циклы / Fills (5Y) | IS 3Y | OOS 2Y | 6M EndEq (`aggTrades`) | 6M DD% | 6M PF | 6M Fills |",
        "| :--- | :---: | ---: | ---: | ---: | ---: | ---: | :---: | :---: | :---: | ---: | ---: | ---: | ---: |",
    ]
    for s in sorted(s5y, key=lambda x: float(x["end_equity_usd"]), reverse=True):
        sid = s["strategy_id"]
        is3, oos2 = s["is_3y"], s["oos_2y"]
        r6 = by6.get(sid, {})
        lines.append(
            f"| **{sid}** | `{s['pool_size']}` | `${s['end_equity_usd']:,.2f}` | `{s['max_dd_pct']:.1f}%` | `{s['geom_calmar']:.2f}` | "
            f"`{s['calmar']:.2f}` | `{s['pf']:.2f}` | `{s['cycles']} / {s['grid_fills_total']}` | "
            f"`{is3['roi_pct']:+.1f}%/{is3['max_dd_pct']:.1f}%` | `{oos2['roi_pct']:+.1f}%/{oos2['max_dd_pct']:.1f}%` | "
            f"`${float(r6.get('end_equity_usd', 0)):,.2f}` | `{float(r6.get('max_dd_pct', 0)):.1f}%` | `{float(r6.get('pf', 0)):.2f}` | `{int(r6.get('grid_fills_total', 0))}` |"
        )
    for mr in _load_mario_rows():
        r5, r6, is3, oos2 = mr["5y"], mr["6m"], mr["is"], mr["oos"]
        lines.append(
            f"| *Mario Classic ({r5['strategy_id']})* | `14` | `${r5['end_equity_usd']:,.2f}` | `{r5['max_drawdown_pct']:.1f}%` | `{r5['geom_calmar']:.2f}` | "
            f"`{r5['roi_dd']:.2f}` | `{r5['profit_factor']:.2f}` | `{r5['total_trades']} сд.` | "
            f"`{is3.get('roi_pct', 0):+.1f}%/{is3.get('max_drawdown_pct', 0):.1f}%` | `{oos2.get('roi_pct', 0):+.1f}%/{oos2.get('max_drawdown_pct', 0):.1f}%` | "
            f"`${r6.get('end_equity_usd', 0):,.2f}` | `{r6.get('max_drawdown_pct', 0):.1f}%` | `{r6.get('profit_factor', 0):.2f}` | `—` |"
        )
    return "\n".join(lines)


def main() -> None:
    app_cfg = StrictConfigLoader.read_json(ROOT_DIR / "MarioGridBot" / "CFG" / "app.json")
    base = StrictConfigLoader.load_strategy_passport(
        ROOT_DIR / "MarioGridBot" / "CFG" / "strategies" / "atr_grid_5x30_curpx_r3d.json",
        slot_id="base",
        slot_cfg=app_cfg["active_strategies"]["markov_grid_main"],
    )
    variants = _build_frontier(base, tuple(base.symbols))
    vars_14 = [v for v in variants if tuple(v.symbols) == tuple(MARIO14)]
    vars_20 = [v for v in variants if tuple(v.symbols) != tuple(MARIO14)]

    base_bt = StrictConfigLoader.read_json(BT_DIR / "CFG" / "backtest.json")
    cfg14 = dict(base_bt); cfg14["symbols"] = list(MARIO14)
    p14 = BT_DIR / "CACHE" / "frontier_cfg_6m_14.json"; atomic_write_json(p14, cfg14)
    cfg20 = dict(base_bt); cfg20["symbols"] = list(base.symbols)
    p20 = BT_DIR / "CACHE" / "frontier_cfg_6m_20.json"; atomic_write_json(p20, cfg20)

    t0_6 = time.time()
    out14 = asyncio.run(TickBacktestRunner(BT_DIR, cfg_path=p14).run(start_date="2026-06-08", end_date="2026-12-08", custom_passports=vars_14, use_jit=True, raw_mode=False))
    out20 = asyncio.run(TickBacktestRunner(BT_DIR, cfg_path=p20).run(start_date="2026-06-08", end_date="2026-12-08", custom_passports=vars_20, use_jit=True, raw_mode=False))
    t6 = time.time() - t0_6
    s6m = list(out14.summaries) + list(out20.summaries)
    for s in s6m:
        print(f"  [6M] {s['strategy_id']:24s} | End=${s['end_equity_usd']:9,.2f} | DD={s['max_dd_pct']:5.1f}% | PF={s['pf']:.2f} | fills={s['grid_fills_total']}", flush=True)

    cfg5y = dict(base_bt)
    cfg5y["period"] = {"start_date": "2021-11-01", "end_date": "2026-12-08", "warmup_days": 61}
    cfg5y["symbols"] = list(dict.fromkeys(list(MARIO14) + list(base.symbols)))
    p5y = BT_DIR / "CACHE" / "frontier_cfg_5y.json"; atomic_write_json(p5y, cfg5y)

    t0_5 = time.time()
    tasks = [("2021-11-01", "2026-12-08", 61, v, p5y) for v in variants]
    by_id: Dict[str, Dict[str, Any]] = {}
    with ProcessPoolExecutor(max_workers=4) as pool:
        futs = {pool.submit(_run_1m_sync, t): t[3].strategy_id for t in tasks}
        for fut in as_completed(futs):
            summ, _ = fut.result()
            by_id[summ["strategy_id"]] = summ
            print(f"  [5Y] {summ['strategy_id']:24s} | End=${summ['end_equity_usd']:10,.2f} | DD={summ['max_dd_pct']:5.1f}% | GeomC={summ['geom_calmar']:.2f} | PF={summ['pf']:.2f} | fills={summ['grid_fills_total']}", flush=True)
    t5 = time.time() - t0_5
    s5y = [by_id[v.strategy_id] for v in variants]

    rep_dir = BT_DIR / "REPORTS"
    atomic_write_json(rep_dir / "flex_frontier_ab.json", {"t5": t5, "t6": t6, "s5y": s5y, "s6m": s6m})
    md = _render_md(s5y, s6m, t5, t6)
    (rep_dir / "flex_frontier_ab.md").write_text(md, encoding="utf-8")
    print("\n" + md, flush=True)


if __name__ == "__main__":
    main()
