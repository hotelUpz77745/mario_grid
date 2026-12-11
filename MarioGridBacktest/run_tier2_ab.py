# Path: MarioGridBacktest/run_tier2_ab.py
# Role: A/B оптимизация риск-профиля и фильтрации пула Rank 20-40 (5Y 1m-4pt + IS/OOS + 6M реальные aggTrades)

from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from dataclasses import replace
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

os.environ.setdefault("MARIOGRID_SILENT", "1")
ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from MarioGridBot.CORE.config_loader import StrategyPassport, StrictConfigLoader
from MarioGridBot.STORAGE.json_io import atomic_write_json
from MarioGridBacktest.DATA.alt_pool_sync import RANK20_40_MIX18
from MarioGridBacktest.ENGINE.backtest_runner import TickBacktestRunner
from MarioGridBacktest.run_alt_pool_study import (
    BT_DIR,
    _extract_subwindow_metrics,
    _run_1m_variant_sync,
    _save_6m_png,
    build_alt_cfg_file,
)
from MarioGridBacktest.run_fiveyear_1m import _save_5y_png

# Пул без трёх 5-летних минусовых динозавров/аутсайдеров (ICPUSDT, QNTUSDT, JUPUSDT) -> 15 монет
RANK20_40_FILTERED15: Tuple[str, ...] = tuple(
    s for s in RANK20_40_MIX18 if s not in ("ICPUSDT", "QNTUSDT", "JUPUSDT")
)


def _make_variant(
    base: StrategyPassport,
    strategy_id: str,
    symbols: Tuple[str, ...],
    max_open_grids: int,
    *,
    eq_risk_ratio: Optional[float],
    fixed_risk_usd: float = 25.0,
    min_notional: float = 60.0,
    max_notional: float = 1_000_000.0,
) -> StrategyPassport:
    sizing = replace(
        base.sizing,
        mode="risk_parity_grid",
        risk_per_trade_usd=float(fixed_risk_usd),
        risk_per_trade_equity_ratio=eq_risk_ratio,
        risk_min_notional_usd=float(min_notional),
        risk_max_notional_usd=float(max_notional),
        risk_apply_multipliers=True,
    )
    return replace(
        base,
        slot_id=strategy_id,
        strategy_id=strategy_id,
        symbols=symbols,
        max_open_grids=int(max_open_grids),
        sizing=sizing,
    )


def _build_ab_variants(base: StrategyPassport) -> Tuple[List[StrategyPassport], List[StrategyPassport]]:
    v18 = [
        _make_variant(base, "T2_18_RP15_c10", RANK20_40_MIX18, 10, eq_risk_ratio=0.015),
        _make_variant(base, "T2_18_RP12_c10", RANK20_40_MIX18, 10, eq_risk_ratio=0.012),
        _make_variant(base, "T2_18_RP10_c10", RANK20_40_MIX18, 10, eq_risk_ratio=0.010),
        _make_variant(base, "T2_18_RP10_c8", RANK20_40_MIX18, 8, eq_risk_ratio=0.010),
        _make_variant(base, "T2_18_RP08_c10", RANK20_40_MIX18, 10, eq_risk_ratio=0.008, min_notional=50.0),
        _make_variant(base, "T2_18_fix15_c10", RANK20_40_MIX18, 10, eq_risk_ratio=None, fixed_risk_usd=15.0, min_notional=60.0, max_notional=700.0),
    ]
    v15 = [
        _make_variant(base, "T2_15F_RP15_c10", RANK20_40_FILTERED15, 10, eq_risk_ratio=0.015),
        _make_variant(base, "T2_15F_RP10_c8", RANK20_40_FILTERED15, 8, eq_risk_ratio=0.010),
    ]
    return v18, v15


def _render_ab_markdown(
    s5y: Sequence[Dict[str, Any]],
    s6m: Sequence[Dict[str, Any]],
    elapsed_sec: float,
    total_6m_ticks: int,
) -> str:
    by_6m = {s["strategy_id"]: s for s in s6m}
    lines = [
        "# MarioGrid Tier-2 Rank 20-40 A/B Optimization (5Y 1m-4pt + IS/OOS + 6M Raw aggTrades)",
        "",
        f"- **Общее время (5Y + 6M):** `{elapsed_sec:.1f}s` | **6M трейды:** `{total_6m_ticks:,}` (по уже сохранённым `aggTrades`)",
        f"- **Пул 18 (`RANK20_40_MIX18`):** `{', '.join(RANK20_40_MIX18)}`",
        f"- **Пул 15 (`RANK20_40_FILTERED15`, без ICP/QNT/JUP):** `{', '.join(RANK20_40_FILTERED15)}`",
        "",
        "## 1. Сводный рейтинг 5Y (`2021-11-01 .. 2026-12-08`) + IS/OOS + 6M Real-Tick (`2026-06-08 .. 2026-12-08`)",
        "",
        "| Вариант | 5Y EndEq | 5Y DD% | 5Y Calmar | 5Y PF | IS 3Y (`ROI% / DD%`) | OOS 2Y (`ROI% / DD%`) | 6M EndEq (aggTrades) | 6M ROI% | 6M DD% | 6M Calmar | 6M PF |",
        "| :--- | ---: | ---: | ---: | ---: | :---: | :---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for s in sorted(s5y, key=lambda x: float(x["calmar"]), reverse=True):
        sid = s["strategy_id"]
        is3 = s["is_3y"]
        oos2 = s["oos_2y"]
        r6 = by_6m.get(sid, {})
        eq6 = float(r6.get("end_equity_usd", 0.0))
        roi6 = float(r6.get("roi_pct", 0.0))
        dd6 = float(r6.get("max_dd_pct", 0.0))
        cal6 = (roi6 / dd6) if dd6 > 0.0 else 0.0
        pf6 = float(r6.get("pf", 0.0))
        lines.append(
            f"| **{sid}** | `${s['end_equity_usd']:,.2f}` | `{s['max_dd_pct']:.1f}%` | `{s['calmar']:.2f}` | `{s['pf']:.2f}` | "
            f"`{is3['roi_pct']:+.1f}% / {is3['max_dd_pct']:.1f}%` | `{oos2['roi_pct']:+.1f}% / {oos2['max_dd_pct']:.1f}%` | "
            f"`${eq6:,.2f}` | `{roi6:+.1f}%` | `{dd6:.1f}%` | `{cal6:.2f}` | `{pf6:.2f}` |"
        )

    lines.extend(["", "## 2. Погодовой PnL 5Y (`$`)", "", "| Вариант | 2021 | 2022 | 2023 | 2024 | 2025 | 2026 | Avg Cyc 5Y | Avg Cyc 6M |", "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"])
    for s in sorted(s5y, key=lambda x: float(x["calmar"]), reverse=True):
        sid = s["strategy_id"]
        yp = s["yearly_pnl_usd"]
        vals = " | ".join(f"`${yp.get(str(y), 0.0):+,.0f}`" for y in range(2021, 2027))
        avg6 = float(by_6m.get(sid, {}).get("avg_cycle_pnl_usd", 0.0))
        lines.append(f"| **{sid}** | {vals} | `${s['avg_cycle_pnl_usd']:+.2f}` | `${avg6:+.2f}` |")

    return "\n".join(lines)


def main() -> None:
    t0 = time.time()
    app_cfg = StrictConfigLoader.read_json(ROOT_DIR / "MarioGridBot" / "CFG" / "app.json")
    slot_cfg = app_cfg["active_strategies"]["markov_grid_main"]
    base = StrictConfigLoader.load_strategy_passport(
        ROOT_DIR / "MarioGridBot" / "CFG" / "strategies" / "atr_grid_5x30_curpx_r3d.json",
        slot_id="base",
        slot_cfg=slot_cfg,
    )
    v18, v15 = _build_ab_variants(base)
    all_v = v18 + v15

    # Phase 1: 5Y (1m-4pt, 2021-11-01 .. 2026-12-08)
    cfg_5y = build_alt_cfg_file(BT_DIR / "CACHE" / "tier2_ab_cfg_5y.json", RANK20_40_MIX18, "2021-11-01", "2026-12-08", 61)
    tasks_5y = [("2021-11-01", "2026-12-08", 61, v, cfg_5y) for v in all_v]
    s5y: List[Dict[str, Any]] = []
    eq5y: Dict[str, List[Tuple[int, float]]] = {}
    with ProcessPoolExecutor(max_workers=4) as pool:
        for summ, pts in pool.map(_run_1m_variant_sync, tasks_5y):
            summ["is_3y"] = _extract_subwindow_metrics(pts, "2021-11-01", "2024-10-31")
            summ["oos_2y"] = _extract_subwindow_metrics(pts, "2024-11-01", "2026-12-08")
            s5y.append(summ)
            eq5y[summ["strategy_id"]] = pts
            print(
                f"  [AB-5Y] {summ['strategy_id']:18s} | End=${summ['end_equity_usd']:9,.2f} | DD={summ['max_dd_pct']:5.1f}% | "
                f"Cal={summ['calmar']:5.2f} | IS={summ['is_3y']['roi_pct']:+6.1f}% | OOS={summ['oos_2y']['roi_pct']:+6.1f}%",
                flush=True,
            )

    # Phase 2: 6M (Real aggTrades, 2026-06-08 .. 2026-12-08) - split 18-coin vs 15-coin passes cleanly
    cfg_6m_18 = build_alt_cfg_file(BT_DIR / "CACHE" / "tier2_ab_cfg_6m_18.json", RANK20_40_MIX18, "2026-06-08", "2026-12-08", 220)
    out18 = asyncio.run(
        TickBacktestRunner(BT_DIR, cfg_path=cfg_6m_18).run(
            start_date="2026-06-08",
            end_date="2026-12-08",
            custom_passports=v18,
            use_jit=True,
            raw_mode=False,
            force_recompile=False,
        )
    )
    cfg_6m_15 = build_alt_cfg_file(BT_DIR / "CACHE" / "tier2_ab_cfg_6m_15.json", RANK20_40_FILTERED15, "2026-06-08", "2026-12-08", 220)
    out15 = asyncio.run(
        TickBacktestRunner(BT_DIR, cfg_path=cfg_6m_15).run(
            start_date="2026-06-08",
            end_date="2026-12-08",
            custom_passports=v15,
            use_jit=True,
            raw_mode=False,
            force_recompile=False,
        )
    )
    s6m = list(out18.summaries) + list(out15.summaries)
    eq6m: Dict[str, List[Tuple[int, float]]] = {}
    eq6m.update(out18.equity_series)
    eq6m.update(out15.equity_series)
    for r in s6m:
        dd = float(r["max_dd_pct"])
        cal = float(r["roi_pct"]) / dd if dd > 0 else 0.0
        print(f"  [AB-6M] {r['strategy_id']:18s} | End=${r['end_equity_usd']:9,.2f} | DD={dd:5.1f}% | Cal={cal:5.2f} | PF={r['pf']:.2f}", flush=True)

    elapsed = time.time() - t0
    rdir = BT_DIR / "REPORTS"
    atomic_write_json(
        rdir / "tier2_ab_study.json",
        {
            "elapsed_sec": round(elapsed, 2),
            "ticks_6m_18": out18.total_ticks_scanned,
            "ticks_6m_15": out15.total_ticks_scanned,
            "summaries_5y": s5y,
            "summaries_6m": s6m,
        },
    )
    md = _render_ab_markdown(s5y, s6m, elapsed, out18.total_ticks_scanned)
    (rdir / "tier2_ab_study.md").write_text(md, encoding="utf-8")
    _save_5y_png(eq5y, rdir / "tier2_ab_5y.png", "MarioGrid Tier-2 A/B Risk & Filter 5Y (Log Scale)")
    _save_6m_png(eq6m, rdir / "tier2_ab_6m.png")
    print(f"\nTier-2 A/B Study finished in {elapsed:.1f}s -> REPORTS/tier2_ab_study.{{md,json}} + png", flush=True)


if __name__ == "__main__":
    main()
