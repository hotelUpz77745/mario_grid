# Path: MarioGridBacktest/run_tp_tail_density_ab.py
# Role: Честный A/B турнир ограничения дальнего TP-хвоста и сужения шага (5Y 1m-4pt + IS/OOS + 6M сырые aggTrades) на 20-монетном пуле ПРОД/PAPER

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
from MarioGridBacktest.ENGINE.backtest_runner import TickBacktestRunner
from MarioGridBacktest.run_alt_pool_study import _extract_subwindow_metrics, _run_1m_variant_sync

BT_DIR = Path(__file__).resolve().parent


def _build_variants(base: StrategyPassport) -> List[StrategyPassport]:
    specs: List[Tuple[str, float, Optional[float]]] = [
        ("V0_5x30_cur_base", 30.0, None),
        ("V1_5x30_capTP50", 30.0, 0.50),
        ("V2_5x30_capTP45", 30.0, 0.45),
        ("V3_5x30_capTP40", 30.0, 0.40),
        ("V4_5x30_capTP30", 30.0, 0.30),
        ("V5_5x20_noTPcap", 20.0, None),
        ("V6_5x15_noTPcap", 15.0, None),
    ]
    out: List[StrategyPassport] = []
    for sid, tp_m, tp_cap in specs:
        g = replace(base.grid, tp_atr_mult=float(tp_m), max_tp_span_ratio=tp_cap)
        out.append(replace(base, slot_id=sid, strategy_id=sid, grid=g))
    return out


def _make_5y_cfg(symbols: Sequence[str]) -> Path:
    base_cfg = StrictConfigLoader.read_json(BT_DIR / "CFG" / "backtest.json")
    cfg = dict(base_cfg)
    cfg["period"] = {"start_date": "2021-11-01", "end_date": "2026-12-08", "warmup_days": 61}
    cfg["symbols"] = list(symbols)
    out_path = BT_DIR / "CACHE" / "tp_tail_ab_cfg_5y.json"
    atomic_write_json(out_path, cfg)
    return out_path


def _render_md(s5y: Sequence[Dict[str, Any]], s6m: Sequence[Dict[str, Any]], t5: float, t6: float, ticks6: int) -> str:
    by_6m = {s["strategy_id"]: s for s in s6m}
    lines = [
        "# MarioGrid A/B: Уменьшение TP-хвоста для плотного шага 1.0–2.0% (Пул 20 монет)",
        "",
        f"- **5Y (`1m-4pt`):** `2021-11-01 .. 2026-12-08` (время `{t5:.1f}s`) | **6M (`aggTrades`):** `2026-06-08 .. 2026-12-08` (`{ticks6:,}` тиков, время `{t6:.1f}s`)",
        "- **Общие параметры:** `RP 1.5% eq`, `min=$60`, `nocap`, `max_open=10`, `same_side=5`, `window=5`, шаг `[1.0%..2.0%]` + `Tail Merging`, реальный 8h Funding",
        "",
        "| Вариант | 5Y EndEq | MaxDD% | GeomC | Calmar | PF | Циклов / Fills (5Y) | IS 3Y (`ROI / DD`) | OOS 2Y (`ROI / DD`) | 6M EndEq (`aggTrades`) | 6M ROI% | 6M DD% | 6M PF | 6M Fills |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | :---: | :---: | :---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for s in sorted(s5y, key=lambda x: (float(x["geom_calmar"]), float(x["end_equity_usd"])), reverse=True):
        sid = s["strategy_id"]
        is3 = s["is_3y"]
        oos2 = s["oos_2y"]
        r6 = by_6m.get(sid, {})
        lines.append(
            f"| **{sid}** | `${s['end_equity_usd']:,.2f}` | `{s['max_dd_pct']:.1f}%` | `{s['geom_calmar']:.2f}` | "
            f"`{s['calmar']:.2f}` | `{s['pf']:.2f}` | `{s['cycles']} / {s['grid_fills_total']}` | "
            f"`{is3['roi_pct']:+.1f}% / {is3['max_dd_pct']:.1f}%` | `{oos2['roi_pct']:+.1f}% / {oos2['max_dd_pct']:.1f}%` | "
            f"`${float(r6.get('end_equity_usd', 0.0)):,.2f}` | `{float(r6.get('roi_pct', 0.0)):+.1f}%` | "
            f"`{float(r6.get('max_dd_pct', 0.0)):.1f}%` | `{float(r6.get('pf', 0.0)):.2f}` | `{int(r6.get('grid_fills_total', 0))}` |"
        )
    return "\n".join(lines)


def main() -> None:
    app_cfg = StrictConfigLoader.read_json(ROOT_DIR / "MarioGridBot" / "CFG" / "app.json")
    slot_cfg = app_cfg["active_strategies"]["markov_grid_main"]
    base = StrictConfigLoader.load_strategy_passport(
        ROOT_DIR / "MarioGridBot" / "CFG" / "strategies" / "atr_grid_5x30_curpx_r3d.json",
        slot_id="base",
        slot_cfg=slot_cfg,
    )
    variants = _build_variants(base)

    # 1. 6M Tick-by-Tick Lockstep (1 общий скан aggTrades для всех 7 вариантов)
    t0_6 = time.time()
    runner_6m = TickBacktestRunner(BT_DIR)
    out_6m = asyncio.run(
        runner_6m.run(
            start_date="2026-06-08",
            end_date="2026-12-08",
            custom_passports=variants,
            use_jit=True,
            raw_mode=False,
            force_recompile=False,
        )
    )
    t6 = time.time() - t0_6
    for s in out_6m.summaries:
        print(
            f"  [6M] {s['strategy_id']:18s} | End=${s['end_equity_usd']:9,.2f} | ROI={s['roi_pct']:+6.1f}% | "
            f"DD={s['max_dd_pct']:5.1f}% | PF={s['pf']:.2f} | fills={s['grid_fills_total']}",
            flush=True,
        )

    # 2. 5Y 1m-4pt (4 воркера параллельно)
    t0_5 = time.time()
    cfg_5y = _make_5y_cfg(base.symbols)
    tasks_5y = [("2021-11-01", "2026-12-08", 61, v, cfg_5y) for v in variants]
    s5y: List[Dict[str, Any]] = []
    with ProcessPoolExecutor(max_workers=4) as pool:
        for summ, pts in pool.map(_run_1m_variant_sync, tasks_5y):
            summ["is_3y"] = _extract_subwindow_metrics(pts, "2021-11-01", "2024-10-31")
            summ["oos_2y"] = _extract_subwindow_metrics(pts, "2024-11-01", "2026-12-08")
            s5y.append(summ)
            print(
                f"  [5Y] {summ['strategy_id']:18s} | End=${summ['end_equity_usd']:10,.2f} | DD={summ['max_dd_pct']:5.1f}% | "
                f"GeomC={summ['geom_calmar']:.2f} | PF={summ['pf']:.2f} | fills={summ['grid_fills_total']}",
                flush=True,
            )
    t5 = time.time() - t0_5

    rep_dir = BT_DIR / "REPORTS"
    atomic_write_json(
        rep_dir / "tp_tail_density_ab.json",
        {"t5_sec": round(t5, 2), "t6_sec": round(t6, 2), "ticks_6m": out_6m.total_ticks_scanned, "s5y": s5y, "s6m": out_6m.summaries},
    )
    md = _render_md(s5y, out_6m.summaries, t5, t6, out_6m.total_ticks_scanned)
    (rep_dir / "tp_tail_density_ab.md").write_text(md, encoding="utf-8")
    print("\n" + md, flush=True)


if __name__ == "__main__":
    main()
