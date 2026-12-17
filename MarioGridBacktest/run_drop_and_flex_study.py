# Path: MarioGridBacktest/run_drop_and_flex_study.py
# Role: Факторная декомпозиция просадки 5Y ($32.9k -> $9.1k) и A/B тест гибкого сжатия диапазона под бюджет (5Y 1m-4pt + 6M aggTrades) vs Mario Classic

from __future__ import annotations

import asyncio
import datetime
import json
import os
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np

os.environ.setdefault("MARIOGRID_SILENT", "1")
ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from MarioGridBot.CORE.config_loader import GridConfig, SizingConfig, StrategyPassport, StrictConfigLoader
from MarioGridBot.CORE.GRID.grid_builder import (
    AtrRangeGridBuilder,
    GridBlueprint,
    GridCapitalSizer,
    build_atr_price_ladder,
    compute_atr_span_ratios,
    compute_interval_counts,
)
from MarioGridBot.CORE.GRID.grid_rebuilder import GridRangeRebuilder, RebuildPlan
from MarioGridBot.CORE.GRID.tail_merger import generate_candidate_steps
from MarioGridBot.CORE.models import Candle, GridPositionState, SideType
from MarioGridBot.CORE.spec_manager import SpecManager
from MarioGridBot.STORAGE.json_io import atomic_write_json
from MarioGridBacktest.DATA.alt_pool_sync import MARIO14
from MarioGridBacktest.DATA.trade_source import (
    DAY_MS,
    _iter_year_months,
    date_to_utc_start_ms,
    load_benchmark_4h_from_1m_cache,
    load_funding_rates,
    load_specs_from_exchange_info_file,
)
from MarioGridBacktest.ENGINE.backtest_runner import StrategySimSlot, TickBacktestRunner, _group_funding_by_day
from MarioGridBacktest.ENGINE.sim_broker import SimExecutionConfig
from MarioGridBacktest.run_alt_pool_study import (
    ALT_1M_DIRS,
    ALT_FUND_DIR,
    ALT_SPECS_FILE,
    _extract_subwindow_metrics,
)
from MarioGridBacktest.run_fiveyear_1m import (
    Intrabar1mBacktestRunner,
    _calc_cagr,
    load_month_day_batches_1m,
    load_warmup_4h_graceful,
)

BT_DIR = Path(__file__).resolve().parent
MARIO_STUDY_JSON = Path(r"C:\Users\user\Desktop\My_Pro\HP_EliteBook_735_old\MY\Mario\MarioBacktest\REPORTS\reinvest_rp_grid_study.json")


@dataclass(frozen=True)
class FlexSpec:
    mode: str  # "none" | "flex_tp" | "flex_both"
    min_sl_atr: float = 2.5
    min_sl_ratio: float = 0.05
    min_tp_sl_ratio: float = 2.5


FLEX_MAP: Dict[str, FlexSpec] = {
    "F1_T14_FLEX_TP_SS5": FlexSpec(mode="flex_tp", min_sl_atr=5.0, min_sl_ratio=0.05, min_tp_sl_ratio=2.5),
    "F2_T14_FLEX_PROP_SS5": FlexSpec(mode="flex_both", min_sl_atr=2.5, min_sl_ratio=0.05, min_tp_sl_ratio=3.0),
    "F3_20C_FLEX_PROP_SS5": FlexSpec(mode="flex_both", min_sl_atr=2.5, min_sl_ratio=0.05, min_tp_sl_ratio=3.0),
    "F4_T14_FLEX_RP25_SS5": FlexSpec(mode="flex_both", min_sl_atr=2.5, min_sl_ratio=0.05, min_tp_sl_ratio=3.0),
}


class FlexAtrRangeGridBuilder(AtrRangeGridBuilder):
    """Экспериментальный билдер: гибко подгоняет диапазон под реальный бюджет и minNotional без раздувания SL-риска."""

    def __init__(
        self,
        grid_cfg: GridConfig,
        sizer: GridCapitalSizer,
        spec_manager: SpecManager,
        min_notional_safety_ratio: float,
        flex: FlexSpec,
    ):
        super().__init__(grid_cfg, sizer, spec_manager, min_notional_safety_ratio)
        self.flex = flex

    def _fit_flex_spans(
        self, sym: str, side: SideType, entry_price: float, entry_atr: float, equity_usd: float, size_multiplier: float
    ) -> Optional[Tuple[float, float]]:
        spans = compute_atr_span_ratios(self.grid_cfg, entry_price, entry_atr)
        if spans is None or self.flex.mode == "none":
            return spans
        sl_r, tp_r = spans
        atr_pct = entry_atr / entry_price
        sl_floor = sl_r if self.flex.mode == "flex_tp" else min(sl_r, max(self.flex.min_sl_ratio, self.flex.min_sl_atr * atr_pct))
        spec = self.spec_manager.get_spec(sym)
        req_notional = (spec.min_notional_usd * (1.0 + self.min_notional_safety_ratio)) if spec else 5.25
        probe_step = min(self.grid_cfg.max_step_ratio, max(self.grid_cfg.min_step_ratio, 0.017))

        for _ in range(3):
            n_a, n_u = compute_interval_counts(
                sl_r, tp_r, probe_step, self.grid_cfg.max_total_intervals, self.grid_cfg.sl_gap_steps
            )
            ladder = build_atr_price_ladder(
                sym, side, entry_price, sl_r, tp_r, n_a, n_u, self.grid_cfg.sl_gap_steps, self.spec_manager
            )
            if ladder is None:
                break
            prices, a_idx, sl_px = ladder
            n_tot = float(n_a + n_u)
            acc_sh = [
                (prices[i], 1.0 / n_tot)
                for i in range(len(prices))
                if (i < a_idx if side == "LONG" else i > a_idx)
            ]
            budg = self.sizer.compute_grid_notional_usd(
                equity_usd, size_multiplier, prices[a_idx], sl_px, float(n_u) / n_tot, acc_sh
            )
            max_afford = max(2, int(budg // max(req_notional, 1e-9)))
            cap_span = float(max_afford) * self.grid_cfg.max_step_ratio * 1.15
            if (sl_r + tp_r) <= cap_span:
                break
            if self.flex.mode == "flex_tp":
                floor_tp = max(0.15, sl_r * self.flex.min_tp_sl_ratio)
                tp_r = min(tp_r, max(floor_tp, cap_span - sl_r))
            else:
                new_tp = max(tp_r * 0.5, self.flex.min_tp_sl_ratio * sl_r, cap_span - sl_r)
                if (sl_r + new_tp) > cap_span and sl_r > sl_floor:
                    ratio_k = max(self.flex.min_tp_sl_ratio, min(tp_r / max(sl_r, 1e-9), 6.0))
                    target_sl = max(sl_floor, cap_span / (1.0 + ratio_k))
                    sl_r = min(sl_r, target_sl)
                    tp_r = max(sl_r * self.flex.min_tp_sl_ratio, min(tp_r, cap_span - sl_r))
                else:
                    tp_r = min(tp_r, max(sl_r * 2.0, new_tp))
        return sl_r, tp_r

    def build(
        self,
        symbol: str,
        side: SideType,
        entry_price: float,
        entry_atr: float,
        equity_usd: float,
        size_multiplier: float = 1.0,
    ) -> Optional[GridBlueprint]:
        sym = symbol.upper().strip()
        spans = self._fit_flex_spans(sym, side, entry_price, entry_atr, equity_usd, size_multiplier)
        if spans is None:
            return None
        sl_ratio, tp_ratio = spans

        from MarioGridBot.CORE.GRID.tail_merger import generate_candidate_steps

        for step_r in generate_candidate_steps(self.grid_cfg.min_step_ratio, self.grid_cfg.max_step_ratio):
            n_acc, n_unl = compute_interval_counts(
                sl_ratio, tp_ratio, step_r, self.grid_cfg.max_total_intervals, self.grid_cfg.sl_gap_steps
            )
            bp = self._assemble_blueprint(
                sym, side, entry_price, entry_atr, sl_ratio, tp_ratio, n_acc, n_unl, equity_usd, size_multiplier,
                apply_tail_merge=True,
            )
            if self._is_valid_bp(sym, bp):
                return bp

        n_acc, n_unload = compute_interval_counts(
            sl_ratio, tp_ratio, self.grid_cfg.max_step_ratio, self.grid_cfg.max_total_intervals, self.grid_cfg.sl_gap_steps
        )
        bp = self._assemble_blueprint(
            sym, side, entry_price, entry_atr, sl_ratio, tp_ratio, n_acc, n_unload, equity_usd, size_multiplier,
            apply_tail_merge=False,
        )
        ratio_unl = tp_ratio / (sl_ratio + tp_ratio)
        cur_total = max(2, n_acc + n_unload - 1)
        while cur_total >= 2:
            n_u = max(1, min(cur_total - 1, int(round(cur_total * ratio_unl))))
            n_a = max(1, cur_total - n_u)
            cand = self._assemble_blueprint(
                sym, side, entry_price, entry_atr, sl_ratio, tp_ratio, n_a, n_u, equity_usd, size_multiplier,
                apply_tail_merge=True,
            )
            if self._is_valid_bp(sym, cand):
                return cand
            cand_raw = self._assemble_blueprint(
                sym, side, entry_price, entry_atr, sl_ratio, tp_ratio, n_a, n_u, equity_usd, size_multiplier,
                apply_tail_merge=False,
            )
            if self._is_valid_bp(sym, cand_raw):
                return cand_raw
            bp = cand_raw if cand_raw is not None else bp
            cur_total -= 1
        return bp


class FlexRangeRebuilder(GridRangeRebuilder):
    """На 3-дневных ребилдах сжимает TP-хвост (без расширения SL-храповика) под реальный объём открытой позы."""

    def _plan_from_current_price(
        self, state: GridPositionState, sym: str, side: str, cur_px: float, cur_atr: float
    ) -> RebuildPlan:
        spans = compute_atr_span_ratios(self.grid_cfg, cur_px, cur_atr)
        if spans is None:
            return RebuildPlan("SKIP", "invalid_spans")
        sl_ratio, tp_ratio = spans

        raw_sl = cur_px * (1.0 - sl_ratio) if side == "LONG" else cur_px * (1.0 + sl_ratio)
        sl_px = self.spec_manager.round_price(sym, raw_sl)
        if self.grid_cfg.sl_ratchet_only and state.stop_loss_price is not None:
            sl_px = max(state.stop_loss_price, sl_px) if side == "LONG" else min(state.stop_loss_price, sl_px)

        if (side == "LONG" and cur_px <= sl_px) or (side == "SHORT" and cur_px >= sl_px):
            return RebuildPlan("CLOSE_SL", f"cur_px={cur_px} breached rebuilt SL={sl_px}", stop_loss_price=sl_px)

        eff_sl_ratio = abs(cur_px - sl_px) / cur_px
        if eff_sl_ratio <= 1e-4:
            return RebuildPlan("CLOSE_SL", "effective SL distance collapsed to 0", stop_loss_price=sl_px)

        spec = self.spec_manager.get_spec(sym)
        req_notional = (spec.min_notional_usd * (1.0 + self.min_notional_safety_ratio)) if spec else 5.25
        pos_notional = float(state.position_qty) * cur_px
        max_unl_afford = max(1, int(pos_notional // max(req_notional, 1e-9)))
        cap_tp = float(max_unl_afford) * self.grid_cfg.max_step_ratio * 1.15
        if tp_ratio > cap_tp:
            tp_ratio = min(tp_ratio, max(0.15, eff_sl_ratio * 2.5, cap_tp))

        built = None
        used_sl = sl_px
        for step_r in generate_candidate_steps(self.grid_cfg.min_step_ratio, self.grid_cfg.max_step_ratio):
            n_acc, n_unl = compute_interval_counts(
                eff_sl_ratio, tp_ratio, step_r, self.grid_cfg.max_total_intervals, self.grid_cfg.sl_gap_steps
            )
            ladder = build_atr_price_ladder(
                sym, side, cur_px, eff_sl_ratio, tp_ratio, n_acc, n_unl, self.grid_cfg.sl_gap_steps, self.spec_manager  # type: ignore[arg-type]
            )
            if ladder is None:
                continue
            prices, anchor_idx, built_sl = ladder
            cand = self._build_levels_with_risk_cap(state, prices, anchor_idx, built_sl, cur_px)
            if cand is not None:
                built = cand
                used_sl = built_sl
                break
        if built is None:
            return RebuildPlan("SKIP", "position_below_min_notional")
        levels, interval_qtys, uq = built
        new_cur = next(l.index for l in levels if l.role == "ANCHOR")
        return RebuildPlan(
            action="REBUILD",
            reason=f"flex cur_px ATR rebuild (atr={cur_atr:.6g}, lvls={len(levels)}, sl={used_sl})",
            lower_price=levels[0].price,
            upper_price=levels[-1].price,
            stop_loss_price=used_sl,
            anchor_index=new_cur,
            cur_grid_index=new_cur,
            single_level_qty=uq,
            levels=levels,
            interval_qtys=interval_qtys,
        )


def _maybe_wrap_slot(slot: StrategySimSlot, passport: StrategyPassport, specs: SpecManager, min_safety: float) -> StrategySimSlot:
    flex = FLEX_MAP.get(passport.strategy_id)
    if flex is not None:
        slot.fsm.grid_builder = FlexAtrRangeGridBuilder(
            passport.grid, GridCapitalSizer(passport.sizing), specs, min_safety, flex
        )
        slot.fsm.rebuilder = FlexRangeRebuilder(
            passport.grid, specs, min_safety, slot.fsm.qty_zero_epsilon
        )
    return slot


class StudyTickRunner(TickBacktestRunner):
    def _build_slot(
        self, passport: StrategyPassport, sim_cfg: SimExecutionConfig, specs: SpecManager, min_notional_safety_ratio: float
    ) -> StrategySimSlot:
        slot = super()._build_slot(passport, sim_cfg, specs, min_notional_safety_ratio)
        return _maybe_wrap_slot(slot, passport, specs, min_notional_safety_ratio)


class Study1mRunner(Intrabar1mBacktestRunner):
    def _build_slot(
        self, passport: StrategyPassport, sim_cfg: SimExecutionConfig, specs: SpecManager, min_notional_safety_ratio: float
    ) -> StrategySimSlot:
        slot = super()._build_slot(passport, sim_cfg, specs, min_notional_safety_ratio)
        return _maybe_wrap_slot(slot, passport, specs, min_notional_safety_ratio)


def _build_variants(base: StrategyPassport, symbols_20: Tuple[str, ...]) -> List[StrategyPassport]:
    t1_14 = tuple(MARIO14)
    g_legacy = replace(
        base.grid,
        target_step_ratio=0.02,
        min_step_ratio=0.02,
        max_step_ratio=0.02,
        max_total_intervals=20,
        max_tp_span_ratio=None,
    )
    g_cap50 = replace(base.grid, max_tp_span_ratio=0.50)

    pr_ss5 = replace(base.portfolio_risk, max_same_side_grids=5)
    pr_ssnull = replace(base.portfolio_risk, max_same_side_grids=None)

    sz_rp15 = replace(
        base.sizing,
        mode="risk_parity_grid",
        risk_per_trade_equity_ratio=0.015,
        risk_per_trade_usd=15.0,
        risk_min_notional_usd=60.0,
        risk_max_notional_usd=1_000_000.0,
    )
    sz_rp25 = replace(
        base.sizing,
        mode="risk_parity_grid",
        risk_per_trade_equity_ratio=0.025,
        risk_per_trade_usd=25.0,
        risk_min_notional_usd=100.0,
        risk_max_notional_usd=1_000_000.0,
    )

    specs: List[Tuple[str, Tuple[str, ...], Any, Any, SizingConfig]] = [
        ("D0_T14_I20_SSnull", t1_14, g_legacy, pr_ssnull, sz_rp15),
        ("D1_T14_I20_SS5", t1_14, g_legacy, pr_ss5, sz_rp15),
        ("D2_T14_capTP50_SSnull", t1_14, g_cap50, pr_ssnull, sz_rp15),
        ("D3_T14_capTP50_SS5", t1_14, g_cap50, pr_ss5, sz_rp15),
        ("F1_T14_FLEX_TP_SS5", t1_14, g_cap50, pr_ss5, sz_rp15),
        ("F2_T14_FLEX_PROP_SS5", t1_14, g_cap50, pr_ss5, sz_rp15),
        ("F3_20C_FLEX_PROP_SS5", symbols_20, g_cap50, pr_ss5, sz_rp15),
        ("F4_T14_FLEX_RP25_SS5", t1_14, g_cap50, pr_ss5, sz_rp25),
    ]
    return [
        replace(base, slot_id=sid, strategy_id=sid, symbols=syms, grid=g, portfolio_risk=pr, sizing=sz)
        for sid, syms, g, pr, sz in specs
    ]


async def _run_1m_async(
    start_date: str, end_date: str, warmup_days: int, variant: StrategyPassport, cfg_path: Path
) -> Tuple[Dict[str, Any], List[Tuple[int, float]]]:
    runner = Study1mRunner(BT_DIR, cfg_path=cfg_path)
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
        slot.markov_engine.update_and_evaluate(sym, c)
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
    for ym in _iter_year_months(test_start_ms, test_end_ms + 1):
        batches = load_month_day_batches_1m(ALT_1M_DIRS, variant.symbols, ym, test_start_ms, test_end_ms + 1)
        for batch in batches:
            if slot.fsm.get_equity_usd() <= 0.0:
                eq_pts.append((batch.day_end_ms - 1, 0.0))
                continue
            total_ticks += int(batch.raw_tick_count)
            await runner.process_day_batch(
                batch, [slot], last_prices_arr, funding_by_day.get(batch.day_start_ms, []),
                precompiled_signals=None, bench_bars_by_close=bench_by_close, use_jit=True, raw_mode=False,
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
    summary["is_3y"] = _extract_subwindow_metrics(eq_pts, "2021-11-01", "2024-10-31")
    summary["oos_2y"] = _extract_subwindow_metrics(eq_pts, "2024-11-01", "2026-12-08")
    return summary, eq_pts


def _run_1m_sync(task: Tuple[str, str, int, StrategyPassport, Path]) -> Tuple[Dict[str, Any], List[Tuple[int, float]]]:
    s, e, w, var, cfg = task
    return asyncio.run(_run_1m_async(s, e, w, var, cfg))


def _load_mario_rows() -> List[Dict[str, Any]]:
    if not MARIO_STUDY_JSON.exists():
        return []
    d = json.loads(MARIO_STUDY_JSON.read_text(encoding="utf-8"))
    by_6m = {r["strategy_id"]: r for r in d.get("six_m", [])}
    by_is = {r["strategy_id"]: r for r in d.get("is_3y", [])}
    by_oos = {r["strategy_id"]: r for r in d.get("oos_2y", [])}
    out = []
    for r5 in d.get("five_y", []):
        sid = r5.get("strategy_id")
        if sid in ("RPA_ALPHA14", "RRPG_ALPHA14"):
            out.append({"5y": r5, "6m": by_6m.get(sid, {}), "is": by_is.get(sid, {}), "oos": by_oos.get(sid, {})})
    return out


def _render_md(s5y: Sequence[Dict[str, Any]], s6m: Sequence[Dict[str, Any]], t5: float, t6: float, ticks6: int) -> str:
    by6 = {s["strategy_id"]: s for s in s6m}
    lines = [
        "# MarioGrid Audit: Причины просадки 5Y ($32.9k -> $9.1k), Гибкое сжатие диапазона и сравнение с Mario Classic",
        "",
        f"- **5Y (`1m-4pt`):** `2021-11-01 .. 2026-12-08` (`{t5:.1f}s`) | **6M (`aggTrades`):** `2026-06-08 .. 2026-12-08` (`{ticks6:,}` тиков, `{t6:.1f}s`)",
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
    slot_cfg = app_cfg["active_strategies"]["markov_grid_main"]
    base = StrictConfigLoader.load_strategy_passport(
        ROOT_DIR / "MarioGridBot" / "CFG" / "strategies" / "atr_grid_5x30_curpx_r3d.json",
        slot_id="base",
        slot_cfg=slot_cfg,
    )
    variants = _build_variants(base, tuple(base.symbols))

    vars_14 = [v for v in variants if tuple(v.symbols) == tuple(MARIO14)]
    vars_20 = [v for v in variants if tuple(v.symbols) != tuple(MARIO14)]

    base_bt = StrictConfigLoader.read_json(BT_DIR / "CFG" / "backtest.json")
    cfg_6m_14 = dict(base_bt)
    cfg_6m_14["symbols"] = list(MARIO14)
    cfg_6m_14_path = BT_DIR / "CACHE" / "drop_flex_cfg_6m_14.json"
    atomic_write_json(cfg_6m_14_path, cfg_6m_14)

    cfg_6m_20 = dict(base_bt)
    cfg_6m_20["symbols"] = list(base.symbols)
    cfg_6m_20_path = BT_DIR / "CACHE" / "drop_flex_cfg_6m_20.json"
    atomic_write_json(cfg_6m_20_path, cfg_6m_20)

    t0_6 = time.time()
    out_6m_14 = asyncio.run(
        StudyTickRunner(BT_DIR, cfg_path=cfg_6m_14_path).run(
            start_date="2026-06-08", end_date="2026-12-08", custom_passports=vars_14, use_jit=True, raw_mode=False
        )
    )
    out_6m_20 = asyncio.run(
        StudyTickRunner(BT_DIR, cfg_path=cfg_6m_20_path).run(
            start_date="2026-06-08", end_date="2026-12-08", custom_passports=vars_20, use_jit=True, raw_mode=False
        )
    )
    t6 = time.time() - t0_6
    s6m_all = list(out_6m_14.summaries) + list(out_6m_20.summaries)
    ticks_6m_total = out_6m_14.total_ticks_scanned + out_6m_20.total_ticks_scanned
    for s in s6m_all:
        print(
            f"  [6M] {s['strategy_id']:24s} | End=${s['end_equity_usd']:9,.2f} | DD={s['max_dd_pct']:5.1f}% | PF={s['pf']:.2f} | fills={s['grid_fills_total']}",
            flush=True,
        )

    all_syms = list(dict.fromkeys(list(MARIO14) + list(base.symbols)))
    cfg_5y = dict(base_bt)
    cfg_5y["period"] = {"start_date": "2021-11-01", "end_date": "2026-12-08", "warmup_days": 61}
    cfg_5y["symbols"] = all_syms
    cfg_5y_path = BT_DIR / "CACHE" / "drop_flex_cfg_5y.json"
    atomic_write_json(cfg_5y_path, cfg_5y)

    t0_5 = time.time()
    tasks = [("2021-11-01", "2026-12-08", 61, v, cfg_5y_path) for v in variants]
    s5y: List[Dict[str, Any]] = []
    from concurrent.futures import as_completed

    s5y_by_id: Dict[str, Dict[str, Any]] = {}
    with ProcessPoolExecutor(max_workers=4) as pool:
        futs = {pool.submit(_run_1m_sync, t): t[3].strategy_id for t in tasks}
        for fut in as_completed(futs):
            summ, _ = fut.result()
            s5y_by_id[summ["strategy_id"]] = summ
            atomic_write_json(BT_DIR / "CACHE" / f"drop_flex_5y_{summ['strategy_id']}.json", summ)
            print(
                f"  [5Y] {summ['strategy_id']:24s} | End=${summ['end_equity_usd']:10,.2f} | DD={summ['max_dd_pct']:5.1f}% | GeomC={summ['geom_calmar']:.2f} | PF={summ['pf']:.2f} | fills={summ['grid_fills_total']}",
                flush=True,
            )
    s5y = [s5y_by_id[v.strategy_id] for v in variants]
    t5 = time.time() - t0_5

    rep_dir = BT_DIR / "REPORTS"
    atomic_write_json(
        rep_dir / "drop_and_flex_study.json",
        {"t5_sec": round(t5, 2), "t6_sec": round(t6, 2), "ticks_6m": ticks_6m_total, "s5y": s5y, "s6m": s6m_all},
    )
    md = _render_md(s5y, s6m_all, t5, t6, ticks_6m_total)
    (rep_dir / "drop_and_flex_study.md").write_text(md, encoding="utf-8")
    print("\n" + md, flush=True)


if __name__ == "__main__":
    main()
