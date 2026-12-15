# Path: MarioGridBacktest/run_head2head_nov26_to_now.py
# Role: Честное сравнение в лоб MarioPaper (Alpha14) vs MarioGridPaper (atr_grid_5x30_curpx_r3d) с 2026-11-26 по текущий момент

from __future__ import annotations

import asyncio
import copy
import datetime
import json
import os
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np

os.environ["MARIOGRID_SILENT"] = "1"
os.environ["MARIOGRID_BACKTEST"] = "1"
os.environ["MARIO_BACKTEST"] = "1"

GRID_ROOT = Path(__file__).resolve().parent.parent
MARIO_ROOT = Path(r"C:\Users\user\Desktop\My_Pro\HP_EliteBook_735_old\MY\Mario")
CHERRY_1M = Path(r"C:\Users\user\Desktop\My_Pro\HP_EliteBook_735_old\MY\CHERRY_ROD\CherryRodBacktest\DATA\cache_1m")
MARIO_1M = MARIO_ROOT / "MarioBacktest" / "DATA" / "cache_1m"
MARIO_FUNDING = MARIO_ROOT / "MarioBacktest" / "DATA" / "cache_funding"

for p in (str(GRID_ROOT), str(MARIO_ROOT)):
    if p not in sys.path:
        sys.path.insert(0, p)

from MarioGridBot.CORE.config_loader import StrategyPassport as GridPassport, StrictConfigLoader as GridCfgLoader
from MarioGridBot.CORE.models import Candle as GridCandle
from MarioGridBot.STORAGE.json_io import atomic_write_json
from MarioGridBacktest.DATA.trade_source import DAY_MS, DayTickBatch, _iter_year_months, load_specs_from_exchange_info_file
from MarioGridBacktest.ENGINE.backtest_runner import _group_funding_by_day
from MarioGridBacktest.ENGINE.sim_broker import SimExecutionConfig
from MarioGridBacktest.run_fiveyear_1m import (
    Intrabar1mBacktestRunner,
    _aggregate_4h_candles,
    _expand_1m_to_4pt_ticks,
    _load_symbol_1m_month,
    load_warmup_4h_graceful,
)

from MarioBot.CORE.config_loader import StrictConfigLoader as MarioCfgLoader
from MarioBacktest.ENGINE.tournament_runner import TournamentRunner
from MarioBacktest.ENGINE.vision_parser import Aligned1mDataset, BinanceVision1mParser
from MarioBacktest.run_trailing_and_sizing_study import _attach_funding, _enable_pure_gmm_memoization


FAPI_BASE = "https://fapi.binance.com"


def _http_get_json(url: str, timeout: float = 20.0) -> Any:
    for attempt in range(4):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "MarioHead2Head/1.0"})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except Exception:
            if attempt == 3:
                raise
            time.sleep(0.5 * (attempt + 1))


def _sync_symbol_dec_1m(sym: str, out_dir: Path, start_ms: int, end_ms: int) -> Tuple[str, int, int]:
    """Инкрементально докачивает свежие 1m свечи Binance Futures REST API за [start_ms, end_ms) в YYYY-MM.npz."""
    out_path = out_dir / f"{sym}_1m_M_2026-12.npz"
    ts_list: List[int] = []
    oh_list: List[Tuple[float, float, float, float, float]] = []
    cursor = int(start_ms)

    ts_old = np.empty(0, dtype=np.int64)
    oh_old = np.empty((0, 5), dtype=np.float64)
    if out_path.exists():
        with np.load(out_path, allow_pickle=False) as z:
            ts_old = z["ts_ms"].astype(np.int64)
            oh_old = z["ohlcv"].astype(np.float64)
            if ts_old.shape[0] > 0:
                cursor = max(cursor, int(ts_old[-1]) + 60_000)

    while cursor < end_ms:
        url = (
            f"{FAPI_BASE}/fapi/v1/klines?symbol={sym}&interval=1m"
            f"&startTime={cursor}&endTime={end_ms - 1}&limit=1500"
        )
        rows = _http_get_json(url)
        if not rows:
            break
        last_open = cursor
        for r in rows:
            t_open = int(r[0])
            if t_open >= end_ms:
                continue
            ts_list.append(t_open)
            oh_list.append((float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[5])))
            last_open = t_open
        nxt = last_open + 60_000
        if nxt <= cursor or len(rows) < 1500:
            break
        cursor = nxt

    if ts_list:
        ts_new = np.asarray(ts_list, dtype=np.int64)
        oh_new = np.asarray(oh_list, dtype=np.float64)
        ts_arr = np.concatenate((ts_old, ts_new)) if ts_old.shape[0] else ts_new
        oh_arr = np.vstack((oh_old, oh_new)) if oh_old.shape[0] else oh_new
    else:
        ts_arr, oh_arr = ts_old, oh_old

    if ts_arr.shape[0] > 1:
        _, uniq = np.unique(ts_arr, return_index=True)
        ts_arr, oh_arr = ts_arr[uniq], oh_arr[uniq]
    if ts_list or not out_path.exists():
        np.savez_compressed(out_path, ts_ms=ts_arr, ohlcv=oh_arr)
    return sym, int(ts_arr.shape[0]), (int(ts_arr[-1]) if ts_arr.shape[0] else 0)


def _sync_symbol_funding(sym: str, src_funding_dir: Path, out_dir: Path, end_ms: int) -> Tuple[str, int]:
    """Объединяет исторический кэш фандинга со свежими записями /fapi/v1/fundingRate до end_ms."""
    ts_parts: List[np.ndarray] = []
    rt_parts: List[np.ndarray] = []
    last_cached_ts = int(datetime.datetime(2026, 11, 1, tzinfo=datetime.timezone.utc).timestamp() * 1000)

    src_f = src_funding_dir / f"{sym}_funding.npz"
    if src_f.exists():
        with np.load(src_f, allow_pickle=False) as z:
            t_old = z["ts_ms"].astype(np.int64)
            r_old = z["rate"].astype(np.float64)
            if t_old.shape[0] > 0:
                ts_parts.append(t_old)
                rt_parts.append(r_old)
                last_cached_ts = int(np.max(t_old))

    cursor = last_cached_ts + 1
    new_ts: List[int] = []
    new_rt: List[float] = []
    while cursor < end_ms:
        url = (
            f"{FAPI_BASE}/fapi/v1/fundingRate?symbol={sym}"
            f"&startTime={cursor}&endTime={end_ms}&limit=1000"
        )
        rows = _http_get_json(url)
        if not rows:
            break
        max_t = cursor
        for r in rows:
            ft = int(r["fundingTime"])
            fr = float(r["fundingRate"])
            new_ts.append(ft)
            new_rt.append(fr)
            if ft > max_t:
                max_t = ft
        if len(rows) < 1000 or max_t + 1 <= cursor:
            break
        cursor = max_t + 1

    if new_ts:
        ts_parts.append(np.asarray(new_ts, dtype=np.int64))
        rt_parts.append(np.asarray(new_rt, dtype=np.float64))

    ts_all = np.concatenate(ts_parts) if ts_parts else np.empty(0, dtype=np.int64)
    rt_all = np.concatenate(rt_parts) if rt_parts else np.empty(0, dtype=np.float64)
    if ts_all.shape[0] > 1:
        order = np.argsort(ts_all, kind="mergesort")
        ts_all, rt_all = ts_all[order], rt_all[order]
        uniq = np.empty(ts_all.shape[0], dtype=bool)
        uniq[0] = True
        uniq[1:] = ts_all[1:] != ts_all[:-1]
        ts_all, rt_all = ts_all[uniq], rt_all[uniq]
    np.savez_compressed(out_dir / f"{sym}_funding.npz", ts_ms=ts_all, rate=rt_all)
    return sym, int(ts_all.shape[0])


def sync_december_market_data(symbols: Sequence[str], dec_dir: Path, fund_dir: Path, end_ms: int) -> int:
    dec_dir.mkdir(parents=True, exist_ok=True)
    fund_dir.mkdir(parents=True, exist_ok=True)
    dec_start_ms = int(datetime.datetime(2026, 12, 1, 0, 0, tzinfo=datetime.timezone.utc).timestamp() * 1000)

    max_ts_seen = 0
    with ThreadPoolExecutor(max_workers=6) as pool:
        futs_k = [pool.submit(_sync_symbol_dec_1m, s, dec_dir, dec_start_ms, end_ms) for s in symbols]
        for fut in as_completed(futs_k):
            _, _, last_t = fut.result()
            if last_t > max_ts_seen:
                max_ts_seen = last_t
        futs_f = [pool.submit(_sync_symbol_funding, s, MARIO_FUNDING, fund_dir, end_ms) for s in symbols]
        for fut in as_completed(futs_f):
            fut.result()
    return max_ts_seen + 60_000


def _load_batches_window(
    dirs: Sequence[Path],
    symbols: Tuple[str, ...],
    start_ms: int,
    end_ms: int,
) -> List[DayTickBatch]:
    """Собирает точные 1m-4pt батчи строго в [start_ms, end_ms) без незакрытых будущих 4H-свечей."""
    sym_day_ticks: Dict[int, Dict[int, Tuple[np.ndarray, np.ndarray]]] = {}
    sym_day_bars: Dict[int, Dict[str, List[GridCandle]]] = {}
    months = _iter_year_months(start_ms, end_ms)

    for s_idx, sym in enumerate(symbols):
        ts_parts, oh_parts = [], []
        for ym in months:
            t_m, o_m = _load_symbol_1m_month(dirs, sym, ym)
            if t_m.shape[0] > 0:
                ts_parts.append(t_m)
                oh_parts.append(o_m)
        if not ts_parts:
            continue
        ts_raw = np.concatenate(ts_parts)
        oh_raw = np.concatenate(oh_parts)
        mask = (ts_raw >= start_ms) & (ts_raw < end_ms)
        ts_m, oh_m = ts_raw[mask], oh_raw[mask]
        _, uniq = np.unique(ts_m, return_index=True)
        ts_m, oh_m = ts_m[uniq], oh_m[uniq]

        day_ids = ts_m // DAY_MS
        ch = np.flatnonzero(day_ids[1:] != day_ids[:-1]) + 1
        starts = np.concatenate(([0], ch))
        ends = np.concatenate((ch, [ts_m.shape[0]]))
        for s_i, e_i in zip(starts.tolist(), ends.tolist()):
            d_ms = int(day_ids[s_i]) * DAY_MS
            ts_d, oh_d = ts_m[s_i:e_i], oh_m[s_i:e_i]
            t4, p4 = _expand_1m_to_4pt_ticks(ts_d, oh_d)
            sym_day_ticks.setdefault(d_ms, {})[s_idx] = (t4, p4)
            max_close = min(d_ms + DAY_MS, end_ms)
            sym_day_bars.setdefault(d_ms, {})[sym] = _aggregate_4h_candles(sym, ts_d, oh_d, max_close)

    batches: List[DayTickBatch] = []
    cur_ms = (start_ms // DAY_MS) * DAY_MS
    while cur_ms < end_ms:
        d_end = min(cur_ms + DAY_MS, end_ms)
        d_str = datetime.datetime.fromtimestamp(cur_ms / 1000.0, datetime.timezone.utc).strftime("%Y-%m-%d")
        d_ticks = sym_day_ticks.get(cur_ms, {})
        d_bars = sym_day_bars.get(cur_ms, {})
        bars_4h = {sym: d_bars.get(sym, []) for sym in symbols}
        if not d_ticks:
            batches.append(
                DayTickBatch(d_str, cur_ms, d_end, symbols, np.empty(0, dtype=np.int32), np.empty(0, dtype=np.int64), np.empty(0, dtype=np.float64), bars_4h, 0)
            )
        else:
            s_p, t_p, p_p = [], [], []
            for s_idx, (t4, p4) in d_ticks.items():
                s_p.append(np.full(t4.shape[0], s_idx, dtype=np.int32))
                t_p.append(t4)
                p_p.append(p4)
            all_s, all_t, all_p = np.concatenate(s_p), np.concatenate(t_p), np.concatenate(p_p)
            order = np.argsort(all_t, kind="mergesort")
            batches.append(
                DayTickBatch(d_str, cur_ms, d_end, symbols, all_s[order], all_t[order], all_p[order], bars_4h, int(all_t.shape[0]))
            )
        cur_ms += DAY_MS
    return batches


async def run_mariogrid_paper_exact(
    dirs: Sequence[Path],
    fund_dir: Path,
    start_ms: int,
    end_ms: int,
    slippage_pct_override: Optional[float] = None,
) -> Dict[str, Any]:
    bt_dir = GRID_ROOT / "MarioGridBacktest"
    runner = Intrabar1mBacktestRunner(bt_dir)
    paper_cfg = GridCfgLoader.read_json(GRID_ROOT / "MarioGridPaper" / "CFG" / "app_paper.json")
    slot_cfg = copy.deepcopy(paper_cfg["active_strategies"]["markov_grid_paper"])
    passport_path = GRID_ROOT / "MarioGridBot" / "CFG" / "strategies" / str(slot_cfg["passport"])
    passport = GridCfgLoader.load_strategy_passport(passport_path, slot_id="mg_paper_h2h", slot_cfg=slot_cfg)

    ex_cfg = dict(runner.cfg["execution"])
    pb_cfg = paper_cfg["paper_broker"]
    ex_cfg["market_slippage_pct"] = (
        float(slippage_pct_override) if slippage_pct_override is not None else float(pb_cfg["market_slippage_pct"])
    )
    ex_cfg["maker_fee_pct"] = float(pb_cfg["maker_fee_pct"])
    ex_cfg["taker_fee_pct"] = float(pb_cfg["taker_fee_pct"])
    ex_cfg["fill_on_touch"] = bool(pb_cfg["fill_on_touch"])
    sim_cfg = SimExecutionConfig.from_dict(ex_cfg)
    min_notional_safety = float(paper_cfg["binance_futures"]["min_notional_safety_pct"]) / 100.0
    specs = load_specs_from_exchange_info_file(runner.cfg["data_sources"]["specs_file"])

    symbols = tuple(passport.symbols)
    warmup_start_ms = start_ms - int(paper_cfg["binance_futures"]["warmup_days"]) * DAY_MS
    sl = runner._build_slot(passport, sim_cfg, specs, min_notional_safety)

    warmup_bars = load_warmup_4h_graceful(dirs, symbols, warmup_start_ms, start_ms)
    btc_all = load_warmup_4h_graceful(dirs, ("BTCUSDT",), warmup_start_ms, end_ms).get("BTCUSDT", [])
    for bc in btc_all:
        if bc.close_ts_ms <= start_ms:
            sl.market_sentinel.update_benchmark(bc)
    bench_test_map = {int(c.close_ts_ms): c for c in btc_all if c.close_ts_ms > start_ms}

    # Загружаем funding
    raw_funding: Dict[str, Tuple[np.ndarray, np.ndarray]] = {}
    for sym in symbols:
        fp = fund_dir / f"{sym}_funding.npz"
        with np.load(fp, allow_pickle=False) as z:
            raw_funding[sym] = (z["ts_ms"].astype(np.int64), z["rate"].astype(np.float64))
    funding_by_day = _group_funding_by_day(symbols, start_ms, end_ms, None, raw_funding)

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
    sl.metrics.record_equity_point(start_ms, sl.fsm.get_equity_usd())

    batches = _load_batches_window(dirs, symbols, start_ms, end_ms)
    total_ticks = 0
    for b in batches:
        total_ticks += await runner.process_day_batch(
            batch=b, slots=[sl], last_prices_arr=last_prices_arr,
            day_funding_events=funding_by_day.get(b.day_start_ms, []),
            precompiled_signals=None, bench_bars_by_close=bench_test_map, use_jit=True, raw_mode=False,
        )

    open_before = sl.fsm.count_active_grids()
    open_list = [
        {
            "symbol": st.symbol,
            "side": st.side,
            "cur_px": round(sl.fsm.last_prices.get(st.symbol, 0.0), 6),
            "peels": int(st.peels_count),
            "fills": int(st.grid_fills_count),
            "realized_grid_net_usd": round(st.realized_grid_net_pnl_usd(), 2),
            "unrealized_usd": round(st.unrealized_pnl_usd(sl.fsm.last_prices.get(st.symbol)), 2),
        }
        for st in sl.fsm.get_active_states()
    ]
    await runner._close_open_grids_end_of_sim([sl], end_ms)
    sl.metrics.record_equity_point(end_ms, sl.fsm.get_equity_usd())
    days_exact = (end_ms - start_ms) / float(DAY_MS)
    sm = sl.metrics.build_summary(
        end_equity_usd=sl.fsm.get_equity_usd(),
        realized_balance_usd=sl.fsm.realized_balance_usd,
        open_grids_count=open_before,
        total_ticks_scanned=total_ticks,
        event_ticks_processed=sl.event_ticks,
        period_days=max(1, int(round(days_exact))),
    )
    sm["peels_total"] = sum(int(c.peels_count) for c in sl.metrics.cycles)
    sm["open_at_end"] = open_list
    sm["cycles_detail"] = [
        {
            "sym": c.symbol, "side": c.side,
            "open_utc": datetime.datetime.fromtimestamp(c.opened_ts_ms / 1000.0, datetime.timezone.utc).strftime("%m-%d %H:%M"),
            "close_utc": datetime.datetime.fromtimestamp(c.closed_ts_ms / 1000.0, datetime.timezone.utc).strftime("%m-%d %H:%M"),
            "peels": c.peels_count, "fills": c.grid_fills_count, "rebuilds": c.rebuilds_count,
            "net": round(c.net_pnl_usd, 2), "reason": c.exit_reason,
        }
        for c in sl.metrics.cycles
    ]
    sm["equity_points"] = list(sl.metrics.equity_points)
    return sm


def run_mario_classic_paper_exact(
    dirs: Sequence[Path],
    fund_dir: Path,
    start_ms: int,
    end_ms: int,
) -> Dict[str, Any]:
    _enable_pure_gmm_memoization()
    mario_bt = MARIO_ROOT / "MarioBacktest"
    tr = TournamentRunner(mario_bt)

    paper_app = MarioCfgLoader.read_json(MARIO_ROOT / "MarioPaper" / "CFG" / "app.json")
    slot_cfg = copy.deepcopy(paper_app["active_strategies"]["markov_alpha_top14_paper"])
    p_path = MARIO_ROOT / "MarioBot" / "CFG" / "strategies" / str(slot_cfg["passport"])
    passport = MarioCfgLoader.load_strategy_passport(p_path, slot_cfg=slot_cfg, slot_id="mario_paper_h2h")

    exec_cfg = dict(tr.exec_cfg)
    exec_cfg["taker_fee_rate"] = float(paper_app["paper_execution"]["taker_fee_rate"])
    exec_cfg["slippage_rate"] = float(paper_app["paper_execution"]["slippage_rate"])
    tr.runner = type(tr.runner)(tr.spec_manager, exec_cfg)

    all_syms = sorted(set(passport.symbols) | {"BTCUSDT"})
    warmup_days = int(paper_app["binance_futures"]["warmup_days"])
    warmup_start_ms = start_ms - warmup_days * DAY_MS

    parser = BinanceVision1mParser(
        cache_dir=Path(dirs[0]),
        extra_cache_dirs=[Path(d) for d in dirs[1:]],
        max_workers=8,
        http_timeout_sec=10.0,
        http_retries=1,
    )
    ds_raw = parser.build_aligned_dataset(all_syms, warmup_start_ms, start_ms, end_ms, skip_download=True)
    ds = _attach_funding(ds_raw, fund_dir)
    sm = tr.runner.run_passport(passport, ds, include_trades=True)
    return sm


def main() -> None:
    dec_dir = GRID_ROOT / "MarioGridBacktest" / "CACHE" / "head2head_nov26_dec15_1m"
    fund_dir = GRID_ROOT / "MarioGridBacktest" / "CACHE" / "head2head_nov26_dec15_funding"
    paper_cfg = GridCfgLoader.read_json(GRID_ROOT / "MarioGridPaper" / "CFG" / "app_paper.json")
    symbols = list(paper_cfg["active_strategies"]["markov_grid_paper"]["symbols"]) + ["BTCUSDT"]

    now_utc = datetime.datetime.now(datetime.timezone.utc)
    end_ms = (int(now_utc.timestamp()) // 60) * 60_000
    print(f"Syncing Binance 1m klines & funding 2026-12-01 .. {now_utc:%Y-%m-%d %H:%M UTC}...", flush=True)
    actual_end_ms = sync_december_market_data(symbols, dec_dir, fund_dir, end_ms)
    end_dt = datetime.datetime.fromtimestamp(actual_end_ms / 1000.0, datetime.timezone.utc)
    print(f"Synced up to {end_dt:%Y-%m-%d %H:%M UTC}", flush=True)

    dirs = [dec_dir, MARIO_1M, CHERRY_1M]
    anchors = [
        ("NOV26_00UTC", int(datetime.datetime(2026, 11, 26, 0, 0, tzinfo=datetime.timezone.utc).timestamp() * 1000)),
    ]

    report_rows: List[Dict[str, Any]] = []
    for tag, start_ms in anchors:
        s_dt = datetime.datetime.fromtimestamp(start_ms / 1000.0, datetime.timezone.utc)
        print(f"\n=== {tag}: {s_dt:%Y-%m-%d %H:%M} .. {end_dt:%Y-%m-%d %H:%M UTC} ===", flush=True)
        m_res = run_mario_classic_paper_exact(dirs, fund_dir, start_ms, actual_end_ms)
        g_res_02 = asyncio.run(run_mariogrid_paper_exact(dirs, fund_dir, start_ms, actual_end_ms, slippage_pct_override=None))
        g_res_01 = asyncio.run(run_mariogrid_paper_exact(dirs, fund_dir, start_ms, actual_end_ms, slippage_pct_override=0.01))

        m_trades = m_res.get("trades", [])
        m_open_end = [t for t in m_trades if str(t.get("reason", "")).upper() in ("END_OF_SIM", "FORCE_CLOSE", "SIM_END")]
        m_closed = [t for t in m_trades if t not in m_open_end]
        m_open_pnl = round(sum(float(t.get("net_pnl_usd", 0.0)) for t in m_open_end), 2)
        m_closed_pnl = round(float(m_res["net_pnl_usd"]) - m_open_pnl, 2)

        g_open_end = g_res_02.get("open_at_end", [])
        g_cycles = g_res_02.get("cycles_detail", [])
        g_closed_cyc = [c for c in g_cycles if str(c.get("reason", "")).upper() not in ("END_OF_SIM", "FORCE_CLOSE")]
        g_open_grid_real = round(sum(float(o.get("realized_grid_net_usd", 0.0)) for o in g_open_end), 2)
        g_open_float = round(sum(float(o.get("unrealized_usd", 0.0)) for o in g_open_end), 2)

        print(
            f"  Classic Mario (RP 2.5%, $150-$1k, PR=0.125): EndEq=${m_res['end_equity_usd']:,.2f} "
            f"({m_res['roi_pct']:+.2f}%) DD={m_res['max_drawdown_pct']:.2f}% Min=${m_res['min_equity_usd']:,.2f} "
            f"PF={m_res['profit_factor']:.2f} WR={m_res['winrate_pct']:.1f}% "
            f"tr={m_res['total_trades']} (closed={len(m_closed)} ${m_closed_pnl:+.2f}, open_end={len(m_open_end)} ${m_open_pnl:+.2f}) "
            f"Fees=-${abs(m_res['total_fees_usd']):.2f} Fund=${m_res.get('total_funding_usd', 0.0):+.2f} reasons={m_res.get('exit_reasons')}",
            flush=True,
        )
        print(
            f"  MarioGrid (RP 1.5%, $60-nocap, w=5, slip 0.02%): EndEq=${g_res_02['end_equity_usd']:,.2f} "
            f"({g_res_02['roi_pct']:+.2f}%) DD={g_res_02['max_dd_pct']:.2f}% Min=${g_res_02['min_equity_usd']:,.2f} "
            f"PF={g_res_02['pf']:.2f} WR={g_res_02['wr_pct']:.1f}% "
            f"cyc={g_res_02['cycles']} (closed={len(g_closed_cyc)}, open_end={len(g_open_end)} gridReal=${g_open_grid_real:+.2f} float=${g_open_float:+.2f}) "
            f"peels={g_res_02['peels_total']}/{g_res_02['grid_fills_total']} PP_alpha=${g_res_02['net_pingpong_alpha_usd']:+.2f} "
            f"Fees=${g_res_02['fees_usd']:+.2f} Fund=${g_res_02['funding_usd']:+.2f} reasons={g_res_02.get('exit_reasons')}",
            flush=True,
        )
        print(
            f"  MarioGrid (parity slip 0.01%): EndEq=${g_res_01['end_equity_usd']:,.2f} ({g_res_01['roi_pct']:+.2f}%) "
            f"DD={g_res_01['max_dd_pct']:.2f}% PF={g_res_01['pf']:.2f} peels={g_res_01['peels_total']}/{g_res_01['grid_fills_total']}",
            flush=True,
        )
        report_rows.append(
            {
                "anchor": tag,
                "start_utc": s_dt.isoformat(),
                "end_utc": end_dt.isoformat(),
                "mario_classic": m_res,
                "mario_grid_paper_02": g_res_02,
                "mario_grid_parity_01": g_res_01,
            }
        )

    out_path = GRID_ROOT / "MarioGridBacktest" / "REPORTS" / "head2head_nov26_to_now.json"
    atomic_write_json(out_path, {"generated_utc": now_utc.isoformat(), "end_utc": end_dt.isoformat(), "runs": report_rows})
    print(f"\nSaved full JSON report -> {out_path}", flush=True)


if __name__ == "__main__":
    main()
