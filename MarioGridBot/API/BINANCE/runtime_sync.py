# Path: MarioGridBot/API/BINANCE/runtime_sync.py
# Role: Общие сервисы синхронизации для PROD и PAPER (klines catchup, 8h funding feed, HEDGE preflight и optional time sync)

from __future__ import annotations

import asyncio
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence

from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.candle_aggregator import timeframe_to_ms
from MarioGridBot.CORE.config_loader import BinanceFuturesConfig
from MarioGridBot.CORE.models import Candle

_LOG = UnifiedLogger("RuntimeSync")
_EIGHT_H_MS = 28_800_000
_MAX_INCOME_WINDOW_MS = 6 * 86_400_000


async def fetch_klines_range(
    public_client: Any,
    symbol: str,
    interval: str,
    tf_ms: int,
    start_ms: int,
    end_ms: int,
) -> List[Candle]:
    """Загружает закрытые свечи с Binance /fapi/v1/klines в диапазоне [start_ms, end_ms)."""
    out: List[Candle] = []
    cursor = int(start_ms)
    sym = symbol.upper().strip()
    while cursor < end_ms:
        rows = await public_client.get_klines(sym, interval, start_time_ms=cursor, end_time_ms=end_ms, limit=1500)
        if not rows:
            break
        last_open = cursor
        for r in rows:
            open_ms, close_ms = int(r[0]), int(r[6]) + 1
            if close_ms > end_ms:
                continue
            out.append(Candle(sym, open_ms, close_ms, float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[5])))
            last_open = open_ms
        nxt = last_open + tf_ms
        if nxt <= cursor or len(rows) < 1500:
            break
        cursor = nxt
    return out


async def catchup_closed_candles(
    public_client: Any,
    slots: Sequence[Any],
    on_closed_candle: Callable[[str, Candle], Awaitable[None]],
) -> int:
    """Догружает пропущенные закрытые свечи через REST при реконнекте Price WS или пропуске 4H границы."""
    ref_now = int(time.time() * 1000)
    caught_up = 0
    for slot in slots:
        tf = slot.passport.markov.candle_timeframe
        tf_ms = timeframe_to_ms(tf)
        closed_end_ms = (ref_now // tf_ms) * tf_ms
        catchup_syms = list(slot.passport.symbols)
        ms_cfg = slot.passport.market_sentinel
        if ms_cfg.enabled and ms_cfg.btc_sentiment_enabled and ms_cfg.benchmark_symbol not in catchup_syms:
            catchup_syms.insert(0, ms_cfg.benchmark_symbol)
        for sym in catchup_syms:
            last_close = slot.aggregator.get_last_close_ts_ms(sym)
            if last_close is None or last_close >= closed_end_ms:
                continue
            try:
                bars = await fetch_klines_range(public_client, sym, tf, tf_ms, last_close, closed_end_ms)
            except Exception as exc:
                _LOG.warning(f"[{slot.passport.slot_id}] Catchup {sym} {tf} error: {exc}")
                continue
            if bars:
                _LOG.info(f"[{slot.passport.slot_id}] Caught up {len(bars)} closed {tf} bar(s) for {sym}")
            for bar in bars:
                await on_closed_candle(tf, bar)
                caught_up += 1
    return caught_up


async def _sync_paper_slot_funding(public_client: Any, slot: Any, ts_ms: int) -> bool:
    broker = getattr(slot, "broker", None)
    fsm = getattr(slot, "fsm", None)
    if broker is None or fsm is None or not hasattr(broker, "get_side_funding_usd"):
        return False
    active = list(fsm.get_active_states())
    if not active:
        return False
    if hasattr(broker, "needs_historical_funding_catchup") and hasattr(public_client, "get_funding_rate_history"):
        catchup: Dict[str, Dict[Any, int]] = {}
        for gs in active:
            if gs.opened_ts_ms and broker.needs_historical_funding_catchup(gs.symbol, gs.side, gs.opened_ts_ms, ts_ms):
                catchup.setdefault(gs.symbol, {})[gs.side] = int(gs.opened_ts_ms)
        for sym, by_side in catchup.items():
            try:
                rows = await public_client.get_funding_rate_history(sym, start_time_ms=min(by_side.values()), end_time_ms=ts_ms)
                if rows:
                    broker.reconcile_historical_funding(sym, rows, by_side, ts_ms)
            except Exception as exc:
                _LOG.warning(f"[{slot.passport.slot_id}] Historical funding catchup {sym} error: {exc}")
    changed = False
    for gs in active:
        accrued = float(broker.get_side_funding_usd(gs.symbol, gs.side, gs.opened_ts_ms))
        if await fsm.update_open_funding_usd(gs.symbol, gs.side, accrued):
            changed = True
    return changed


async def _fetch_funding_income_rows(client: Any, symbol: str, start_ms: int, end_ms: int) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    seen: set[Any] = set()
    cursor = int(start_ms)
    while cursor < end_ms:
        w_end = min(end_ms, cursor + _MAX_INCOME_WINDOW_MS)
        batch = await client.fetch_income(symbol=symbol, income_type="FUNDING_FEE", start_time_ms=cursor, end_time_ms=w_end, limit=1000)
        for row in batch:
            t_ms = int(row.get("time", 0) or 0)
            k = row.get("tranId") if row.get("tranId") is not None else (t_ms, row.get("income"))
            if k not in seen:
                seen.add(k)
                rows.append(row)
        if w_end >= end_ms:
            break
        cursor = w_end
    return rows


async def _sync_prod_slot_funding(slot: Any, ts_ms: int) -> bool:
    fsm = getattr(slot, "fsm", None)
    cl = getattr(slot, "client", None) or (getattr(fsm, "broker", None) if fsm is not None else None)
    if fsm is None or cl is None or not getattr(cl, "api_key", "") or not hasattr(cl, "fetch_income"):
        return False
    latest_8h = max(0, ((int(ts_ms) - 15_000) // _EIGHT_H_MS) * _EIGHT_H_MS)
    if latest_8h <= 0:
        return False
    by_sym: Dict[str, List[Any]] = {}
    for gs in fsm.get_active_states():
        if gs.opened_ts_ms and int(gs.opened_ts_ms) < latest_8h:
            by_sym.setdefault(gs.symbol, []).append(gs)
    wm: Optional[Dict[str, int]] = getattr(slot, "_funding_sync_wm", None)
    if wm is None:
        wm = {}
        setattr(slot, "_funding_sync_wm", wm)
    changed = False
    for sym, sym_states in by_sym.items():
        if wm.get(sym, 0) >= latest_8h:
            continue
        min_open = min(int(gs.opened_ts_ms) for gs in sym_states)
        try:
            incomes = await _fetch_funding_income_rows(cl, sym, min_open, ts_ms)
        except Exception as exc:
            _LOG.warning(f"[{slot.passport.slot_id}] Open funding sync {sym} error: {exc}")
            continue
        for gs in sym_states:
            total = 0.0
            for row in incomes:
                r_ts = int(row.get("time", 0) or 0)
                if r_ts < int(gs.opened_ts_ms):
                    continue
                ps = str(row.get("positionSide", "")).upper().strip()
                if ps in ("LONG", "SHORT") and ps != gs.side:
                    continue
                if ps not in ("LONG", "SHORT") and len(sym_states) > 1:
                    continue
                total += float(row.get("income", 0.0) or 0.0)
            if await fsm.update_open_funding_usd(gs.symbol, gs.side, total):
                changed = True
        wm[sym] = latest_8h
    return changed


async def refresh_funding_rates(
    public_client: Any,
    slots: Sequence[Any],
    now_ms: Optional[int] = None,
) -> int:
    """Обновляет 8h Funding Rate для Guard (PROD+PAPER), доначисляет Paper и синхронизирует открытый funding в FSM."""
    syms = sorted({sym for slot in slots for sym in slot.passport.symbols})
    ts_ms = int(now_ms if now_ms is not None else time.time() * 1000)
    premium_map: Dict[str, Dict[str, float]] = (
        await public_client.get_premium_index_bulk(syms)
        if (syms and hasattr(public_client, "get_premium_index_bulk"))
        else {}
    )
    updated = 0
    for slot in slots:
        broker = getattr(slot, "broker", None)
        if premium_map:
            for sym in slot.passport.symbols:
                info = premium_map.get(sym)
                if info is None:
                    continue
                rate = float(info["funding_rate"])
                slot.portfolio_risk_guard.update_funding_rate(sym, rate)
                if broker is not None and hasattr(broker, "update_funding_snapshot"):
                    broker.update_funding_snapshot(
                        symbol=sym,
                        rate=rate,
                        mark_price=float(info["mark_price"]),
                        next_funding_time_ms=int(info["next_funding_time_ms"]),
                        now_ms=ts_ms,
                    )
                updated += 1
        fsm = getattr(slot, "fsm", None)
        if fsm is None:
            continue
        paper_mode = broker is not None and hasattr(broker, "get_side_funding_usd")
        dirty = (
            await _sync_paper_slot_funding(public_client, slot, ts_ms)
            if paper_mode
            else await _sync_prod_slot_funding(slot, ts_ms)
        )
        if dirty:
            an = getattr(slot, "analytics", None)
            if an is not None:
                an.update_active_grids(fsm.get_active_states(), fsm.last_prices, fsm.get_equity_usd())
                an.flush()
    return updated


async def run_exchange_preflight(
    bf_cfg: BinanceFuturesConfig,
    public_client: Any,
    slots: Sequence[Any],
    on_critical_alert: Optional[Callable[[str], Awaitable[None]]] = None,
) -> None:
    """
    Предполётные проверки биржи (управляются строго из app.json):
    - time_sync_enabled=true -> синхронизирует offset по /fapi/v1/time (по умолчанию false);
    - verify_hedge_mode_on_start=true -> проверяет HEDGE Mode на каждом боевом API-ключе и падает fail-fast при One-Way Mode.
    """
    if bf_cfg.time_sync_enabled and hasattr(public_client, "sync_server_time"):
        offset = await public_client.sync_server_time()
        if offset is not None:
            for slot in slots:
                cl = getattr(slot, "client", None)
                if cl is not None and hasattr(cl, "set_time_offset_ms"):
                    cl.set_time_offset_ms(offset)

    if not bf_cfg.verify_hedge_mode_on_start:
        return
    checked_keys: set[str] = set()
    for slot in slots:
        cl = getattr(slot, "client", None)
        if cl is None or not getattr(cl, "api_key", "") or not hasattr(cl, "fetch_hedge_mode"):
            continue
        key_tag = str(getattr(cl, "api_key_name", slot.passport.slot_id))
        if key_tag in checked_keys:
            continue
        checked_keys.add(key_tag)
        dual = await cl.fetch_hedge_mode()
        if dual is False:
            msg = f"CRITICAL: Account [{key_tag}] is in ONE-WAY Mode! Enable HEDGE Mode on Binance Futures."
            _LOG.error(msg)
            if on_critical_alert is not None:
                await on_critical_alert(f"🚨 <b>{msg}</b>")
            raise RuntimeError(msg)
        if dual is True:
            _LOG.info(f"[{key_tag}] Exchange HEDGE Mode verified (dualSidePosition=True)")


async def run_periodic_sync_loop(
    is_running_fn: Callable[[], bool],
    bf_cfg: BinanceFuturesConfig,
    public_client: Any,
    slots: Sequence[Any],
    on_closed_candle: Optional[Callable[[str, Candle], Awaitable[None]]] = None,
    candle_catchup_interval_sec: float = 30.0,
) -> None:
    """
    Фоновая периодическая синхронизация фандинга (/fapi/v1/premiumIndex), времени (при time_sync_enabled=true)
    и страховочная REST-догонялка закрытых 4H свечей (если граница свечи пришлась на прогрев или WS пропустил k.x=True).
    """
    last_funding_m = time.monotonic()
    last_time_m = time.monotonic()
    last_candle_m = time.monotonic() - max(1.0, float(candle_catchup_interval_sec))
    while is_running_fn():
        now_m = time.monotonic()
        if on_closed_candle is not None and (now_m - last_candle_m) >= candle_catchup_interval_sec:
            last_candle_m = now_m
            try:
                await catchup_closed_candles(public_client, slots, on_closed_candle)
            except Exception as exc:
                _LOG.warning(f"Periodic kline catchup error: {exc}")
        if (now_m - last_funding_m) >= bf_cfg.funding_poll_interval_sec:
            last_funding_m = now_m
            try:
                await refresh_funding_rates(public_client, slots)
            except Exception as exc:
                _LOG.warning(f"Periodic funding refresh error: {exc}")
        if bf_cfg.time_sync_enabled and (now_m - last_time_m) >= bf_cfg.time_sync_interval_sec:
            last_time_m = now_m
            try:
                offset = await public_client.sync_server_time()
                if offset is not None:
                    for slot in slots:
                        cl = getattr(slot, "client", None)
                        if cl is not None and hasattr(cl, "set_time_offset_ms"):
                            cl.set_time_offset_ms(offset)
            except Exception as exc:
                _LOG.warning(f"Periodic time sync error: {exc}")
        if not is_running_fn():
            break
        await asyncio.sleep(5.0)
