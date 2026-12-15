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


async def refresh_funding_rates(
    public_client: Any,
    slots: Sequence[Any],
    now_ms: Optional[int] = None,
) -> int:
    """Обновляет 8h Funding Rate для PortfolioRiskGuard (PROD+PAPER) и начисляет 8h фандинг в PaperGridBroker."""
    syms = sorted({sym for slot in slots for sym in slot.passport.symbols})
    if not syms or not hasattr(public_client, "get_premium_index_bulk"):
        return 0
    premium_map: Dict[str, Dict[str, float]] = await public_client.get_premium_index_bulk(syms)
    if not premium_map:
        return 0
    ts_ms = int(now_ms if now_ms is not None else time.time() * 1000)
    updated = 0
    for slot in slots:
        broker = getattr(slot, "broker", None)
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
