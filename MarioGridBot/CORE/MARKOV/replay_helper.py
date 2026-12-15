# Path: MarioGridBot/CORE/MARKOV/replay_helper.py
# Role: Чистый доменный сервис догонки неисполненных сигналов Маркова текущих UTC-суток и телеметрии скана

from __future__ import annotations

import time
from typing import Any, List, Optional, Sequence, Tuple

from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.MARKOV.regime_filter import MS_PER_DAY
from MarioGridBot.CORE.models import Candle, MarkovSignalEvent, SideType

_LOG = UnifiedLogger("DailySignalCatchup")


def has_cycle_opened_since(recorded_cycle_ids: Sequence[str], symbol: str, side: SideType, since_ts_ms: int) -> bool:
    """Проверяет по recorded_cycle_ids (`SYM_SIDE_<opened_ts_ms>`), открывался ли уже цикл после since_ts_ms."""
    prefix = f"{symbol.upper().strip()}_{side}_"
    for cid in recorded_cycle_ids:
        s = str(cid)
        if not s.startswith(prefix):
            continue
        tail = s[len(prefix) :]
        try:
            opened_ms = int(tail)
        except ValueError:
            continue
        if opened_ms >= int(since_ts_ms):
            return True
    return False


def is_same_day_signal_still_valid(
    sig: MarkovSignalEvent,
    candles_after: Sequence[Candle],
    current_price: Optional[float],
    sl_atr_mult: float,
    tp_atr_mult: float,
    max_adverse_sl_fraction: float = 0.85,
) -> Tuple[bool, str]:
    """
    Проверяет, что дневной сигнал текущих UTC-суток ещё не просрочен по ценовому движению:
    ни последующие закрытые свечи, ни текущая цена не пробили начальный 5*ATR стоп или крайний Edge TP,
    а текущая цена не откатила слишком близко к SL.
    """
    atr = float(sig.entry_atr or 0.0)
    if atr <= 0.0 or sig.ref_price <= 0.0:
        return True, "NO_ATR_BOUND"

    sl_dist = float(sl_atr_mult) * atr
    tp_dist = float(tp_atr_mult) * atr
    if sl_dist <= 0.0:
        return True, "NO_SL_BOUND"

    for c in candles_after:
        if c.open_ts_ms < sig.signal_ts_ms:
            continue
        if sig.side == "LONG":
            if c.low <= (sig.ref_price - sl_dist):
                return False, f"SL_BREACHED_AFTER_SIGNAL(low={c.low:.6g})"
            if tp_dist > 0.0 and c.high >= (sig.ref_price + tp_dist):
                return False, f"TP_REACHED_AFTER_SIGNAL(high={c.high:.6g})"
        else:
            if c.high >= (sig.ref_price + sl_dist):
                return False, f"SL_BREACHED_AFTER_SIGNAL(high={c.high:.6g})"
            if tp_dist > 0.0 and c.low <= (sig.ref_price - tp_dist):
                return False, f"TP_REACHED_AFTER_SIGNAL(low={c.low:.6g})"

    px = float(current_price) if (current_price is not None and current_price > 0.0) else sig.ref_price
    adverse = (sig.ref_price - px) if sig.side == "LONG" else (px - sig.ref_price)
    favorable = -adverse
    if adverse >= (sl_dist * max_adverse_sl_fraction):
        return False, f"ADVERSE_DRIFT_NEAR_SL(px={px:.6g}, ref={sig.ref_price:.6g})"
    if tp_dist > 0.0 and favorable >= tp_dist:
        return False, f"ALREADY_BEYOND_TP(px={px:.6g}, ref={sig.ref_price:.6g})"
    return True, "OK"


async def replay_today_signals_for_slot(slot: Any, now_ms: Optional[int] = None) -> int:
    """Выполняет безопасную догонку неиспользованных сигналов текущих UTC-суток (после старта/паузы)."""
    if not slot.fsm.trading_enabled:
        return 0
    ts_now = int(now_ms if now_ms is not None else time.time() * 1000)
    today_idx = (ts_now - 1) // MS_PER_DAY
    recorded_ids = list(slot.analytics.state.get("recorded_cycle_ids", []))
    sl_mult = float(slot.passport.grid.sl_atr_mult)
    tp_mult = float(slot.passport.grid.tp_atr_mult)

    candidates: List[MarkovSignalEvent] = []
    for sym in slot.passport.symbols:
        sig = slot.markov_engine.get_last_daily_signal(sym)
        if sig is None:
            continue
        if ((sig.signal_ts_ms - 1) // MS_PER_DAY) != today_idx:
            continue
        if not slot.fsm.states[sym][sig.side].can_accept_entry():
            continue
        if has_cycle_opened_since(recorded_ids, sym, sig.side, sig.signal_ts_ms):
            continue
        recent = slot.aggregator.get_recent_candles(sym)
        cur_px = slot.fsm.last_prices.get(sym)
        ok, reason = is_same_day_signal_still_valid(sig, recent, cur_px, sl_mult, tp_mult)
        if not ok:
            _LOG.info(f"[{slot.passport.slot_id}][{sym}][{sig.side}] SKIP_REPLAY: {reason}")
            continue
        candidates.append(sig)

    if not candidates:
        return 0
    candidates.sort(key=lambda s: abs(s.net_score_ratio), reverse=True)
    opened = 0
    for sig in candidates:
        recent = slot.aggregator.get_recent_candles(sig.symbol)
        if await slot.fsm.handle_markov_signal(sig, recent):
            opened += 1
            _LOG.info(
                f"[{slot.passport.slot_id}][{sig.symbol}][{sig.side}] REPLAY_OPENED "
                f"(signal_edge={sig.net_score_ratio:+.3f}, px={slot.fsm.last_prices.get(sig.symbol, sig.ref_price):.6g})"
            )
    return opened


async def replay_today_signals_for_slots(slots: Sequence[Any], is_paused: bool, enabled: bool) -> int:
    """Прогоняет безопасную догонку сигналов текущих UTC-суток для всех активных слотов."""
    if is_paused or not enabled:
        return 0
    total = 0
    for slot in slots:
        total += await replay_today_signals_for_slot(slot)
    return total


def build_slot_scan_telemetry(slot: Any) -> Tuple[Optional[int], Optional[str]]:
    """Возвращает (last_candle_ts_ms, last_scan_summary) для StatusSnapshot."""
    last_c_ms: Optional[int] = None
    for sym in slot.passport.symbols:
        c_ts = slot.aggregator.get_last_close_ts_ms(sym)
        if c_ts is not None and (last_c_ms is None or c_ts > last_c_ms):
            last_c_ms = int(c_ts)
    return last_c_ms, slot.markov_engine.format_scan_summary()
