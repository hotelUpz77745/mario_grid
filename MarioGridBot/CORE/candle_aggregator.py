# Path: MarioGridBot/CORE/candle_aggregator.py
# Role: Детерминированный UTC-агрегатор тиков/свечей в рабочий таймфрейм (4H) + кольцевая история закрытых баров для VPVR и экстремумов

from __future__ import annotations

from collections import deque
from typing import Deque, Dict, List, Optional

from MarioGridBot.CORE.models import Candle


_TF_SECONDS_MAP: Dict[str, int] = {
    "1m": 60,
    "5m": 300,
    "15m": 900,
    "30m": 1800,
    "1h": 3600,
    "4h": 14400,
    "1d": 86400,
}


def timeframe_to_ms(timeframe: str) -> int:
    tf = timeframe.lower().strip()
    if tf not in _TF_SECONDS_MAP:
        raise ValueError(f"Unsupported timeframe '{timeframe}'. Supported: {list(_TF_SECONDS_MAP.keys())}")
    return _TF_SECONDS_MAP[tf] * 1000


class _ActiveBucket:
    __slots__ = ("open_ts_ms", "close_ts_ms", "open", "high", "low", "close", "volume")

    def __init__(self, open_ts_ms: int, close_ts_ms: int, o: float, h: float, l: float, c: float, v: float):
        self.open_ts_ms = open_ts_ms
        self.close_ts_ms = close_ts_ms
        self.open = o
        self.high = h
        self.low = l
        self.close = c
        self.volume = v


class CandleAggregator:
    """
    Собирает поток тиков в закрытые UTC-свечи целевого таймфрейма без look-ahead
    и хранит кольцевой буфер последних закрытых свечей по каждому символу (для VPVR и локальных High/Low).
    """

    def __init__(self, timeframe: str, history_maxlen: int = 300):
        self.timeframe = timeframe.lower().strip()
        self.tf_ms: int = timeframe_to_ms(self.timeframe)
        self.history_maxlen: int = max(10, int(history_maxlen))
        self._buckets: Dict[str, _ActiveBucket] = {}
        self._history: Dict[str, Deque[Candle]] = {}

    def record_closed_candle(self, candle: Candle) -> bool:
        """Сохраняет закрытую свечу в буфер; возвращает True только для нового (не дублирующегося) бара."""
        sym = candle.symbol.upper().strip()
        buf = self._history.get(sym)
        if buf is None:
            buf = deque(maxlen=self.history_maxlen)
            self._history[sym] = buf
        if buf:
            last_open = buf[-1].open_ts_ms
            if candle.open_ts_ms < last_open:
                return False
            if candle.open_ts_ms == last_open:
                buf[-1] = candle
                return False
        buf.append(candle)
        return True

    def get_last_close_ts_ms(self, symbol: str) -> Optional[int]:
        buf = self._history.get(symbol.upper().strip())
        if not buf:
            return None
        return int(buf[-1].close_ts_ms)

    def get_recent_candles(self, symbol: str, limit: Optional[int] = None) -> List[Candle]:
        buf = self._history.get(symbol.upper().strip())
        if not buf:
            return []
        if limit is None or limit >= len(buf):
            return list(buf)
        return list(buf)[-limit:]

    def flush_if_closed(self, symbol: str, current_event_ts_ms: int) -> Optional[Candle]:
        sym = symbol.upper().strip()
        bucket = self._buckets.get(sym)
        if bucket is None:
            return None
        if current_event_ts_ms >= bucket.close_ts_ms:
            closed = Candle(
                symbol=sym,
                open_ts_ms=bucket.open_ts_ms,
                close_ts_ms=bucket.close_ts_ms,
                open=bucket.open,
                high=bucket.high,
                low=bucket.low,
                close=bucket.close,
                volume=bucket.volume,
            )
            del self._buckets[sym]
            self.record_closed_candle(closed)
            return closed
        return None

    def push_tick(self, symbol: str, price: float, event_time_ms: int, qty: float = 0.0) -> Optional[Candle]:
        if price <= 0.0:
            return None
        sym = symbol.upper().strip()
        ts = int(event_time_ms)
        closed = self.flush_if_closed(sym, ts)

        bucket_open = (ts // self.tf_ms) * self.tf_ms
        bucket_close = bucket_open + self.tf_ms
        existing = self._buckets.get(sym)
        if existing is None or existing.open_ts_ms != bucket_open:
            self._buckets[sym] = _ActiveBucket(bucket_open, bucket_close, price, price, price, price, qty)
        else:
            if price > existing.high:
                existing.high = price
            if price < existing.low:
                existing.low = price
            existing.close = price
            existing.volume += qty
        return closed
