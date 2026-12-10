# Path: MarioGridBot/CORE/MARKOV/indicators.py
# Role: Инкрементальные индикаторы O(1) для модуля Маркова (Wilder ATR, коэффициент эффективности Кауфмана ER)

from __future__ import annotations

from collections import deque
from typing import Deque, Optional

from MarioGridBot.CORE.models import Candle


class IncrementalATR:
    """Инкрементальный Wilder ATR O(1) с SMA-инициализацией первых `period` True Range."""

    def __init__(self, period: int):
        if period < 1:
            raise ValueError("ATR period must be >= 1")
        self.period: int = int(period)
        self._prev_close: Optional[float] = None
        self._seed: list[float] = []
        self.value: Optional[float] = None

    def update(self, candle: Candle) -> Optional[float]:
        if self._prev_close is None:
            tr = candle.high - candle.low
        else:
            tr = max(
                candle.high - candle.low,
                abs(candle.high - self._prev_close),
                abs(candle.low - self._prev_close),
            )
        self._prev_close = candle.close

        if self.value is not None:
            self.value = ((self.value * float(self.period - 1)) + tr) / float(self.period)
            return self.value

        self._seed.append(tr)
        if len(self._seed) == self.period:
            self.value = sum(self._seed) / float(self.period)
            self._seed.clear()
        return self.value


class RollingEfficiencyRatio:
    """Коэффициент эффективности Кауфмана (ER = чистый ход / сумма шума за `period` баров)."""

    def __init__(self, period: int):
        if period < 2:
            raise ValueError("EfficiencyRatio period must be >= 2")
        self.period: int = int(period)
        self._closes: Deque[float] = deque(maxlen=self.period + 1)
        self.value: Optional[float] = None

    def update(self, close: float) -> Optional[float]:
        self._closes.append(float(close))
        if len(self._closes) <= self.period:
            return None
        arr = list(self._closes)
        net_move = abs(arr[-1] - arr[0])
        noise_path = sum(abs(arr[i] - arr[i - 1]) for i in range(1, len(arr)))
        self.value = (net_move / noise_path) if noise_path > 0.0 else 0.0
        return self.value
