# Path: MarioGridBot/CORE/MARKOV/indicators.py
# Role: Инкрементальные индикаторы O(1) с полным паритетом с Mario (EMA, Wilder ATR, Wilder ADX, ER Кауфмана, ATR% vol-скейлинг)

from __future__ import annotations

from collections import deque
from typing import Deque, Optional

from MarioGridBot.CORE.models import Candle


class IncrementalEMA:
    """Инкрементальная EMA O(1) с SMA-инициализацией первых `period` значений (паритет с Mario)."""

    def __init__(self, period: int):
        if period < 1:
            raise ValueError("EMA period must be >= 1")
        self.period: int = int(period)
        self._alpha: float = 2.0 / float(self.period + 1)
        self._one_minus: float = 1.0 - self._alpha
        self._seed: list[float] = []
        self.value: Optional[float] = None

    def update(self, price: float) -> Optional[float]:
        px = float(price)
        if self.value is not None:
            self.value = (px * self._alpha) + (self.value * self._one_minus)
            return self.value
        self._seed.append(px)
        if len(self._seed) == self.period:
            self.value = sum(self._seed) / float(self.period)
            self._seed.clear()
        return self.value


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


class IncrementalADX:
    """Инкрементальный индекс направленного движения Уайлдера (ADX) O(1) на свече (паритет с Mario)."""

    def __init__(self, period: int = 14):
        if period < 2:
            raise ValueError("ADX period must be >= 2")
        self.period: int = int(period)
        self._prev: Optional[Candle] = None
        self._tr_sum: float = 0.0
        self._pdm_sum: float = 0.0
        self._ndm_sum: float = 0.0
        self._count: int = 0
        self._dx_seed: list[float] = []
        self.value: Optional[float] = None

    def update(self, candle: Candle) -> Optional[float]:
        if self._prev is None:
            self._prev = candle
            return None
        tr = max(
            candle.high - candle.low,
            abs(candle.high - self._prev.close),
            abs(candle.low - self._prev.close),
        )
        up_move = candle.high - self._prev.high
        down_move = self._prev.low - candle.low
        pdm = up_move if (up_move > down_move and up_move > 0.0) else 0.0
        ndm = down_move if (down_move > up_move and down_move > 0.0) else 0.0
        self._prev = candle

        if self._count < self.period:
            self._tr_sum += tr
            self._pdm_sum += pdm
            self._ndm_sum += ndm
            self._count += 1
            if self._count < self.period:
                return None
        else:
            p = float(self.period)
            self._tr_sum = self._tr_sum - (self._tr_sum / p) + tr
            self._pdm_sum = self._pdm_sum - (self._pdm_sum / p) + pdm
            self._ndm_sum = self._ndm_sum - (self._ndm_sum / p) + ndm

        if self._tr_sum <= 0.0:
            dx = 0.0
        else:
            pdi = 100.0 * self._pdm_sum / self._tr_sum
            ndi = 100.0 * self._ndm_sum / self._tr_sum
            denom = pdi + ndi
            dx = (100.0 * abs(pdi - ndi) / denom) if denom > 0.0 else 0.0

        if self.value is None:
            self._dx_seed.append(dx)
            if len(self._dx_seed) == self.period:
                self.value = sum(self._dx_seed) / float(self.period)
                self._dx_seed.clear()
        else:
            self.value = ((self.value * float(self.period - 1)) + dx) / float(self.period)
        return self.value


class RollingEfficiencyRatio:
    """Коэффициент эффективности Кауфмана (ER = чистый ход / сумма шума за `period` баров)."""

    def __init__(self, period: int = 18):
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


def calc_atr_volatility_multiplier(
    atr: Optional[float],
    close: float,
    target_atr_pct_ratio: Optional[float],
    min_mult: float,
    max_mult: float,
) -> float:
    """Обратно пропорциональный сайзинг по ATR%: target / (ATR / Close) с клампом [min_mult, max_mult] (паритет с Mario)."""
    if target_atr_pct_ratio is None or atr is None or atr <= 0.0 or close <= 0.0:
        return 1.0
    atr_pct = atr / close
    if atr_pct <= 0.0:
        return 1.0
    return max(min_mult, min(max_mult, target_atr_pct_ratio / atr_pct))
