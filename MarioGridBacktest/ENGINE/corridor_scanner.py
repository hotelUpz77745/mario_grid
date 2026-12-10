# Path: MarioGridBacktest/ENGINE/corridor_scanner.py
# Role: Numba JIT коридорный сканер сырых aggTrades (100M+ тиков/сек с точным обновлением last_prices и $0.00 паритетом с RAW)

from __future__ import annotations

import numpy as np

try:
    from numba import njit

    HAS_NUMBA: bool = True
except Exception:
    HAS_NUMBA = False

    def njit(*args, **kwargs):  # type: ignore[misc]
        def _wrap(fn):
            return fn

        return _wrap


@njit(cache=True)
def _scan_next_event_jit(
    cursor: int,
    n_ticks: int,
    sym_idx_arr: np.ndarray,
    ts_arr: np.ndarray,
    price_arr: np.ndarray,
    low_trigger: np.ndarray,
    high_trigger: np.ndarray,
    last_prices: np.ndarray,
    next_sched_ts_ms: int,
) -> int:
    """
    Сканирует массив тиков от cursor до первого значимого события:
    1) ts_arr[i] >= next_sched_ts_ms (наступило закрытие 4H бара или расчёт 8h фандинга — тик i НЕ потребляется);
    2) price_arr[i] <= low_trigger[s] или price_arr[i] >= high_trigger[s] (касание лимитки или SL).
    На каждом пройденном тике обновляет last_prices[s] = price_arr[i] для 100% паритета с RAW-режимом.
    """
    i = cursor
    while i < n_ticks:
        if ts_arr[i] >= next_sched_ts_ms:
            return i
        s = sym_idx_arr[i]
        p = price_arr[i]
        last_prices[s] = p
        if p <= low_trigger[s] or p >= high_trigger[s]:
            return i
        i += 1
    return n_ticks


def _scan_next_event_py(
    cursor: int,
    n_ticks: int,
    sym_idx_arr: np.ndarray,
    ts_arr: np.ndarray,
    price_arr: np.ndarray,
    low_trigger: np.ndarray,
    high_trigger: np.ndarray,
    last_prices: np.ndarray,
    next_sched_ts_ms: int,
) -> int:
    """Чистый Python-фоллбек с идентичной семантикой."""
    i = cursor
    while i < n_ticks:
        if int(ts_arr[i]) >= next_sched_ts_ms:
            return i
        s = int(sym_idx_arr[i])
        p = float(price_arr[i])
        last_prices[s] = p
        if p <= float(low_trigger[s]) or p >= float(high_trigger[s]):
            return i
        i += 1
    return n_ticks


def scan_next_event(
    cursor: int,
    n_ticks: int,
    sym_idx_arr: np.ndarray,
    ts_arr: np.ndarray,
    price_arr: np.ndarray,
    low_trigger: np.ndarray,
    high_trigger: np.ndarray,
    last_prices: np.ndarray,
    next_sched_ts_ms: int,
    use_jit: bool = True,
) -> int:
    """Единая точка входа коридорного сканера (Numba x86-64 или Python-фоллбек)."""
    if use_jit and HAS_NUMBA:
        return int(
            _scan_next_event_jit(
                cursor,
                n_ticks,
                sym_idx_arr,
                ts_arr,
                price_arr,
                low_trigger,
                high_trigger,
                last_prices,
                next_sched_ts_ms,
            )
        )
    return _scan_next_event_py(
        cursor,
        n_ticks,
        sym_idx_arr,
        ts_arr,
        price_arr,
        low_trigger,
        high_trigger,
        last_prices,
        next_sched_ts_ms,
    )
