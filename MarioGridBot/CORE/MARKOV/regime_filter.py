# Path: MarioGridBot/CORE/MARKOV/regime_filter.py
# Role: 3x3 цепь Маркова (Bull/Sideways/Bear) без look-ahead с фиксированными и адаптивными порогами (GMM/Quantile)

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

from MarioGridBot.CORE.MARKOV.thresholds import AdaptiveThresholdFinder
from MarioGridBot.CORE.models import Candle, SideType


STATE_BULL = 0
STATE_SIDEWAYS = 1
STATE_BEAR = 2
STATE_NAMES: Tuple[str, str, str] = ("BULL", "SIDEWAYS", "BEAR")
MS_PER_DAY = 86_400_000


@dataclass(frozen=True, slots=True)
class MarkovStateEstimate:
    """Результат оценки состояния 3x3 цепи Маркова (без привязки к сайзингу)."""

    current_state: str
    net_score_ratio: float
    persistence_ratio: float
    p_bull_ratio: float
    p_bear_ratio: float


def matmul_3x3(a: List[List[float]], b: List[List[float]]) -> List[List[float]]:
    out = [[0.0, 0.0, 0.0] for _ in range(3)]
    for i in range(3):
        for j in range(3):
            out[i][j] = a[i][0] * b[0][j] + a[i][1] * b[1][j] + a[i][2] * b[2][j]
    return out


def matpow_3x3(mat: List[List[float]], power: int) -> List[List[float]]:
    result = [[1.0, 0.0, 0.0], [0.0, 1.0, 0.0], [0.0, 0.0, 1.0]]
    base = [row[:] for row in mat]
    exp = max(1, int(power))
    while exp > 0:
        if exp & 1:
            result = matmul_3x3(result, base)
        exp >>= 1
        if exp > 0:
            base = matmul_3x3(base, base)
    return result


class FixedMarkovChain:
    """Фиксированная 3x3 цепь Маркова (пороги bull/bear из паспорта; канонический паритет с Mario)."""

    def __init__(
        self,
        return_lookback_days: int,
        bull_threshold_ratio: float,
        bear_threshold_ratio: float,
        transition_window_days: Optional[int],
        min_history_states: int,
        forecast_horizon_days: int,
        laplace_alpha: float,
    ):
        self.return_lookback_days = int(return_lookback_days)
        self.bull_threshold_ratio = float(bull_threshold_ratio)
        self.bear_threshold_ratio = float(bear_threshold_ratio)
        self.transition_window_days = transition_window_days
        self.min_history_states = int(min_history_states)
        self.forecast_horizon_days = int(forecast_horizon_days)
        self.laplace_alpha = float(laplace_alpha)

        self._cur_day_idx: Dict[str, int] = {}
        self._cur_day_close: Dict[str, float] = {}
        self._daily_closes: Dict[str, List[float]] = {}
        self._daily_states: Dict[str, List[int]] = {}
        self._inc_counts: Dict[str, List[List[float]]] = {}
        self._cached_p_mat: Dict[str, Tuple[int, List[List[float]]]] = {}

    def update(self, symbol: str, candle: Candle) -> None:
        day_idx = (candle.close_ts_ms - 1) // MS_PER_DAY
        prev_day = self._cur_day_idx.get(symbol)
        if prev_day is None:
            self._cur_day_idx[symbol] = day_idx
            self._cur_day_close[symbol] = candle.close
            self._daily_closes[symbol] = []
            self._daily_states[symbol] = []
            return
        if day_idx > prev_day:
            self._commit_completed_day(symbol, self._cur_day_close[symbol])
            self._cur_day_idx[symbol] = day_idx
        self._cur_day_close[symbol] = candle.close

    def _commit_completed_day(self, symbol: str, close_px: float) -> None:
        closes = self._daily_closes[symbol]
        closes.append(close_px)
        if len(closes) <= self.return_lookback_days:
            return
        prev_px = closes[-1 - self.return_lookback_days]
        if prev_px <= 0.0:
            return
        ret_ratio = (close_px - prev_px) / prev_px

        if ret_ratio >= self.bull_threshold_ratio:
            state = STATE_BULL
        elif ret_ratio <= -self.bear_threshold_ratio:
            state = STATE_BEAR
        else:
            state = STATE_SIDEWAYS

        st_list = self._daily_states[symbol]
        if self.transition_window_days is None and st_list:
            counts = self._inc_counts.get(symbol)
            if counts is None:
                a = self.laplace_alpha
                counts = [[a, a, a] for _ in range(3)]
                self._inc_counts[symbol] = counts
            counts[st_list[-1]][state] += 1.0
        st_list.append(state)

    def _build_transition_matrix(self, symbol: str, states: List[int]) -> List[List[float]]:
        n = len(states)
        cached = self._cached_p_mat.get(symbol)
        if cached is not None and cached[0] == n:
            return cached[1]
        win = self.transition_window_days
        if win is None and symbol in self._inc_counts:
            counts = self._inc_counts[symbol]
        else:
            a = self.laplace_alpha
            counts = [[a, a, a] for _ in range(3)]
            seq = states[-win:] if (win is not None and n > win) else states
            for i in range(len(seq) - 1):
                counts[seq[i]][seq[i + 1]] += 1.0
        probs = [[c / sum(row) for c in row] for row in counts]
        self._cached_p_mat[symbol] = (n, probs)
        return probs

    def evaluate(self, symbol: str) -> MarkovStateEstimate:
        states = self._daily_states.get(symbol, [])
        if len(states) < self.min_history_states:
            return MarkovStateEstimate("WARMING", 0.0, 0.0, 0.0, 0.0)
        cur_s = states[-1]
        p_mat = self._build_transition_matrix(symbol, states)
        p_k = matpow_3x3(p_mat, self.forecast_horizon_days)
        p_bull = p_k[cur_s][STATE_BULL]
        p_bear = p_k[cur_s][STATE_BEAR]
        return MarkovStateEstimate(
            current_state=STATE_NAMES[cur_s],
            net_score_ratio=p_bull - p_bear,
            persistence_ratio=p_mat[cur_s][cur_s],
            p_bull_ratio=p_bull,
            p_bear_ratio=p_bear,
        )

    def allows_side_gate(
        self,
        symbol: str,
        side: SideType,
        block_long_in_bear: bool,
        block_short_in_bull: bool,
    ) -> bool:
        est = self.evaluate(symbol)
        if est.current_state == "WARMING":
            return True
        if side == "LONG" and block_long_in_bear and est.current_state == "BEAR":
            return False
        if side == "SHORT" and block_short_in_bull and est.current_state == "BULL":
            return False
        return True


class AdaptiveMarkovChain:
    """Адаптивная walk-forward 3x3 цепь Маркова с перекалибровкой порогов (GMM 3-state / Quantile)."""

    def __init__(
        self,
        return_lookback_days: int,
        forecast_horizon_days: int,
        transition_window_days: Optional[int],
        min_history_states: int,
        laplace_alpha: float,
        threshold_mode: str,
        calibration_window_days: int,
        recalibrate_interval_days: int,
    ):
        self.return_lookback_days = int(return_lookback_days)
        self.forecast_horizon_days = int(forecast_horizon_days)
        self.transition_window_days = transition_window_days
        self.min_history_states = int(min_history_states)
        self.laplace_alpha = float(laplace_alpha)
        self.threshold_mode = str(threshold_mode)
        self.calibration_window_days = int(calibration_window_days)
        self.recalibrate_interval_days = max(1, int(recalibrate_interval_days))

        self._cur_day: Dict[str, int] = {}
        self._cur_close: Dict[str, float] = {}
        self._closes: Dict[str, List[float]] = {}
        self._returns: Dict[str, List[float]] = {}
        self._cached_thresh: Dict[str, Tuple[float, float]] = {}
        self._cached_eval: Dict[str, Tuple[int, float, float, MarkovStateEstimate]] = {}

    def update(self, symbol: str, candle: Candle) -> None:
        day_idx = (candle.close_ts_ms - 1) // MS_PER_DAY
        prev_day = self._cur_day.get(symbol)
        if prev_day is None:
            self._cur_day[symbol] = day_idx
            self._cur_close[symbol] = candle.close
            self._closes[symbol] = []
            self._returns[symbol] = []
            return
        if day_idx > prev_day:
            self._commit_day(symbol, self._cur_close[symbol])
            self._cur_day[symbol] = day_idx
        self._cur_close[symbol] = candle.close

    def _commit_day(self, symbol: str, close_px: float) -> None:
        closes = self._closes[symbol]
        closes.append(close_px)
        if len(closes) <= self.return_lookback_days:
            return
        prev_px = closes[-1 - self.return_lookback_days]
        if prev_px <= 0.0:
            return
        rets = self._returns[symbol]
        rets.append((close_px - prev_px) / prev_px)

        if symbol not in self._cached_thresh or (len(rets) % self.recalibrate_interval_days == 0):
            tail = rets[-self.calibration_window_days :]
            if self.threshold_mode == "gmm_3state":
                self._cached_thresh[symbol] = AdaptiveThresholdFinder.find_gmm_thresholds(tail)
            else:
                self._cached_thresh[symbol] = AdaptiveThresholdFinder.find_quantile_thresholds(tail)

    def get_diagnostics(self, symbol: str) -> Tuple[Optional[float], Optional[Tuple[float, float]]]:
        rets = self._returns.get(symbol, [])
        last_ret_pct = (rets[-1] * 100.0) if rets else None
        return last_ret_pct, self._cached_thresh.get(symbol)

    def evaluate(self, symbol: str) -> MarkovStateEstimate:
        rets = self._returns.get(symbol, [])
        n = len(rets)
        if n < self.min_history_states:
            return MarkovStateEstimate("WARMING", 0.0, 0.0, 0.0, 0.0)

        bull_t, bear_t = self._cached_thresh.get(symbol, (0.05, 0.05))
        hit = self._cached_eval.get(symbol)
        if hit is not None and hit[0] == n and hit[1] == bull_t and hit[2] == bear_t:
            return hit[3]

        seq_rets = (
            rets[-self.transition_window_days :]
            if (self.transition_window_days and n > self.transition_window_days)
            else rets
        )
        states = [STATE_BULL if r >= bull_t else (STATE_BEAR if r <= -bear_t else STATE_SIDEWAYS) for r in seq_rets]

        counts = [[self.laplace_alpha] * 3 for _ in range(3)]
        for i in range(len(states) - 1):
            counts[states[i]][states[i + 1]] += 1.0
        p_mat = [[c / sum(row) for c in row] for row in counts]
        p_k = matpow_3x3(p_mat, self.forecast_horizon_days)
        cur_s = states[-1]
        p_bull = p_k[cur_s][STATE_BULL]
        p_bear = p_k[cur_s][STATE_BEAR]
        est = MarkovStateEstimate(
            current_state=STATE_NAMES[cur_s],
            net_score_ratio=p_bull - p_bear,
            persistence_ratio=p_mat[cur_s][cur_s],
            p_bull_ratio=p_bull,
            p_bear_ratio=p_bear,
        )
        self._cached_eval[symbol] = (n, bull_t, bear_t, est)
        return est
