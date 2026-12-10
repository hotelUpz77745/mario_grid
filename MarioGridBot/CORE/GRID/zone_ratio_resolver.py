# Path: MarioGridBot/CORE/GRID/zone_ratio_resolver.py
# Role: Полиморфные стратегии расчёта доли разгрузочной/закупочной зон сетки (static, markov_strength, local_extremes, vpvr_profile, hybrid)

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Tuple

from MarioGridBot.CORE.config_loader import ZoneRatioConfig
from MarioGridBot.CORE.models import Candle, MarkovSignalEvent, SideType


@dataclass(frozen=True, slots=True)
class ZoneRatioResult:
    """Результат вычисления доли разгрузочной зоны сетки (доля от 1, например 0.60 = 60% разгрузка / 40% закупка)."""

    unload_zone_ratio: float
    mode: str
    diagnostics: Dict[str, Any] = field(default_factory=dict)


def _clamp(val: float, lo: float, hi: float) -> float:
    return max(float(lo), min(float(hi), float(val)))


def _lerp_ratio(score_0_1: float, min_ratio: float, max_ratio: float) -> float:
    s = _clamp(score_0_1, 0.0, 1.0)
    return float(min_ratio) + s * (float(max_ratio) - float(min_ratio))


def compute_ohlcv_vpvr(
    candles: Sequence[Candle],
    num_bins: int,
    value_area_ratio: float,
) -> Optional[Dict[str, float]]:
    """
    Вычисляет профиль видимого объёма (PVVR / VPVR) по окну OHLCV свечей:
    - равномерно распределяет объём каждой свечи по ценовым корзинам, пересекающимся с [low, high];
    - определяет POC (Point of Control), VAH (Value Area High) и VAL (Value Area Low).
    """
    if not candles or num_bins < 3:
        return None
    lows = [c.low for c in candles if c.low > 0.0]
    highs = [c.high for c in candles if c.high > 0.0]
    if not lows or not highs:
        return None
    range_low = min(lows)
    range_high = max(highs)
    span = range_high - range_low
    if span <= 1e-12:
        return None

    bins = int(num_bins)
    bin_width = span / float(bins)
    volumes = [0.0] * bins

    for c in candles:
        vol = max(0.0, float(c.volume))
        if vol <= 0.0:
            continue
        c_lo = max(range_low, c.low)
        c_hi = min(range_high, c.high)
        if c_hi <= c_lo + 1e-12:
            idx = min(bins - 1, max(0, int((c.close - range_low) / bin_width)))
            volumes[idx] += vol
            continue
        i_start = min(bins - 1, max(0, int((c_lo - range_low) / bin_width)))
        i_end = min(bins - 1, max(0, int((c_hi - range_low) / bin_width)))
        c_span = c_hi - c_lo
        for bi in range(i_start, i_end + 1):
            b_lo = range_low + bi * bin_width
            b_hi = b_lo + bin_width
            overlap = max(0.0, min(c_hi, b_hi) - max(c_lo, b_lo))
            if overlap > 0.0:
                volumes[bi] += vol * (overlap / c_span)

    total_vol = sum(volumes)
    if total_vol <= 0.0:
        return None

    poc_idx = max(range(bins), key=lambda i: volumes[i])
    poc_price = range_low + (poc_idx + 0.5) * bin_width

    target_vol = total_vol * _clamp(value_area_ratio, 0.1, 0.99)
    acc_vol = volumes[poc_idx]
    lo_idx = poc_idx
    hi_idx = poc_idx
    while acc_vol < target_vol and (lo_idx > 0 or hi_idx < bins - 1):
        left_v = volumes[lo_idx - 1] if lo_idx > 0 else -1.0
        right_v = volumes[hi_idx + 1] if hi_idx < bins - 1 else -1.0
        if right_v >= left_v and hi_idx < bins - 1:
            hi_idx += 1
            acc_vol += volumes[hi_idx]
        elif lo_idx > 0:
            lo_idx -= 1
            acc_vol += volumes[lo_idx]
        else:
            break

    val_price = range_low + lo_idx * bin_width
    vah_price = range_low + (hi_idx + 1) * bin_width
    return {
        "range_low": range_low,
        "range_high": range_high,
        "poc": poc_price,
        "val": val_price,
        "vah": vah_price,
    }


class BaseZoneRatioResolver(ABC):
    """Единый интерфейс определения соотношения верхней (разгрузочной) и нижней (закупочной) зон сетки."""

    def __init__(self, cfg: ZoneRatioConfig):
        self.cfg = cfg

    @abstractmethod
    def resolve(
        self,
        side: SideType,
        entry_price: float,
        signal: MarkovSignalEvent,
        recent_candles: Sequence[Candle],
    ) -> ZoneRatioResult:
        raise NotImplementedError


class StaticZoneRatioResolver(BaseZoneRatioResolver):
    def resolve(
        self,
        side: SideType,
        entry_price: float,
        signal: MarkovSignalEvent,
        recent_candles: Sequence[Candle],
    ) -> ZoneRatioResult:
        ratio = _clamp(
            self.cfg.static_unload_zone_ratio,
            self.cfg.min_unload_zone_ratio,
            self.cfg.max_unload_zone_ratio,
        )
        return ZoneRatioResult(unload_zone_ratio=ratio, mode="static", diagnostics={"static_ratio": ratio})


class MarkovStrengthZoneRatioResolver(BaseZoneRatioResolver):
    """Чем сильнее и устойчивее тренд Маркова (|net_score| * persistence), тем больше зона разгрузки по тренду."""

    def resolve(
        self,
        side: SideType,
        entry_price: float,
        signal: MarkovSignalEvent,
        recent_candles: Sequence[Candle],
    ) -> ZoneRatioResult:
        raw_strength = abs(signal.net_score_ratio) * signal.persistence_ratio * self.cfg.markov_strength_scale
        score = _clamp(raw_strength, 0.0, 1.0)
        ratio = _lerp_ratio(score, self.cfg.min_unload_zone_ratio, self.cfg.max_unload_zone_ratio)
        return ZoneRatioResult(
            unload_zone_ratio=ratio,
            mode="markov_strength",
            diagnostics={"markov_score": round(score, 4), "raw_strength": round(raw_strength, 4)},
        )


class LocalExtremesZoneRatioResolver(BaseZoneRatioResolver):
    """
    Учитывает близость цены к локальным High/Low за extremes_lookback_candles:
    - для LONG вблизи локального Low -> запас хода вверх большой -> расширяем зону разгрузки;
    - для LONG вблизи локального High -> риск отката -> расширяем закупочную подушку (зеркально для SHORT).
    """

    def resolve(
        self,
        side: SideType,
        entry_price: float,
        signal: MarkovSignalEvent,
        recent_candles: Sequence[Candle],
    ) -> ZoneRatioResult:
        window = list(recent_candles)[-self.cfg.extremes_lookback_candles :]
        if len(window) < 2:
            fb = _clamp(
                self.cfg.static_unload_zone_ratio,
                self.cfg.min_unload_zone_ratio,
                self.cfg.max_unload_zone_ratio,
            )
            return ZoneRatioResult(fb, "local_extremes", {"fallback": True})

        lo = min(c.low for c in window)
        hi = max(c.high for c in window)
        span = hi - lo
        if span <= 1e-12:
            fb = _clamp(
                self.cfg.static_unload_zone_ratio,
                self.cfg.min_unload_zone_ratio,
                self.cfg.max_unload_zone_ratio,
            )
            return ZoneRatioResult(fb, "local_extremes", {"fallback": True, "flat_range": True})

        pos_in_range = _clamp((entry_price - lo) / span, 0.0, 1.0)
        room_score = (1.0 - pos_in_range) if side == "LONG" else pos_in_range
        ratio = _lerp_ratio(room_score, self.cfg.min_unload_zone_ratio, self.cfg.max_unload_zone_ratio)
        return ZoneRatioResult(
            unload_zone_ratio=ratio,
            mode="local_extremes",
            diagnostics={
                "local_low": lo,
                "local_high": hi,
                "pos_in_range": round(pos_in_range, 4),
                "room_score": round(room_score, 4),
            },
        )


class VpvrZoneRatioResolver(BaseZoneRatioResolver):
    """
    Определяет пропорцию зон по видимому профилю объёма (PVVR / VPVR):
    - для LONG: вход ниже VAL (дисконт к Value Area) -> максимум разгрузки вверх; вход выше VAH -> шире закупка снизу;
    - для SHORT: зеркально (выше VAH -> максимум разгрузки вниз; ниже VAL -> шире закупка сверху).
    """

    def resolve(
        self,
        side: SideType,
        entry_price: float,
        signal: MarkovSignalEvent,
        recent_candles: Sequence[Candle],
    ) -> ZoneRatioResult:
        window = list(recent_candles)[-self.cfg.vpvr_lookback_candles :]
        profile = compute_ohlcv_vpvr(window, self.cfg.vpvr_bins, self.cfg.vpvr_value_area_ratio)
        if profile is None:
            fb = _clamp(
                self.cfg.static_unload_zone_ratio,
                self.cfg.min_unload_zone_ratio,
                self.cfg.max_unload_zone_ratio,
            )
            return ZoneRatioResult(fb, "vpvr_profile", {"fallback": True})

        val_p = profile["val"]
        vah_p = profile["vah"]
        r_lo = profile["range_low"]
        r_hi = profile["range_high"]
        va_span = max(1e-12, vah_p - val_p)

        if side == "LONG":
            if entry_price <= val_p:
                score = 1.0
            elif entry_price <= vah_p:
                frac = (entry_price - val_p) / va_span
                score = 0.90 - 0.65 * frac
            else:
                above_span = max(1e-12, r_hi - vah_p)
                over = _clamp((entry_price - vah_p) / above_span, 0.0, 1.0)
                score = 0.25 * (1.0 - over)
        else:
            if entry_price >= vah_p:
                score = 1.0
            elif entry_price >= val_p:
                frac = (vah_p - entry_price) / va_span
                score = 0.90 - 0.65 * frac
            else:
                below_span = max(1e-12, val_p - r_lo)
                under = _clamp((val_p - entry_price) / below_span, 0.0, 1.0)
                score = 0.25 * (1.0 - under)

        ratio = _lerp_ratio(score, self.cfg.min_unload_zone_ratio, self.cfg.max_unload_zone_ratio)
        return ZoneRatioResult(
            unload_zone_ratio=ratio,
            mode="vpvr_profile",
            diagnostics={
                "poc": round(profile["poc"], 6),
                "val": round(val_p, 6),
                "vah": round(vah_p, 6),
                "vpvr_score": round(score, 4),
            },
        )


class HybridZoneRatioResolver(BaseZoneRatioResolver):
    """Взвешенная комбинация силы тренда Маркова + VPVR профиля объёма + локальных экстремумов."""

    def __init__(self, cfg: ZoneRatioConfig):
        super().__init__(cfg)
        self._markov = MarkovStrengthZoneRatioResolver(cfg)
        self._vpvr = VpvrZoneRatioResolver(cfg)
        self._extremes = LocalExtremesZoneRatioResolver(cfg)

    def resolve(
        self,
        side: SideType,
        entry_price: float,
        signal: MarkovSignalEvent,
        recent_candles: Sequence[Candle],
    ) -> ZoneRatioResult:
        r_m = self._markov.resolve(side, entry_price, signal, recent_candles)
        r_v = self._vpvr.resolve(side, entry_price, signal, recent_candles)
        r_e = self._extremes.resolve(side, entry_price, signal, recent_candles)

        wm = max(0.0, self.cfg.hybrid_markov_weight_ratio)
        wv = max(0.0, self.cfg.hybrid_vpvr_weight_ratio)
        we = max(0.0, self.cfg.hybrid_extremes_weight_ratio)
        w_sum = wm + wv + we
        if w_sum <= 0.0:
            blended = self.cfg.static_unload_zone_ratio
        else:
            blended = (
                wm * r_m.unload_zone_ratio + wv * r_v.unload_zone_ratio + we * r_e.unload_zone_ratio
            ) / w_sum

        clamped = _clamp(blended, self.cfg.min_unload_zone_ratio, self.cfg.max_unload_zone_ratio)
        return ZoneRatioResult(
            unload_zone_ratio=clamped,
            mode="hybrid",
            diagnostics={
                "markov_ratio": round(r_m.unload_zone_ratio, 4),
                "vpvr_ratio": round(r_v.unload_zone_ratio, 4),
                "extremes_ratio": round(r_e.unload_zone_ratio, 4),
                "vpvr_detail": r_v.diagnostics,
            },
        )


class ZoneRatioResolverFactory:
    """Фабрика выбора стратегии расчёта пропорции зон по строковому ключу паспорта."""

    _REGISTRY: Dict[str, type[BaseZoneRatioResolver]] = {
        "static": StaticZoneRatioResolver,
        "markov_strength": MarkovStrengthZoneRatioResolver,
        "local_extremes": LocalExtremesZoneRatioResolver,
        "vpvr_profile": VpvrZoneRatioResolver,
        "hybrid": HybridZoneRatioResolver,
    }

    @classmethod
    def create(cls, cfg: ZoneRatioConfig) -> BaseZoneRatioResolver:
        if cfg.mode not in cls._REGISTRY:
            raise ValueError(f"Unknown zone_ratio.mode: '{cfg.mode}'")
        return cls._REGISTRY[cfg.mode](cfg)
