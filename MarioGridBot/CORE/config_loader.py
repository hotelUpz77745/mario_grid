# Path: MarioGridBot/CORE/config_loader.py
# Role: Строгий загрузчик app.json и паспортов стратегий (только прямой доступ ['key'], конвертация _pct -> _ratio на границе)

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple


def _pct_to_ratio(raw_pct: float) -> float:
    """Явная конвертация строгого поля _pct (проценты от 100) в долю от 1 без эвристик."""
    return float(raw_pct) / 100.0


def _opt_pct_to_ratio(raw_pct: Any) -> Optional[float]:
    return None if raw_pct is None else (float(raw_pct) / 100.0)


@dataclass(frozen=True, slots=True)
class BinanceFuturesConfig:
    base_url: str
    ws_base_url: str
    recv_window_ms: int
    timeout_sec: float
    time_slack_sec: float
    api_rate_limit_sec: float
    batch_order_size: int
    kline_rate_limit_sec: float
    warmup_days: int
    taker_fee_rate: float
    maker_fee_rate: float
    min_notional_safety_ratio: float
    qty_zero_epsilon: float

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "BinanceFuturesConfig":
        return cls(
            base_url=str(raw["base_url"]).rstrip("/"),
            ws_base_url=str(raw["ws_base_url"]).rstrip("/"),
            recv_window_ms=int(raw["recv_window_ms"]),
            timeout_sec=float(raw["timeout_sec"]),
            time_slack_sec=float(raw["time_slack_sec"]),
            api_rate_limit_sec=float(raw["api_rate_limit_sec"]),
            batch_order_size=max(1, min(5, int(raw["batch_order_size"]))),
            kline_rate_limit_sec=float(raw["kline_rate_limit_sec"]),
            warmup_days=int(raw["warmup_days"]),
            taker_fee_rate=_pct_to_ratio(raw["taker_fee_pct"]),
            maker_fee_rate=_pct_to_ratio(raw["maker_fee_pct"]),
            min_notional_safety_ratio=_pct_to_ratio(raw["min_notional_safety_pct"]),
            qty_zero_epsilon=float(raw["qty_zero_epsilon"]),
        )


@dataclass(frozen=True, slots=True)
class WsPriceStreamConfig:
    chunk_size: int
    ping_sec: float
    reconnect_min_sec: float
    reconnect_max_sec: float
    throttle_ms: Optional[int]

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "WsPriceStreamConfig":
        return cls(
            chunk_size=int(raw["chunk_size"]),
            ping_sec=float(raw["ping_sec"]),
            reconnect_min_sec=float(raw["reconnect_min_sec"]),
            reconnect_max_sec=float(raw["reconnect_max_sec"]),
            throttle_ms=int(raw["throttle_ms"]) if raw["throttle_ms"] is not None else None,
        )


@dataclass(frozen=True, slots=True)
class UserDataStreamConfig:
    keepalive_interval_sec: float
    heartbeat_sec: float
    receive_timeout_sec: float
    reconnect_delay_sec: float

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "UserDataStreamConfig":
        return cls(
            keepalive_interval_sec=float(raw["keepalive_interval_sec"]),
            heartbeat_sec=float(raw["heartbeat_sec"]),
            receive_timeout_sec=float(raw["receive_timeout_sec"]),
            reconnect_delay_sec=float(raw["reconnect_delay_sec"]),
        )


@dataclass(frozen=True, slots=True)
class SizingConfig:
    mode: str  # 'fixed' | 'reinvest' | 'risk_parity_grid'
    fixed_notional_usd: float
    fixed_apply_multipliers: bool
    reinvest_notional_equity_ratio: float
    reinvest_apply_multipliers: bool
    risk_per_trade_usd: float
    risk_per_trade_equity_ratio: Optional[float]
    risk_min_notional_usd: float
    risk_max_notional_usd: float
    risk_apply_multipliers: bool

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "SizingConfig":
        mode = str(raw["mode"]).strip().lower()
        if mode not in ("fixed", "reinvest", "risk_parity_grid"):
            raise ValueError(f"Unsupported sizing.mode: '{mode}'")
        fx = raw["fixed"]
        rv = raw["reinvest"]
        rp = raw["risk_parity_grid"]
        return cls(
            mode=mode,
            fixed_notional_usd=float(fx["notional_usd"]),
            fixed_apply_multipliers=bool(fx["apply_signal_multipliers"]),
            reinvest_notional_equity_ratio=_pct_to_ratio(rv["notional_equity_pct"]),
            reinvest_apply_multipliers=bool(rv["apply_signal_multipliers"]),
            risk_per_trade_usd=float(rp["risk_per_trade_usd"]),
            risk_per_trade_equity_ratio=_opt_pct_to_ratio(rp["risk_per_trade_equity_pct"]),
            risk_min_notional_usd=float(rp["min_notional_usd"]),
            risk_max_notional_usd=float(rp["max_notional_usd"]),
            risk_apply_multipliers=bool(rp["apply_signal_multipliers"]),
        )


@dataclass(frozen=True, slots=True)
class MarkovConfig:
    candle_timeframe: str
    min_edge_ratio: float
    threshold_mode: str
    calibration_window_days: int
    recalibrate_interval_days: int
    dual_confirm_gmm: bool
    reentry_mode: str
    return_lookback_days: int
    bull_return_threshold_ratio: float
    bear_return_threshold_ratio: float
    transition_window_days: Optional[int]
    min_history_states: int
    forecast_horizon_days: int
    laplace_alpha: float
    block_in_sideways: bool
    block_long_in_bear: bool
    block_short_in_bull: bool
    atr_period: int
    er_period: int
    min_efficiency_ratio: Optional[float]
    confidence_sizing_enabled: bool
    confidence_scale: float
    min_size_multiplier: float
    max_size_multiplier: float

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "MarkovConfig":
        t_mode = str(raw["threshold_mode"]).strip().lower()
        if t_mode not in ("gmm_3state", "quantile", "fixed"):
            raise ValueError(f"Unsupported markov.threshold_mode: '{t_mode}'")
        r_mode = str(raw["reentry_mode"]).strip().lower()
        if r_mode not in ("always", "on_flip_only"):
            raise ValueError(f"Unsupported markov.reentry_mode: '{r_mode}'")
        return cls(
            candle_timeframe=str(raw["candle_timeframe"]).strip().lower(),
            min_edge_ratio=_pct_to_ratio(raw["min_edge_pct"]),
            threshold_mode=t_mode,
            calibration_window_days=int(raw["calibration_window_days"]),
            recalibrate_interval_days=max(1, int(raw["recalibrate_interval_days"])),
            dual_confirm_gmm=bool(raw["dual_confirm_gmm"]),
            reentry_mode=r_mode,
            return_lookback_days=int(raw["return_lookback_days"]),
            bull_return_threshold_ratio=_pct_to_ratio(raw["bull_return_threshold_pct"]),
            bear_return_threshold_ratio=_pct_to_ratio(raw["bear_return_threshold_pct"]),
            transition_window_days=(
                int(raw["transition_window_days"]) if raw["transition_window_days"] is not None else None
            ),
            min_history_states=int(raw["min_history_states"]),
            forecast_horizon_days=int(raw["forecast_horizon_days"]),
            laplace_alpha=float(raw["laplace_alpha"]),
            block_in_sideways=bool(raw["block_in_sideways"]),
            block_long_in_bear=bool(raw["block_long_in_bear"]),
            block_short_in_bull=bool(raw["block_short_in_bull"]),
            atr_period=int(raw["atr_period"]),
            er_period=int(raw["er_period"]),
            min_efficiency_ratio=_opt_pct_to_ratio(raw["min_efficiency_pct"]),
            confidence_sizing_enabled=bool(raw["confidence_sizing_enabled"]),
            confidence_scale=float(raw["confidence_scale"]),
            min_size_multiplier=float(raw["min_size_multiplier"]),
            max_size_multiplier=float(raw["max_size_multiplier"]),
        )


@dataclass(frozen=True, slots=True)
class ZoneRatioConfig:
    mode: str
    static_unload_zone_ratio: float
    min_unload_zone_ratio: float
    max_unload_zone_ratio: float
    markov_strength_scale: float
    extremes_lookback_candles: int
    vpvr_lookback_candles: int
    vpvr_bins: int
    vpvr_value_area_ratio: float
    hybrid_markov_weight_ratio: float
    hybrid_vpvr_weight_ratio: float
    hybrid_extremes_weight_ratio: float

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "ZoneRatioConfig":
        mode = str(raw["mode"]).strip().lower()
        if mode not in ("static", "markov_strength", "local_extremes", "vpvr_profile", "hybrid"):
            raise ValueError(f"Unsupported zone_ratio.mode: '{mode}'")
        return cls(
            mode=mode,
            static_unload_zone_ratio=_pct_to_ratio(raw["static_unload_zone_pct"]),
            min_unload_zone_ratio=_pct_to_ratio(raw["min_unload_zone_pct"]),
            max_unload_zone_ratio=_pct_to_ratio(raw["max_unload_zone_pct"]),
            markov_strength_scale=float(raw["markov_strength_scale"]),
            extremes_lookback_candles=int(raw["extremes_lookback_candles"]),
            vpvr_lookback_candles=int(raw["vpvr_lookback_candles"]),
            vpvr_bins=int(raw["vpvr_bins"]),
            vpvr_value_area_ratio=_pct_to_ratio(raw["vpvr_value_area_pct"]),
            hybrid_markov_weight_ratio=_pct_to_ratio(raw["hybrid_markov_weight_pct"]),
            hybrid_vpvr_weight_ratio=_pct_to_ratio(raw["hybrid_vpvr_weight_pct"]),
            hybrid_extremes_weight_ratio=_pct_to_ratio(raw["hybrid_extremes_weight_pct"]),
        )


@dataclass(frozen=True, slots=True)
class CustomLevelSpec:
    offset_ratio: float
    volume_weight_ratio: float

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "CustomLevelSpec":
        off = _pct_to_ratio(raw["offset_pct"])
        wt = _pct_to_ratio(raw["volume_weight_pct"])
        if off <= 0.0 or wt <= 0.0:
            raise ValueError(f"CustomLevelSpec requires positive offset_pct and volume_weight_pct, got {raw}")
        return cls(offset_ratio=off, volume_weight_ratio=wt)


@dataclass(frozen=True, slots=True)
class GridConfig:
    mode: str  # 'arithmetic' | 'custom_json'
    rebuy_on_unload_fill: bool
    sl_gap_steps: Optional[float]
    sl_extra_offset_ratio: Optional[float]
    arithmetic_step_ratio: float
    arithmetic_total_intervals: int
    custom_unload_capital_share_ratio: float
    custom_accumulate_levels: Tuple[CustomLevelSpec, ...]
    custom_unload_levels: Tuple[CustomLevelSpec, ...]

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "GridConfig":
        mode = str(raw["mode"]).strip().lower()
        if mode not in ("arithmetic", "custom_json"):
            raise ValueError(f"Unsupported grid.mode: '{mode}'")
        arith = raw["arithmetic"]
        cust = raw["custom_json"]
        acc_lvls = tuple(CustomLevelSpec.from_dict(x) for x in cust["accumulate_levels"])
        unl_lvls = tuple(CustomLevelSpec.from_dict(x) for x in cust["unload_levels"])
        if mode == "custom_json" and (not acc_lvls or not unl_lvls):
            raise ValueError("custom_json grid mode requires non-empty accumulate_levels and unload_levels")
        return cls(
            mode=mode,
            rebuy_on_unload_fill=bool(raw["rebuy_on_unload_fill"]),
            sl_gap_steps=float(raw["sl_gap_steps"]) if raw["sl_gap_steps"] is not None else None,
            sl_extra_offset_ratio=_opt_pct_to_ratio(raw["sl_extra_offset_pct"]),
            arithmetic_step_ratio=_pct_to_ratio(arith["step_pct"]),
            arithmetic_total_intervals=int(arith["total_intervals"]),
            custom_unload_capital_share_ratio=_pct_to_ratio(cust["unload_capital_share_pct"]),
            custom_accumulate_levels=acc_lvls,
            custom_unload_levels=unl_lvls,
        )


@dataclass(frozen=True, slots=True)
class StrategyPassport:
    slot_id: str
    strategy_id: str
    symbols: Tuple[str, ...]
    api_key_name: str
    api_secret_name: str
    start_balance_usd: float
    max_open_grids: int
    hedge_mode: bool
    sizing: SizingConfig
    markov: MarkovConfig
    zone_ratio: ZoneRatioConfig
    grid: GridConfig


class StrictConfigLoader:
    """Единый строгий загрузчик JSON-конфигов (исключительно ['key'], любой пропуск -> KeyError)."""

    @staticmethod
    def read_json(path: Path) -> Dict[str, Any]:
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ValueError(f"Expected JSON object in {path}")
        return raw

    @classmethod
    def load_strategy_passport(
        cls,
        passport_path: Path,
        slot_id: str,
        slot_cfg: Dict[str, Any],
    ) -> StrategyPassport:
        raw = cls.read_json(passport_path)
        syms = tuple(str(s).upper().strip() for s in slot_cfg["symbols"] if str(s).strip())
        if not syms:
            raise ValueError(f"Slot '{slot_id}' has empty symbols list")
        return StrategyPassport(
            slot_id=str(slot_id),
            strategy_id=str(raw["strategy_id"]),
            symbols=syms,
            api_key_name=str(slot_cfg["api_key_name"]).strip(),
            api_secret_name=str(slot_cfg["api_secret_name"]).strip(),
            start_balance_usd=float(slot_cfg["start_balance_usd"]),
            max_open_grids=int(slot_cfg["max_open_grids"]),
            hedge_mode=bool(raw["hedge_mode"]),
            sizing=SizingConfig.from_dict(slot_cfg["sizing"]),
            markov=MarkovConfig.from_dict(raw["markov"]),
            zone_ratio=ZoneRatioConfig.from_dict(raw["zone_ratio"]),
            grid=GridConfig.from_dict(raw["grid"]),
        )

    @classmethod
    def load_enabled_slots(cls, bot_dir: Path, app_cfg: Dict[str, Any]) -> List[StrategyPassport]:
        strategies_dir = (Path(bot_dir) / str(app_cfg["paths"]["strategies_dir"])).resolve()
        active_map: Dict[str, Any] = app_cfg["active_strategies"]
        passports: List[StrategyPassport] = []
        for slot_id, s_cfg in active_map.items():
            if not isinstance(s_cfg, dict) or not bool(s_cfg["enabled"]):
                continue
            passport_path = strategies_dir / str(s_cfg["passport"])
            passports.append(cls.load_strategy_passport(passport_path, slot_id=str(slot_id), slot_cfg=s_cfg))
        if not passports:
            raise ValueError("No enabled slots found in app.json['active_strategies']")
        return passports
