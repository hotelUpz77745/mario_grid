# Path: MarioGridBot/CORE/config_loader.py
# Role: Строгий загрузчик app.json и паспортов стратегий (только прямой доступ ['key'], конвертация _pct -> _ratio на границе)

from __future__ import annotations

import json
from dataclasses import dataclass, field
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
    time_sync_enabled: bool
    time_sync_interval_sec: float
    verify_hedge_mode_on_start: bool
    funding_poll_interval_sec: float

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "BinanceFuturesConfig":
        ts_iv = float(raw["time_sync_interval_sec"])
        fp_iv = float(raw["funding_poll_interval_sec"])
        if ts_iv <= 0.0 or fp_iv <= 0.0:
            raise ValueError("binance_futures intervals must be > 0")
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
            time_sync_enabled=bool(raw["time_sync_enabled"]),
            time_sync_interval_sec=ts_iv,
            verify_hedge_mode_on_start=bool(raw["verify_hedge_mode_on_start"]),
            funding_poll_interval_sec=fp_iv,
        )


@dataclass(frozen=True, slots=True)
class OrderPlacementConfig:
    """Параметры постепенного выставления лимиток с микро-инкрементом задержки и 20ms rate-limit ретраем."""

    batch_chunk_size: int
    base_delay_sec: float
    step_increment_sec: float
    max_step_delay_sec: float
    rate_limit_retry_delay_sec: float
    rate_limit_max_retries: int

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "OrderPlacementConfig":
        chunk_sz = max(1, min(5, int(raw["batch_chunk_size"])))
        base_d = max(0.0, float(raw["base_delay_sec"]))
        inc_d = max(0.0, float(raw["step_increment_sec"]))
        max_d = max(base_d, float(raw["max_step_delay_sec"]))
        retry_sec = max(0.0, float(raw["rate_limit_retry_delay_ms"]) / 1000.0)
        retries = max(0, int(raw["rate_limit_max_retries"]))
        return cls(
            batch_chunk_size=chunk_sz,
            base_delay_sec=base_d,
            step_increment_sec=inc_d,
            max_step_delay_sec=max_d,
            rate_limit_retry_delay_sec=retry_sec,
            rate_limit_max_retries=retries,
        )

    @classmethod
    def instant(cls) -> "OrderPlacementConfig":
        """Нулевые паузы для потикового бэктеста (при сохранении 20ms rate-limit параметров совместимости)."""
        return cls(
            batch_chunk_size=5,
            base_delay_sec=0.0,
            step_increment_sec=0.0,
            max_step_delay_sec=0.0,
            rate_limit_retry_delay_sec=0.02,
            rate_limit_max_retries=2,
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
class PerSymbolSizingConfig:
    """Параметры субдомена пер-монетного сайзинга (CFG/sizing/template.json + symbols/*.json)."""

    enabled: bool
    template_file: str
    symbols_dir: str

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "PerSymbolSizingConfig":
        t_file = str(raw["template_file"]).strip()
        s_dir = str(raw["symbols_dir"]).strip()
        if not t_file or not s_dir:
            raise ValueError("per_symbol_sizing.template_file and symbols_dir must be non-empty")
        return cls(enabled=bool(raw["enabled"]), template_file=t_file, symbols_dir=s_dir)


@dataclass(frozen=True, slots=True)
class SizingConfig:
    mode: str  # 'fixed' | 'reinvest' | 'risk_parity_grid' | 'reinvest_risk_parity_grid'
    fixed_notional_usd: float
    fixed_apply_multipliers: bool
    reinvest_notional_equity_ratio: float
    reinvest_apply_multipliers: bool
    risk_per_trade_usd: float
    risk_per_trade_equity_ratio: Optional[float]
    risk_min_notional_usd: float
    risk_max_notional_usd: float
    risk_apply_multipliers: bool
    start_balance_usd: Optional[float] = None

    @classmethod
    def from_dict(
        cls,
        raw: Dict[str, Any],
        start_balance_usd: Optional[float] = None,
    ) -> "SizingConfig":
        mode = str(raw["mode"]).strip().lower()
        if mode not in ("fixed", "reinvest", "risk_parity_grid", "reinvest_risk_parity_grid"):
            raise ValueError(f"Unsupported sizing.mode: '{mode}'")
        fx = raw["fixed"]
        rv = raw["reinvest"]
        rp = raw["reinvest_risk_parity_grid"] if mode == "reinvest_risk_parity_grid" else raw["risk_parity_grid"]
        sb = float(start_balance_usd) if start_balance_usd is not None else None
        if mode == "reinvest_risk_parity_grid" and (sb is None or sb <= 0.0):
            raise ValueError("reinvest_risk_parity_grid requires positive slot start_balance_usd")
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
            start_balance_usd=sb,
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
    target_atr_pct_ratio: Optional[float]
    vol_min_multiplier: float
    vol_max_multiplier: float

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
            target_atr_pct_ratio=_opt_pct_to_ratio(raw["target_atr_pct"]),
            vol_min_multiplier=float(raw["vol_min_multiplier"]),
            vol_max_multiplier=float(raw["vol_max_multiplier"]),
        )


@dataclass(frozen=True, slots=True)
class MarketSentinelConfig:
    enabled: bool
    benchmark_symbol: str
    btc_sentiment_enabled: bool
    btc_ema_period: int
    btc_adx_period: int
    btc_chop_adx_threshold: float
    btc_ret_lookback_days: int
    btc_chop_size_multiplier: float
    btc_counter_long_multiplier: float
    btc_counter_short_multiplier: float
    block_long_in_btc_bear: bool
    breadth_enabled: bool
    breadth_adx_period: int
    breadth_min_adx: float
    breadth_min_trending_coins: int
    breadth_defensive_multiplier: float

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "MarketSentinelConfig":
        return cls(
            enabled=bool(raw["enabled"]),
            benchmark_symbol=str(raw["benchmark_symbol"]).upper().strip(),
            btc_sentiment_enabled=bool(raw["btc_sentiment_enabled"]),
            btc_ema_period=int(raw["btc_ema_period"]),
            btc_adx_period=int(raw["btc_adx_period"]),
            btc_chop_adx_threshold=float(raw["btc_chop_adx_threshold"]),
            btc_ret_lookback_days=int(raw["btc_ret_lookback_days"]),
            btc_chop_size_multiplier=float(raw["btc_chop_size_multiplier"]),
            btc_counter_long_multiplier=float(raw["btc_counter_long_multiplier"]),
            btc_counter_short_multiplier=float(raw["btc_counter_short_multiplier"]),
            block_long_in_btc_bear=bool(raw["block_long_in_btc_bear"]),
            breadth_enabled=bool(raw["breadth_enabled"]),
            breadth_adx_period=int(raw["breadth_adx_period"]),
            breadth_min_adx=float(raw["breadth_min_adx"]),
            breadth_min_trending_coins=int(raw["breadth_min_trending_coins"]),
            breadth_defensive_multiplier=float(raw["breadth_defensive_multiplier"]),
        )


@dataclass(frozen=True, slots=True)
class PortfolioRiskConfig:
    enabled: bool
    max_same_side_grids: Optional[int]
    max_portfolio_risk_ratio: Optional[float]
    dd_throttle_enabled: bool
    dd_tier1_ratio: float
    dd_tier1_multiplier: float
    dd_tier2_ratio: float
    dd_tier2_multiplier: float
    funding_guard_enabled: bool
    max_adverse_funding_rate: float
    adverse_funding_multiplier: float

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "PortfolioRiskConfig":
        return cls(
            enabled=bool(raw["enabled"]),
            max_same_side_grids=(
                int(raw["max_same_side_grids"]) if raw["max_same_side_grids"] is not None else None
            ),
            max_portfolio_risk_ratio=_opt_pct_to_ratio(raw["max_portfolio_risk_pct"]),
            dd_throttle_enabled=bool(raw["dd_throttle_enabled"]),
            dd_tier1_ratio=_pct_to_ratio(raw["dd_tier1_pct"]),
            dd_tier1_multiplier=float(raw["dd_tier1_multiplier"]),
            dd_tier2_ratio=_pct_to_ratio(raw["dd_tier2_pct"]),
            dd_tier2_multiplier=float(raw["dd_tier2_multiplier"]),
            funding_guard_enabled=bool(raw["funding_guard_enabled"]),
            max_adverse_funding_rate=_pct_to_ratio(raw["max_adverse_funding_pct"]),
            adverse_funding_multiplier=float(raw["adverse_funding_multiplier"]),
        )


@dataclass(frozen=True, slots=True)
class GridConfig:
    """Строгая конфигурация ATR-диапазонной Ping-Pong сетки (3 главных параметра + политика капа и ребилда)."""

    mode: str  # 'atr_range'
    sl_atr_mult: float
    tp_atr_mult: float
    target_step_ratio: float
    min_step_ratio: float
    max_step_ratio: float
    atr_cap_mode: str  # 'cap_sl_pct' | 'auto_widen_step' | 'strict_skip'
    max_sl_span_ratio: float
    max_tp_span_ratio: Optional[float]
    max_total_intervals: int
    max_active_limit_orders_per_side: Optional[int]
    rebuy_on_unload_fill: bool
    sl_gap_steps: Optional[float]
    rebuild_interval_days: Optional[int]
    rebuild_anchor_mode: str  # 'current_price' | 'entry_price'
    sl_ratchet_only: bool
    rebuild_risk_tolerance_ratio: float

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "GridConfig":
        mode = str(raw["mode"]).strip().lower()
        if mode != "atr_range":
            raise ValueError(f"Unsupported grid.mode: '{mode}' (expected 'atr_range')")
        cap_mode = str(raw["atr_cap_mode"]).strip().lower()
        if cap_mode not in ("cap_sl_pct", "auto_widen_step", "strict_skip"):
            raise ValueError(f"Unsupported grid.atr_cap_mode: '{cap_mode}'")
        reb = raw["rebuild"]
        anchor_mode = str(reb["anchor_mode"]).strip().lower()
        if anchor_mode not in ("current_price", "entry_price"):
            raise ValueError(f"Unsupported grid.rebuild.anchor_mode: '{anchor_mode}'")
        sl_m = float(raw["sl_atr_mult"])
        tp_m = float(raw["tp_atr_mult"])
        step_r = _pct_to_ratio(raw["target_step_pct"])
        min_step_r = _pct_to_ratio(raw["min_step_pct"])
        max_step_r = _pct_to_ratio(raw["max_step_pct"])
        if sl_m <= 0.0 or tp_m <= 0.0 or step_r <= 0.0 or min_step_r <= 0.0 or max_step_r < min_step_r:
            raise ValueError("sl_atr_mult, tp_atr_mult and step bounds must be > 0 with max_step_pct >= min_step_pct")
        max_iv = int(raw["max_total_intervals"])
        if max_iv < 2:
            raise ValueError("max_total_intervals must be >= 2")
        max_tp_r = _opt_pct_to_ratio(raw["max_tp_span_pct"])
        if max_tp_r is not None and max_tp_r <= 0.0:
            raise ValueError("max_tp_span_pct must be > 0 or null")
        raw_max_side = raw["max_active_limit_orders_per_side"]
        max_per_side = int(raw_max_side) if raw_max_side is not None else None
        if max_per_side is not None and max_per_side < 1:
            raise ValueError("max_active_limit_orders_per_side must be >= 1 or null")
        reb_days = int(reb["interval_days"]) if reb["interval_days"] is not None else None
        if reb_days is not None and reb_days < 1:
            raise ValueError("grid.rebuild.interval_days must be >= 1 or null")
        return cls(
            mode=mode,
            sl_atr_mult=sl_m,
            tp_atr_mult=tp_m,
            target_step_ratio=step_r,
            min_step_ratio=min_step_r,
            max_step_ratio=max_step_r,
            atr_cap_mode=cap_mode,
            max_sl_span_ratio=_pct_to_ratio(raw["max_sl_span_pct"]),
            max_tp_span_ratio=max_tp_r,
            max_total_intervals=max_iv,
            max_active_limit_orders_per_side=max_per_side,
            rebuy_on_unload_fill=bool(raw["rebuy_on_unload_fill"]),
            sl_gap_steps=float(raw["sl_gap_steps"]) if raw["sl_gap_steps"] is not None else None,
            rebuild_interval_days=reb_days,
            rebuild_anchor_mode=anchor_mode,
            sl_ratchet_only=bool(reb["sl_ratchet_only"]),
            rebuild_risk_tolerance_ratio=_pct_to_ratio(reb["risk_tolerance_pct"]),
        )


@dataclass(frozen=True, slots=True)
class WatchdogConfig:
    """Строгая конфигурация сторожевого таймера лупы/WS и тихого Telegram Heartbeat."""

    enabled: bool
    loop_timeout_sec: float
    ws_silence_timeout_sec: float
    check_interval_sec: float
    heartbeat_interval_sec: float
    heartbeat_autodelete_sec: float

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "WatchdogConfig":
        loop_timeout = float(raw["loop_timeout_sec"])
        ws_timeout = float(raw["ws_silence_timeout_sec"])
        check_iv = float(raw["check_interval_sec"])
        hb_iv = float(raw["heartbeat_interval_sec"])
        hb_del = float(raw["heartbeat_autodelete_sec"])
        if loop_timeout <= 0.0 or ws_timeout <= 0.0 or check_iv <= 0.0:
            raise ValueError("watchdog timeouts and check_interval_sec must be > 0")
        if hb_iv <= 0.0 or hb_del <= 0.0:
            raise ValueError("watchdog heartbeat intervals must be > 0")
        return cls(
            enabled=bool(raw["enabled"]),
            loop_timeout_sec=loop_timeout,
            ws_silence_timeout_sec=ws_timeout,
            check_interval_sec=check_iv,
            heartbeat_interval_sec=hb_iv,
            heartbeat_autodelete_sec=hb_del,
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
    market_sentinel: MarketSentinelConfig
    portfolio_risk: PortfolioRiskConfig
    grid: GridConfig
    per_symbol_sizing: Optional[PerSymbolSizingConfig] = None
    symbol_sizing: Dict[str, SizingConfig] = field(default_factory=dict)

    def resolve_sizing(self, symbol: str) -> SizingConfig:
        sym_u = str(symbol).upper().strip()
        return self.symbol_sizing[sym_u] if sym_u in self.symbol_sizing else self.sizing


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
        symbol_sizing: Optional[Dict[str, SizingConfig]] = None,
    ) -> StrategyPassport:
        raw = cls.read_json(passport_path)
        syms = tuple(str(s).upper().strip() for s in slot_cfg["symbols"] if str(s).strip())
        if not syms:
            raise ValueError(f"Slot '{slot_id}' has empty symbols list")
        sb = float(slot_cfg["start_balance_usd"])
        per_cfg = PerSymbolSizingConfig.from_dict(slot_cfg["per_symbol_sizing"])
        return StrategyPassport(
            slot_id=str(slot_id),
            strategy_id=str(raw["strategy_id"]),
            symbols=syms,
            api_key_name=str(slot_cfg["api_key_name"]).strip(),
            api_secret_name=str(slot_cfg["api_secret_name"]).strip(),
            start_balance_usd=sb,
            max_open_grids=int(slot_cfg["max_open_grids"]),
            hedge_mode=bool(raw["hedge_mode"]),
            sizing=SizingConfig.from_dict(slot_cfg["sizing"], start_balance_usd=sb),
            markov=MarkovConfig.from_dict(raw["markov"]),
            market_sentinel=MarketSentinelConfig.from_dict(raw["market_sentinel"]),
            portfolio_risk=PortfolioRiskConfig.from_dict(raw["portfolio_risk"]),
            grid=GridConfig.from_dict(raw["grid"]),
            per_symbol_sizing=per_cfg,
            symbol_sizing=dict(symbol_sizing) if symbol_sizing else {},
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
