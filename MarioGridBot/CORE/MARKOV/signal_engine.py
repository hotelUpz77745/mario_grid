# Path: MarioGridBot/CORE/MARKOV/signal_engine.py
# Role: Движок направленных сигналов входа Маркова (строго LONG/SHORT для запуска сетки, каденс 00:00 UTC как в Mario)

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, Iterable, Optional, Tuple

from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.config_loader import MarkovConfig
from MarioGridBot.CORE.MARKOV.indicators import (
    IncrementalATR,
    RollingEfficiencyRatio,
    calc_atr_volatility_multiplier,
)
from MarioGridBot.CORE.MARKOV.regime_filter import (
    AdaptiveMarkovChain,
    FixedMarkovChain,
    MS_PER_DAY,
    MarkovStateEstimate,
)
from MarioGridBot.CORE.models import Candle, MarkovSignalEvent, SideType


class MarkovSignalEngine:
    """
    Чистый определитель направления входа на цепях Маркова (SRP):
    - принимает закрытые 4H свечи (без look-ahead);
    - оценивает сигнал строго раз в UTC-сутки (00:00 UTC, паритет с Mario);
    - возвращает MarkovSignalEvent(LONG | SHORT) или None;
    - НЕ генерирует сигналы выхода: открытая сетка сопровождается автономно своей машиной состояний.
    """

    def __init__(self, cfg: MarkovConfig, symbols: Iterable[str]):
        self.cfg = cfg
        self.symbols = [s.upper().strip() for s in symbols]
        self._fixed = FixedMarkovChain(
            return_lookback_days=cfg.return_lookback_days,
            bull_threshold_ratio=cfg.bull_return_threshold_ratio,
            bear_threshold_ratio=cfg.bear_return_threshold_ratio,
            transition_window_days=cfg.transition_window_days,
            min_history_states=cfg.min_history_states,
            forecast_horizon_days=cfg.forecast_horizon_days,
            laplace_alpha=cfg.laplace_alpha,
        )
        self._adaptive: Optional[AdaptiveMarkovChain] = None
        if cfg.threshold_mode in ("gmm_3state", "quantile") or cfg.dual_confirm_gmm:
            mode = cfg.threshold_mode if cfg.threshold_mode in ("gmm_3state", "quantile") else "gmm_3state"
            self._adaptive = AdaptiveMarkovChain(
                return_lookback_days=cfg.return_lookback_days,
                forecast_horizon_days=cfg.forecast_horizon_days,
                transition_window_days=cfg.transition_window_days,
                min_history_states=cfg.min_history_states,
                laplace_alpha=cfg.laplace_alpha,
                threshold_mode=mode,
                calibration_window_days=cfg.calibration_window_days,
                recalibrate_interval_days=cfg.recalibrate_interval_days,
            )

        self._atrs: Dict[str, IncrementalATR] = {s: IncrementalATR(cfg.atr_period) for s in self.symbols}
        self._ers: Dict[str, RollingEfficiencyRatio] = {s: RollingEfficiencyRatio(cfg.er_period) for s in self.symbols}
        self._last_eval_day_idx: Dict[str, int] = {}
        self._last_emitted_side: Dict[str, Optional[SideType]] = {}
        self._last_scan: Dict[str, Dict[str, Any]] = {}
        self._last_daily_signal: Dict[str, MarkovSignalEvent] = {}
        self._last_scan_ts_ms: Optional[int] = None
        self.logger = UnifiedLogger("MarkovSignalEngine")

    def _ensure_symbol_trackers(self, symbol: str) -> None:
        if symbol not in self._atrs:
            self._atrs[symbol] = IncrementalATR(self.cfg.atr_period)
        if symbol not in self._ers:
            self._ers[symbol] = RollingEfficiencyRatio(self.cfg.er_period)

    def _side_from_edge(self, net_score_ratio: float) -> Optional[SideType]:
        if net_score_ratio >= self.cfg.min_edge_ratio:
            return "LONG"
        if (-net_score_ratio) >= self.cfg.min_edge_ratio:
            return "SHORT"
        return None

    def get_atr(self, symbol: str) -> Optional[float]:
        tr = self._atrs.get(symbol.upper().strip())
        return tr.value if tr is not None else None

    def update_atr_only(self, symbol: str, candle: Candle) -> Optional[float]:
        """O(1) обновление только ATR (используется при чтении прекомпилированных сигналов Маркова для ребилдов)."""
        sym = symbol.upper().strip()
        self._ensure_symbol_trackers(sym)
        return self._atrs[sym].update(candle)

    def get_last_scan(self, symbol: str) -> Optional[Dict[str, Any]]:
        return self._last_scan.get(symbol.upper().strip())

    def get_last_daily_signal(self, symbol: str) -> Optional[MarkovSignalEvent]:
        return self._last_daily_signal.get(symbol.upper().strip())

    def _log_scan_diag(self, sym: str, diag: Dict[str, Any], tag: str = "SIGNAL_SCAN") -> None:
        er_val = diag.get("er")
        er_s = f"{float(er_val):.3f}" if er_val is not None else "n/a"
        atr_val = diag.get("atr")
        close_px = float(diag.get("close", 0.0) or 0.0)
        atr_s = (
            f"{float(atr_val):.6g}({(float(atr_val) / close_px) * 100.0:.2f}%)"
            if (atr_val is not None and close_px > 0.0)
            else "n/a"
        )
        ret20 = diag.get("ret_20d_pct")
        ret_s = f"{float(ret20):+.2f}%" if ret20 is not None else "n/a"
        skip = diag.get("skip_reason")
        raw_side = diag.get("raw_side")
        verdict = f"PASS side={raw_side}" if (raw_side and not skip) else f"SKIP({skip or 'NO_SIGNAL'})"
        self.logger.info(
            f"[{tag}] {sym} close={close_px:.6g} | reg={diag.get('regime_state')}(ret20={ret_s}) "
            f"| edge={float(diag.get('net_score_ratio', 0.0)):+.3f} P[s,s]={float(diag.get('persistence_ratio', 0.0)):.3f} "
            f"ER={er_s} ATR={atr_s} -> {verdict}"
        )

    def log_warmup_scan_summary(self, slot_id: str) -> None:
        pass_syms: list[str] = []
        for sym in self.symbols:
            diag = self._last_scan.get(sym)
            if diag is None:
                continue
            self._log_scan_diag(sym, diag, tag=f"WARMUP_SCAN][{slot_id}")
            if diag.get("raw_side") and not diag.get("skip_reason"):
                pass_syms.append(f"{sym}:{diag['raw_side']}")
        scan_utc = (
            datetime.fromtimestamp(self._last_scan_ts_ms / 1000.0, tz=timezone.utc).strftime("%m-%d %H:%M UTC")
            if self._last_scan_ts_ms is not None
            else "n/a"
        )
        self.logger.info(
            f"[WARMUP_SCAN][{slot_id}] Latest scan={scan_utc} | PASS={len(pass_syms)}/{len(self.symbols)}"
            + (f" ({', '.join(pass_syms)})" if pass_syms else "")
        )

    def format_scan_summary(self) -> Optional[str]:
        if self._last_scan_ts_ms is None or not self._last_scan:
            return None
        pass_cnt = sum(1 for d in self._last_scan.values() if d.get("raw_side") and not d.get("skip_reason"))
        skip_cnt = len(self._last_scan) - pass_cnt
        ts_str = datetime.fromtimestamp(self._last_scan_ts_ms / 1000.0, tz=timezone.utc).strftime("%m-%d %H:%M")
        return f"{ts_str} UTC: {pass_cnt} PASS / {skip_cnt} SKIP"

    def update_and_evaluate(
        self, symbol: str, candle: Candle, emit_scan_log: bool = True
    ) -> Optional[MarkovSignalEvent]:
        """Обновляет индикаторы на закрытой 4H свече; на границе UTC-суток (04:00 UTC) возвращает сигнал LONG/SHORT или None."""
        sym = symbol.upper().strip()
        self._ensure_symbol_trackers(sym)
        self._fixed.update(sym, candle)
        if self._adaptive is not None:
            self._adaptive.update(sym, candle)
        atr = self._atrs[sym].update(candle)
        er = self._ers[sym].update(candle.close)

        day_idx = (candle.close_ts_ms - 1) // MS_PER_DAY
        if self._last_eval_day_idx.get(sym) == day_idx:
            return None
        self._last_eval_day_idx[sym] = day_idx
        self._last_daily_signal.pop(sym, None)

        est_fixed = self._fixed.evaluate(sym)
        if est_fixed.current_state == "WARMING":
            return None

        est_main: MarkovStateEstimate = est_fixed
        ret_20d_pct: Optional[float] = None
        gmm_thresh: Optional[Tuple[float, float]] = None
        if self.cfg.threshold_mode in ("gmm_3state", "quantile") and self._adaptive is not None:
            est_main = self._adaptive.evaluate(sym)
            ret_20d_pct, gmm_thresh = self._adaptive.get_diagnostics(sym)
            if est_main.current_state == "WARMING":
                return None

        raw_side = self._side_from_edge(est_main.net_score_ratio)
        skip_reason: Optional[str] = None

        if raw_side is None:
            skip_reason = f"LOW_EDGE({est_main.net_score_ratio:+.3f})"
        elif self.cfg.block_in_sideways and est_main.current_state == "SIDEWAYS":
            raw_side = None
            skip_reason = "SIDEWAYS_BLOCK"
        elif self.cfg.min_efficiency_ratio is not None and er is not None and er < self.cfg.min_efficiency_ratio:
            raw_side = None
            skip_reason = f"LOW_ER({er:.3f}<{self.cfg.min_efficiency_ratio:.2f})"
        elif self.cfg.dual_confirm_gmm and self._adaptive is not None:
            est_gmm = self._adaptive.evaluate(sym)
            if est_gmm.current_state == "WARMING" or self._side_from_edge(est_gmm.net_score_ratio) != raw_side:
                raw_side = None
                skip_reason = "DUAL_GMM_MISMATCH"
        elif not self._fixed.allows_side_gate(
            sym,
            raw_side,
            block_long_in_bear=self.cfg.block_long_in_bear,
            block_short_in_bull=self.cfg.block_short_in_bull,
        ):
            skip_reason = f"FIXED_GATE_BLOCK({raw_side}_IN_{est_fixed.current_state})"
            raw_side = None

        diag: Dict[str, Any] = {
            "regime_state": est_main.current_state,
            "fixed_state": est_fixed.current_state,
            "net_score_ratio": round(est_main.net_score_ratio, 4),
            "persistence_ratio": round(est_main.persistence_ratio, 4),
            "er": round(er, 4) if er is not None else None,
            "atr": atr,
            "ret_20d_pct": round(ret_20d_pct, 2) if ret_20d_pct is not None else None,
            "gmm_thresh": gmm_thresh,
            "close": candle.close,
            "raw_side": raw_side,
            "skip_reason": skip_reason,
            "signal_ts_ms": candle.close_ts_ms,
            "day_idx": day_idx,
        }
        self._last_scan[sym] = diag
        if self._last_scan_ts_ms is None or candle.close_ts_ms > self._last_scan_ts_ms:
            self._last_scan_ts_ms = int(candle.close_ts_ms)

        if self.cfg.reentry_mode == "on_flip_only":
            if raw_side is None:
                self._last_emitted_side[sym] = None
                if emit_scan_log:
                    self._log_scan_diag(sym, diag)
                return None
            if raw_side == self._last_emitted_side.get(sym):
                diag["skip_reason"] = "ON_FLIP_ONLY_SAME_SIDE"
                if emit_scan_log:
                    self._log_scan_diag(sym, diag)
                return None
            self._last_emitted_side[sym] = raw_side
        elif raw_side is None:
            if emit_scan_log:
                self._log_scan_diag(sym, diag)
            return None

        conf_mult = 1.0
        if self.cfg.confidence_sizing_enabled:
            raw_conf = abs(est_main.net_score_ratio) * est_main.persistence_ratio * self.cfg.confidence_scale
            conf_mult = max(self.cfg.min_size_multiplier, min(self.cfg.max_size_multiplier, raw_conf))
        vol_mult = calc_atr_volatility_multiplier(
            atr=atr,
            close=candle.close,
            target_atr_pct_ratio=self.cfg.target_atr_pct_ratio,
            min_mult=self.cfg.vol_min_multiplier,
            max_mult=self.cfg.vol_max_multiplier,
        )

        ev = MarkovSignalEvent(
            symbol=sym,
            side=raw_side,
            signal_ts_ms=candle.close_ts_ms,
            ref_price=candle.close,
            regime_state=est_main.current_state,
            net_score_ratio=est_main.net_score_ratio,
            persistence_ratio=est_main.persistence_ratio,
            confidence_multiplier=conf_mult,
            entry_atr=atr,
            efficiency_ratio=er,
            diagnostics=diag,
            volatility_multiplier=vol_mult,
        )
        self._last_daily_signal[sym] = ev
        if emit_scan_log:
            self._log_scan_diag(sym, diag)
        return ev
