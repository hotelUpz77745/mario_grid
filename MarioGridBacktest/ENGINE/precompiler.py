# Path: MarioGridBacktest/ENGINE/precompiler.py
# Role: Каузальный прекомпилятор 4H OHLCV (прогрев + трейды), 8h Funding Rates и сигналов MarkovSignalEngine (0 look-ahead, SHA-256 защита)

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np

from MarioGridBot.CORE.config_loader import MarkovConfig
from MarioGridBot.CORE.MARKOV.signal_engine import MarkovSignalEngine
from MarioGridBot.CORE.models import Candle, MarkovSignalEvent, SideType
from MarioGridBacktest.DATA.trade_source import FOUR_H_MS

_REGIME_TO_CODE = {"BEAR": 0, "SIDEWAYS": 1, "BULL": 2}
_CODE_TO_REGIME = {0: "BEAR", 1: "SIDEWAYS", 2: "BULL"}


def compute_context_fingerprint(
    symbols: Sequence[str],
    start_date: str,
    end_date: str,
    warmup_days: int,
    markov_cfg: MarkovConfig,
    total_zip_bytes: int,
    benchmark_symbol: str = "BTCUSDT",
) -> str:
    """SHA-256 отпечаток данных и конфигурации Маркова (авто-инвалидация кэша при любом изменении)."""
    payload = {
        "v": 2,
        "benchmark_symbol": benchmark_symbol.upper().strip(),
        "symbols": [s.upper().strip() for s in symbols],
        "start_date": start_date,
        "end_date": end_date,
        "warmup_days": int(warmup_days),
        "total_zip_bytes": int(total_zip_bytes),
        "markov": {
            "tf": markov_cfg.candle_timeframe,
            "min_edge": markov_cfg.min_edge_ratio,
            "th_mode": markov_cfg.threshold_mode,
            "cal_d": markov_cfg.calibration_window_days,
            "recal_d": markov_cfg.recalibrate_interval_days,
            "dual": markov_cfg.dual_confirm_gmm,
            "reentry": markov_cfg.reentry_mode,
            "ret_d": markov_cfg.return_lookback_days,
            "bull_r": markov_cfg.bull_return_threshold_ratio,
            "bear_r": markov_cfg.bear_return_threshold_ratio,
            "tr_win": markov_cfg.transition_window_days,
            "min_hist": markov_cfg.min_history_states,
            "horizon": markov_cfg.forecast_horizon_days,
            "alpha": markov_cfg.laplace_alpha,
            "blk_sw": markov_cfg.block_in_sideways,
            "blk_lb": markov_cfg.block_long_in_bear,
            "blk_sb": markov_cfg.block_short_in_bull,
            "atr_p": markov_cfg.atr_period,
            "er_p": markov_cfg.er_period,
            "min_er": markov_cfg.min_efficiency_ratio,
            "conf_on": markov_cfg.confidence_sizing_enabled,
            "conf_sc": markov_cfg.confidence_scale,
            "min_m": markov_cfg.min_size_multiplier,
            "max_m": markov_cfg.max_size_multiplier,
            "tgt_atr": markov_cfg.target_atr_pct_ratio,
            "vol_min": markov_cfg.vol_min_multiplier,
            "vol_max": markov_cfg.vol_max_multiplier,
        },
    }
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


@dataclass
class PrecompiledBacktestContext:
    """
    Компактный (< 2 МБ) прекомпилированный контекст бэктеста с гарантией 0 look-ahead:
    - единая 4H сетка OHLCV от warmup_start до test_end;
    - выровненная таблица 8h Funding Rates на тестовое окно;
    - каузально посчитанные сигналы MarkovSignalEngine на закрытиях 00:00 UTC.
    """

    fingerprint: str
    symbols: List[str]
    start_date: str
    end_date: str
    test_start_ms: int
    test_end_ms: int
    bar_open_ts_ms: np.ndarray        # (B,) int64
    bar_close_ts_ms: np.ndarray       # (B,) int64
    ohlcv: np.ndarray                 # (B, S, 5) float64
    valid: np.ndarray                 # (B, S) bool
    funding_ts_ms: np.ndarray         # (F,) int64
    funding_rates: np.ndarray         # (F, S) float64
    signals: List[MarkovSignalEvent]
    benchmark_symbol: str = "BTCUSDT"
    bench_open_ts_ms: Optional[np.ndarray] = None
    bench_close_ts_ms: Optional[np.ndarray] = None
    bench_ohlcv: Optional[np.ndarray] = None

    def get_benchmark_warmup_and_test(self) -> Tuple[List[Candle], Dict[int, Candle]]:
        """Возвращает (warmup_bars <= test_start_ms, test_bars_by_close_ts > test_start_ms) для MarketSentinel."""
        warmup: List[Candle] = []
        test_map: Dict[int, Candle] = {}
        if self.bench_open_ts_ms is None or self.bench_close_ts_ms is None or self.bench_ohlcv is None:
            return warmup, test_map
        sym = self.benchmark_symbol
        for i in range(int(self.bench_open_ts_ms.shape[0])):
            o_ts = int(self.bench_open_ts_ms[i])
            c_ts = int(self.bench_close_ts_ms[i])
            r = self.bench_ohlcv[i]
            c = Candle(sym, o_ts, c_ts, float(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4]))
            if c_ts <= self.test_start_ms:
                warmup.append(c)
            else:
                test_map[c_ts] = c
        return warmup, test_map

    def get_warmup_candles(self) -> Dict[str, List[Candle]]:
        """Возвращает 4H свечи строго прогрева (close_ts_ms <= test_start_ms)."""
        out: Dict[str, List[Candle]] = {s: [] for s in self.symbols}
        for b in range(int(self.bar_close_ts_ms.shape[0])):
            c_ts = int(self.bar_close_ts_ms[b])
            if c_ts > self.test_start_ms:
                break
            o_ts = int(self.bar_open_ts_ms[b])
            for col, sym in enumerate(self.symbols):
                if not bool(self.valid[b, col]):
                    continue
                r = self.ohlcv[b, col]
                out[sym].append(Candle(sym, o_ts, c_ts, float(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4])))
        return out

    def get_signals_by_close_ts(self) -> Dict[int, List[MarkovSignalEvent]]:
        """Группирует прекомпилированные сигналы Маркова по метке закрытия бара close_ts_ms."""
        grouped: Dict[int, List[MarkovSignalEvent]] = {}
        for sig in self.signals:
            grouped.setdefault(int(sig.signal_ts_ms), []).append(sig)
        return grouped

    def save_npz(self, path: Path) -> None:
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        sym_to_col = {s: i for i, s in enumerate(self.symbols)}
        n_sig = len(self.signals)
        sig_ts = np.zeros(n_sig, dtype=np.int64)
        sig_sym = np.zeros(n_sig, dtype=np.int32)
        sig_side = np.zeros(n_sig, dtype=np.int8)
        sig_ref = np.zeros(n_sig, dtype=np.float64)
        sig_reg = np.zeros(n_sig, dtype=np.int8)
        sig_net = np.zeros(n_sig, dtype=np.float64)
        sig_pers = np.zeros(n_sig, dtype=np.float64)
        sig_conf = np.zeros(n_sig, dtype=np.float64)
        sig_vol = np.ones(n_sig, dtype=np.float64)
        sig_atr = np.full(n_sig, np.nan, dtype=np.float64)
        sig_er = np.full(n_sig, np.nan, dtype=np.float64)

        for i, s in enumerate(self.signals):
            sig_ts[i] = int(s.signal_ts_ms)
            sig_sym[i] = sym_to_col[s.symbol]
            sig_side[i] = 1 if s.side == "LONG" else -1
            sig_ref[i] = float(s.ref_price)
            sig_reg[i] = _REGIME_TO_CODE.get(s.regime_state, 1)
            sig_net[i] = float(s.net_score_ratio)
            sig_pers[i] = float(s.persistence_ratio)
            sig_conf[i] = float(s.confidence_multiplier)
            sig_vol[i] = float(s.volatility_multiplier)
            if s.entry_atr is not None:
                sig_atr[i] = float(s.entry_atr)
            if s.efficiency_ratio is not None:
                sig_er[i] = float(s.efficiency_ratio)

        b_open = self.bench_open_ts_ms if self.bench_open_ts_ms is not None else np.empty(0, dtype=np.int64)
        b_close = self.bench_close_ts_ms if self.bench_close_ts_ms is not None else np.empty(0, dtype=np.int64)
        b_ohlcv = self.bench_ohlcv if self.bench_ohlcv is not None else np.zeros((0, 5), dtype=np.float64)

        tmp = target.with_name(f"{target.stem}.tmp.npz")
        np.savez_compressed(
            tmp,
            meta_json=np.asarray(
                [
                    json.dumps(
                        {
                            "fingerprint": self.fingerprint,
                            "symbols": self.symbols,
                            "benchmark_symbol": self.benchmark_symbol,
                            "start_date": self.start_date,
                            "end_date": self.end_date,
                            "test_start_ms": self.test_start_ms,
                            "test_end_ms": self.test_end_ms,
                        }
                    )
                ],
                dtype="U4096",
            ),
            bar_open_ts_ms=self.bar_open_ts_ms,
            bar_close_ts_ms=self.bar_close_ts_ms,
            ohlcv=self.ohlcv,
            valid=self.valid,
            funding_ts_ms=self.funding_ts_ms,
            funding_rates=self.funding_rates,
            bench_open_ts_ms=b_open,
            bench_close_ts_ms=b_close,
            bench_ohlcv=b_ohlcv,
            sig_ts=sig_ts,
            sig_sym=sig_sym,
            sig_side=sig_side,
            sig_ref=sig_ref,
            sig_reg=sig_reg,
            sig_net=sig_net,
            sig_pers=sig_pers,
            sig_conf=sig_conf,
            sig_vol=sig_vol,
            sig_atr=sig_atr,
            sig_er=sig_er,
        )
        os.replace(tmp, target)

    @classmethod
    def load_npz(cls, path: Path) -> "PrecompiledBacktestContext":
        with np.load(path, allow_pickle=False) as z:
            meta = json.loads(str(z["meta_json"][0]))
            symbols = [str(s) for s in meta["symbols"]]
            sig_ts = z["sig_ts"].astype(np.int64)
            sig_sym = z["sig_sym"].astype(np.int32)
            sig_side = z["sig_side"].astype(np.int8)
            sig_ref = z["sig_ref"].astype(np.float64)
            sig_reg = z["sig_reg"].astype(np.int8)
            sig_net = z["sig_net"].astype(np.float64)
            sig_pers = z["sig_pers"].astype(np.float64)
            sig_conf = z["sig_conf"].astype(np.float64)
            sig_vol = z["sig_vol"].astype(np.float64) if "sig_vol" in z else np.ones_like(sig_conf)
            sig_atr = z["sig_atr"].astype(np.float64)
            sig_er = z["sig_er"].astype(np.float64)

            signals: List[MarkovSignalEvent] = []
            for i in range(int(sig_ts.shape[0])):
                side_str: SideType = "LONG" if int(sig_side[i]) > 0 else "SHORT"
                atr_v = None if np.isnan(sig_atr[i]) else float(sig_atr[i])
                er_v = None if np.isnan(sig_er[i]) else float(sig_er[i])
                signals.append(
                    MarkovSignalEvent(
                        symbol=symbols[int(sig_sym[i])],
                        side=side_str,
                        signal_ts_ms=int(sig_ts[i]),
                        ref_price=float(sig_ref[i]),
                        regime_state=_CODE_TO_REGIME.get(int(sig_reg[i]), "SIDEWAYS"),
                        net_score_ratio=float(sig_net[i]),
                        persistence_ratio=float(sig_pers[i]),
                        confidence_multiplier=float(sig_conf[i]),
                        entry_atr=atr_v,
                        efficiency_ratio=er_v,
                        volatility_multiplier=float(sig_vol[i]),
                    )
                )

            return cls(
                fingerprint=str(meta["fingerprint"]),
                symbols=symbols,
                start_date=str(meta["start_date"]),
                end_date=str(meta["end_date"]),
                test_start_ms=int(meta["test_start_ms"]),
                test_end_ms=int(meta["test_end_ms"]),
                bar_open_ts_ms=z["bar_open_ts_ms"].astype(np.int64),
                bar_close_ts_ms=z["bar_close_ts_ms"].astype(np.int64),
                ohlcv=z["ohlcv"].astype(np.float64),
                valid=z["valid"].astype(bool),
                funding_ts_ms=z["funding_ts_ms"].astype(np.int64),
                funding_rates=z["funding_rates"].astype(np.float64),
                signals=signals,
                benchmark_symbol=str(meta.get("benchmark_symbol", "BTCUSDT")),
                bench_open_ts_ms=z["bench_open_ts_ms"].astype(np.int64) if "bench_open_ts_ms" in z else None,
                bench_close_ts_ms=z["bench_close_ts_ms"].astype(np.int64) if "bench_close_ts_ms" in z else None,
                bench_ohlcv=z["bench_ohlcv"].astype(np.float64) if "bench_ohlcv" in z else None,
            )


class CausalGridPrecompiler:
    """
    Собирает единую каузальную матрицу 4H OHLCV + Funding + сигналы Маркова:
    - прогрев строго до test_start_ms (close_ts_ms <= test_start_ms);
    - сигналы Маркова прогоняются строго баром за баром тем же MarkovSignalEngine из MarioGridBot/CORE;
    - нулевой look-ahead: усечение будущих баров не меняет ни одного предшествующего сигнала.
    """

    @staticmethod
    def compile_from_bars(
        *,
        fingerprint: str,
        symbols: Sequence[str],
        start_date: str,
        end_date: str,
        test_start_ms: int,
        test_end_ms: int,
        warmup_bars_4h: Dict[str, List[Candle]],
        test_bars_4h: Dict[str, List[Candle]],
        raw_funding: Dict[str, Tuple[np.ndarray, np.ndarray]],
        markov_cfg: MarkovConfig,
        benchmark_symbol: str = "BTCUSDT",
        benchmark_bars_4h: Optional[Sequence[Candle]] = None,
    ) -> PrecompiledBacktestContext:
        clean_syms = [s.upper().strip() for s in symbols]
        n_syms = len(clean_syms)
        sym_to_col = {s: i for i, s in enumerate(clean_syms)}

        # 1. Собираем единую ось уникальных 4H баров (прогрев <= test_start_ms, тест >= test_start_ms)
        by_open: Dict[int, Dict[int, Candle]] = {}
        for sym in clean_syms:
            col = sym_to_col[sym]
            for c in warmup_bars_4h.get(sym, []):
                if c.close_ts_ms > test_start_ms:
                    raise ValueError(f"Look-ahead violation in warmup bar: {sym} close={c.close_ts_ms} > {test_start_ms}")
                by_open.setdefault(int(c.open_ts_ms), {})[col] = c
            for c in test_bars_4h.get(sym, []):
                if c.open_ts_ms < test_start_ms:
                    continue
                by_open.setdefault(int(c.open_ts_ms), {})[col] = c

        sorted_opens = sorted(by_open.keys())
        b_len = len(sorted_opens)
        bar_open = np.asarray(sorted_opens, dtype=np.int64)
        bar_close = bar_open + FOUR_H_MS
        ohlcv = np.zeros((b_len, n_syms, 5), dtype=np.float64)
        valid = np.zeros((b_len, n_syms), dtype=bool)

        for b_idx, o_ts in enumerate(sorted_opens):
            row_map = by_open[o_ts]
            for col, c in row_map.items():
                ohlcv[b_idx, col, 0] = c.open
                ohlcv[b_idx, col, 1] = c.high
                ohlcv[b_idx, col, 2] = c.low
                ohlcv[b_idx, col, 3] = c.close
                ohlcv[b_idx, col, 4] = c.volume
                valid[b_idx, col] = True

        # 2. Выравниваем реальный 8h Funding Rate на тестовое окно (округление вниз до секунды для совмещения монет)
        funding_map: Dict[int, Dict[int, float]] = {}
        for col, sym in enumerate(clean_syms):
            f_ts, f_rt = raw_funding.get(sym, (np.empty(0, dtype=np.int64), np.empty(0, dtype=np.float64)))
            for ts_v, rt_v in zip(f_ts.tolist(), f_rt.tolist()):
                if test_start_ms <= ts_v <= test_end_ms:
                    # Нормализация 00:00:00.009 -> точная граница часа (Binance fundingTs имеет +1..50ms джиттер)
                    aligned_ts = (int(ts_v) // 3_600_000) * 3_600_000
                    funding_map.setdefault(aligned_ts, {})[col] = float(rt_v)

        sorted_f_ts = sorted(funding_map.keys())
        f_len = len(sorted_f_ts)
        funding_ts_ms = np.asarray(sorted_f_ts, dtype=np.int64)
        funding_rates = np.zeros((f_len, n_syms), dtype=np.float64)
        for f_idx, f_t in enumerate(sorted_f_ts):
            for col, rt_v in funding_map[f_t].items():
                funding_rates[f_idx, col] = rt_v

        # 3. Строго каузальный прогон MarkovSignalEngine по всем барам (фиксируем сигналы только в тестовом окне)
        engine = MarkovSignalEngine(markov_cfg, clean_syms)
        signals: List[MarkovSignalEvent] = []
        for b_idx in range(b_len):
            o_ts = int(bar_open[b_idx])
            c_ts = int(bar_close[b_idx])
            for col, sym in enumerate(clean_syms):
                if not bool(valid[b_idx, col]):
                    continue
                r = ohlcv[b_idx, col]
                candle = Candle(sym, o_ts, c_ts, float(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4]))
                sig = engine.update_and_evaluate(sym, candle)
                if sig is not None and c_ts >= test_start_ms:
                    signals.append(sig)

        b_list = sorted(benchmark_bars_4h or [], key=lambda c: c.open_ts_ms)
        b_open = np.asarray([c.open_ts_ms for c in b_list], dtype=np.int64)
        b_close = np.asarray([c.close_ts_ms for c in b_list], dtype=np.int64)
        b_ohlcv = np.zeros((len(b_list), 5), dtype=np.float64)
        for i, c in enumerate(b_list):
            b_ohlcv[i] = (c.open, c.high, c.low, c.close, c.volume)

        return PrecompiledBacktestContext(
            fingerprint=fingerprint,
            symbols=clean_syms,
            start_date=start_date,
            end_date=end_date,
            test_start_ms=int(test_start_ms),
            test_end_ms=int(test_end_ms),
            bar_open_ts_ms=bar_open,
            bar_close_ts_ms=bar_close,
            ohlcv=ohlcv,
            valid=valid,
            funding_ts_ms=funding_ts_ms,
            funding_rates=funding_rates,
            signals=signals,
            benchmark_symbol=benchmark_symbol.upper().strip(),
            bench_open_ts_ms=b_open,
            bench_close_ts_ms=b_close,
            bench_ohlcv=b_ohlcv,
        )
