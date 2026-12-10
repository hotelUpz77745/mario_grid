# Path: MarioGridBot/tests/test_config_and_markov.py
# Role: Тесты строгой загрузки конфигов (['key'], _pct -> _ratio) и сигнального движка Маркова (00:00 UTC)

from __future__ import annotations

import copy
import os
import unittest
from pathlib import Path

os.environ["MARIOGRID_SILENT"] = "1"

from MarioGridBot.CORE.config_loader import BinanceFuturesConfig, StrictConfigLoader
from MarioGridBot.CORE.MARKOV.signal_engine import MarkovSignalEngine
from MarioGridBot.CORE.models import Candle


BOT_DIR = Path(__file__).resolve().parent.parent
APP_CFG_PATH = BOT_DIR / "CFG" / "app.json"
STRATEGIES_DIR = BOT_DIR / "CFG" / "strategies"


class TestStrictConfigAndMarkov(unittest.TestCase):
    def test_load_app_and_all_five_passports(self) -> None:
        app_cfg = StrictConfigLoader.read_json(APP_CFG_PATH)
        bf_cfg = BinanceFuturesConfig.from_dict(app_cfg["binance_futures"])
        self.assertAlmostEqual(bf_cfg.taker_fee_rate, 0.0005, places=8)
        self.assertAlmostEqual(bf_cfg.maker_fee_rate, 0.0002, places=8)
        self.assertAlmostEqual(bf_cfg.min_notional_safety_ratio, 0.05, places=8)

        slot_cfg = app_cfg["active_strategies"]["markov_grid_main"]
        expected_passports = [
            "markov_grid_arith_static.json",
            "markov_grid_arith_markov_strength.json",
            "markov_grid_arith_vpvr.json",
            "markov_grid_arith_hybrid.json",
            "markov_grid_fibo_custom.json",
            "markov_grid_arith_vpvr_mario_r15.json",
            "markov_grid_arith_vpvr_er25_hedge.json",
        ]
        for fname in expected_passports:
            p = StrictConfigLoader.load_strategy_passport(STRATEGIES_DIR / fname, "test_slot", slot_cfg)
            self.assertEqual(len(p.symbols), 14)
            self.assertAlmostEqual(p.markov.min_edge_ratio, 0.15, places=8)
            self.assertAlmostEqual(p.grid.arithmetic_step_ratio, 0.012, places=8)
            self.assertEqual(p.sizing.mode, "risk_parity_grid")
            self.assertEqual(p.market_sentinel.benchmark_symbol, "BTCUSDT")
            if fname == "markov_grid_arith_vpvr_er25_hedge.json":
                self.assertTrue(p.hedge_mode)
                self.assertFalse(p.market_sentinel.enabled)
                self.assertIsNone(p.markov.target_atr_pct_ratio)
                self.assertAlmostEqual(p.markov.min_efficiency_ratio or 0.0, 0.25, places=8)
                self.assertTrue(p.portfolio_risk.enabled)
                self.assertTrue(p.portfolio_risk.funding_guard_enabled)
                self.assertIsNone(p.portfolio_risk.max_same_side_grids)
            else:
                self.assertTrue(p.market_sentinel.enabled)
            if fname == "markov_grid_arith_vpvr_mario_r15.json":
                self.assertTrue(p.portfolio_risk.enabled)
                self.assertEqual(p.portfolio_risk.max_same_side_grids, 5)
                self.assertIsNone(p.portfolio_risk.max_portfolio_risk_ratio)
                self.assertAlmostEqual(p.markov.vol_max_multiplier, 1.0, places=8)

    def test_missing_key_raises_key_error(self) -> None:
        app_cfg = StrictConfigLoader.read_json(APP_CFG_PATH)
        broken_bf = copy.deepcopy(app_cfg["binance_futures"])
        del broken_bf["taker_fee_pct"]
        with self.assertRaises(KeyError):
            BinanceFuturesConfig.from_dict(broken_bf)

    def test_markov_engine_emits_long_and_short_on_daily_cadence(self) -> None:
        app_cfg = StrictConfigLoader.read_json(APP_CFG_PATH)
        slot_cfg = app_cfg["active_strategies"]["markov_grid_main"]
        passport = StrictConfigLoader.load_strategy_passport(
            STRATEGIES_DIR / "markov_grid_arith_static.json", "slot1", slot_cfg
        )
        engine = MarkovSignalEngine(passport.markov, ["SOLUSDT"])

        # Генерируем 80 дней по 6 свечей 4H: сначала плавный рост (BULL), затем резкий спад (BEAR)
        bar_ms = 4 * 3_600_000
        ts = 1_700_000_000_000 - (1_700_000_000_000 % 86_400_000)
        price = 100.0
        long_signals = []
        short_signals = []

        for day in range(95):
            for b in range(6):
                open_px = price
                if day < 45:
                    price *= 1.004  # устойчивый рост
                elif day < 55:
                    price *= 1.0002  # плато
                else:
                    price *= 0.994  # устойчивое падение
                c = Candle(
                    symbol="SOLUSDT",
                    open_ts_ms=ts,
                    close_ts_ms=ts + bar_ms,
                    open=open_px,
                    high=max(open_px, price) * 1.001,
                    low=min(open_px, price) * 0.999,
                    close=price,
                    volume=1000.0,
                )
                sig = engine.update_and_evaluate("SOLUSDT", c)
                if sig is not None:
                    # Проверяем, что сигнал приходит строго один раз в UTC-сутки (первая 4H свеча нового дня)
                    self.assertEqual(b, 0)
                    if sig.side == "LONG":
                        long_signals.append(sig)
                    else:
                        short_signals.append(sig)
                ts += bar_ms

        self.assertGreater(len(long_signals), 0, "Expected LONG signals in sustained uptrend")
        self.assertGreater(len(short_signals), 0, "Expected SHORT signals in sustained downtrend")
        self.assertGreaterEqual(long_signals[0].net_score_ratio, passport.markov.min_edge_ratio)
        self.assertLessEqual(short_signals[-1].net_score_ratio, -passport.markov.min_edge_ratio)


if __name__ == "__main__":
    unittest.main()
