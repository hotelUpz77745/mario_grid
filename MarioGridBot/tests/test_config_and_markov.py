# Path: MarioGridBot/tests/test_config_and_markov.py
# Role: Тесты строгой загрузки конфигов (['key'], _pct -> _ratio) и сигнального движка Маркова (00:00 UTC)

from __future__ import annotations

import copy
import os
import unittest
from pathlib import Path

os.environ["MARIOGRID_SILENT"] = "1"

from MarioGridBot.CORE.config_loader import BinanceFuturesConfig, OrderPlacementConfig, StrictConfigLoader
from MarioGridBot.CORE.MARKOV.signal_engine import MarkovSignalEngine
from MarioGridBot.CORE.models import Candle


BOT_DIR = Path(__file__).resolve().parent.parent
APP_CFG_PATH = BOT_DIR / "CFG" / "app.json"
STRATEGIES_DIR = BOT_DIR / "CFG" / "strategies"


class TestStrictConfigAndMarkov(unittest.TestCase):
    def test_load_app_and_champion_passport(self) -> None:
        app_cfg = StrictConfigLoader.read_json(APP_CFG_PATH)
        bf_cfg = BinanceFuturesConfig.from_dict(app_cfg["binance_futures"])
        self.assertAlmostEqual(bf_cfg.taker_fee_rate, 0.0005, places=8)
        self.assertAlmostEqual(bf_cfg.maker_fee_rate, 0.0002, places=8)
        self.assertAlmostEqual(bf_cfg.min_notional_safety_ratio, 0.05, places=8)

        slot_cfg = app_cfg["active_strategies"]["markov_grid_main"]
        json_files = sorted(p.name for p in STRATEGIES_DIR.glob("*.json"))
        self.assertEqual(json_files, ["atr_grid_5x30_curpx_r3d.json"])

        p = StrictConfigLoader.load_strategy_passport(
            STRATEGIES_DIR / "atr_grid_5x30_curpx_r3d.json", "test_slot", slot_cfg
        )
        self.assertEqual(len(p.symbols), 14)
        self.assertTrue(p.hedge_mode)
        self.assertAlmostEqual(p.markov.min_edge_ratio, 0.15, places=8)
        self.assertAlmostEqual(p.markov.min_efficiency_ratio or 0.0, 0.25, places=8)
        self.assertIsNone(p.markov.target_atr_pct_ratio)
        self.assertEqual(p.grid.mode, "atr_range")
        self.assertAlmostEqual(p.grid.sl_atr_mult, 5.0, places=8)
        self.assertAlmostEqual(p.grid.tp_atr_mult, 30.0, places=8)
        self.assertAlmostEqual(p.grid.target_step_ratio, 0.0175, places=8)
        self.assertAlmostEqual(p.grid.min_step_ratio, 0.015, places=8)
        self.assertAlmostEqual(p.grid.max_step_ratio, 0.02, places=8)
        self.assertEqual(p.grid.max_total_intervals, 35)
        self.assertEqual(p.grid.atr_cap_mode, "cap_sl_pct")
        self.assertAlmostEqual(p.grid.max_sl_span_ratio, 0.30, places=8)
        self.assertAlmostEqual(p.grid.max_tp_span_ratio or 0.0, 0.50, places=8)
        self.assertEqual(p.grid.rebuild_interval_days, 3)
        self.assertEqual(p.grid.rebuild_anchor_mode, "current_price")
        self.assertEqual(p.grid.max_active_limit_orders_per_side, 5)
        self.assertTrue(p.grid.sl_ratchet_only)
        self.assertTrue(p.grid.rebuy_on_unload_fill)
        pl_cfg = OrderPlacementConfig.from_dict(app_cfg["order_placement"])
        self.assertEqual(pl_cfg.batch_chunk_size, 1)
        self.assertAlmostEqual(pl_cfg.rate_limit_retry_delay_sec, 0.02, places=6)
        self.assertEqual(p.sizing.mode, "reinvest_risk_parity_grid")
        self.assertAlmostEqual(p.sizing.risk_per_trade_equity_ratio or 0.0, 0.025, places=8)
        self.assertAlmostEqual(p.sizing.risk_per_trade_usd, 25.0, places=8)
        self.assertAlmostEqual(p.sizing.risk_min_notional_usd, 100.0, places=8)
        self.assertAlmostEqual(p.sizing.risk_max_notional_usd, 1_000.0, places=8)
        self.assertFalse(p.market_sentinel.enabled)
        self.assertTrue(p.portfolio_risk.enabled)
        self.assertTrue(p.portfolio_risk.funding_guard_enabled)
        self.assertEqual(p.portfolio_risk.max_same_side_grids, 5)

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
            STRATEGIES_DIR / "atr_grid_5x30_curpx_r3d.json", "slot1", slot_cfg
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

    def test_tier2_slot_loads_same_champion_passport_with_zero_symbol_overlap(self) -> None:
        app_cfg = StrictConfigLoader.read_json(APP_CFG_PATH)
        paper_cfg_path = BOT_DIR.parent / "MarioGridPaper" / "CFG" / "app_paper.json"
        paper_cfg = StrictConfigLoader.read_json(paper_cfg_path)

        main_slot = app_cfg["active_strategies"]["markov_grid_main"]
        tier2_slot = app_cfg["active_strategies"]["markov_grid_tier2"]
        paper_tier2_slot = paper_cfg["active_strategies"]["markov_grid_paper_tier2"]

        self.assertEqual(tier2_slot["passport"], main_slot["passport"])
        self.assertEqual(paper_tier2_slot["passport"], main_slot["passport"])

        p_main = StrictConfigLoader.load_strategy_passport(
            STRATEGIES_DIR / str(main_slot["passport"]), "markov_grid_main", main_slot
        )
        p_tier2 = StrictConfigLoader.load_strategy_passport(
            STRATEGIES_DIR / str(tier2_slot["passport"]), "markov_grid_tier2", tier2_slot
        )
        p_paper_t2 = StrictConfigLoader.load_strategy_passport(
            STRATEGIES_DIR / str(paper_tier2_slot["passport"]), "markov_grid_paper_tier2", paper_tier2_slot
        )

        self.assertEqual(len(p_tier2.symbols), 9)
        self.assertEqual(p_tier2.symbols, p_paper_t2.symbols)
        self.assertEqual(set(p_main.symbols) & set(p_tier2.symbols), set())
        self.assertAlmostEqual(p_tier2.sizing.risk_per_trade_equity_ratio or 0.0, 0.012, places=8)
        self.assertAlmostEqual(p_tier2.sizing.risk_min_notional_usd, 60.0, places=8)
        self.assertEqual(p_tier2.max_open_grids, 10)


if __name__ == "__main__":
    unittest.main()
