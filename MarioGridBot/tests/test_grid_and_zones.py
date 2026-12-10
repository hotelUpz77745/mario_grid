# Path: MarioGridBot/tests/test_grid_and_zones.py
# Role: Тесты 5 стратегий ZoneRatioResolver (вкл. VPVR/PVVR), Arithmetic/Custom Fibonacci GridBuilder, 3 режимов сайзинга и GridValidator

from __future__ import annotations

import os
import unittest
from pathlib import Path

os.environ["MARIOGRID_SILENT"] = "1"

from MarioGridBot.CORE.config_loader import SizingConfig, StrictConfigLoader, ZoneRatioConfig
from MarioGridBot.CORE.GRID.grid_builder import GridBuilderFactory, GridCapitalSizer
from MarioGridBot.CORE.GRID.grid_validator import GridValidator
from MarioGridBot.CORE.GRID.zone_ratio_resolver import ZoneRatioResolverFactory, compute_ohlcv_vpvr
from MarioGridBot.CORE.models import Candle, MarkovSignalEvent
from MarioGridBot.CORE.spec_manager import SpecManager


BOT_DIR = Path(__file__).resolve().parent.parent
APP_CFG_PATH = BOT_DIR / "CFG" / "app.json"
STRATEGIES_DIR = BOT_DIR / "CFG" / "strategies"


def _make_spec_manager() -> SpecManager:
    return SpecManager(
        specs_cfg={
            "SOLUSDT": {"tick_size": "0.01", "step_size": "0.01", "min_qty": "0.01", "min_notional_usd": 5.0},
            "ETHUSDT": {"tick_size": "0.01", "step_size": "0.001", "min_qty": "0.001", "min_notional_usd": 20.0},
        }
    )


def _make_candles_with_high_volume_band(low_band: float, high_band: float, count: int = 120) -> list[Candle]:
    bars: list[Candle] = []
    ts = 1_700_000_000_000
    for i in range(count):
        # 70% объёма сконцентрировано в диапазоне [low_band..high_band] (100..110), редкие хвосты 90..125
        if i % 5 == 0:
            lo, hi, vol = 90.0, 96.0, 100.0
        elif i % 5 == 4:
            lo, hi, vol = 116.0, 125.0, 100.0
        else:
            lo, hi, vol = low_band, high_band, 2000.0
        mid = (lo + hi) * 0.5
        bars.append(Candle("SOLUSDT", ts, ts + 14_400_000, lo, hi, lo, mid, vol))
        ts += 14_400_000
    return bars


class TestGridAndZones(unittest.TestCase):
    def setUp(self) -> None:
        self.app_cfg = StrictConfigLoader.read_json(APP_CFG_PATH)
        self.slot_cfg = self.app_cfg["active_strategies"]["markov_grid_main"]
        self.specs = _make_spec_manager()

    def _sig(self, side: str = "LONG", net_score: float = 0.5, pers: float = 0.85) -> MarkovSignalEvent:
        return MarkovSignalEvent(
            symbol="SOLUSDT",
            side=side,  # type: ignore[arg-type]
            signal_ts_ms=1_700_000_000_000,
            ref_price=100.0,
            regime_state="BULL" if side == "LONG" else "BEAR",
            net_score_ratio=net_score if side == "LONG" else -net_score,
            persistence_ratio=pers,
            confidence_multiplier=1.0,
            entry_atr=2.0,
            efficiency_ratio=0.35,
        )

    def test_zone_ratio_resolvers_all_modes_including_vpvr(self) -> None:
        bars = _make_candles_with_high_volume_band(100.0, 110.0, 120)
        vpvr = compute_ohlcv_vpvr(bars, num_bins=24, value_area_ratio=0.70)
        self.assertIsNotNone(vpvr)
        assert vpvr is not None
        self.assertGreaterEqual(vpvr["poc"], 99.0)
        self.assertLessEqual(vpvr["poc"], 111.0)

        passport = StrictConfigLoader.load_strategy_passport(
            STRATEGIES_DIR / "markov_grid_arith_vpvr.json", "s1", self.slot_cfg
        )
        vpvr_resolver = ZoneRatioResolverFactory.create(passport.zone_ratio)

        # LONG ниже VAL (93.0) должен получить большую долю разгрузки вверх, чем LONG выше VAH (122.0)
        res_discount = vpvr_resolver.resolve("LONG", 93.0, self._sig("LONG"), bars)
        res_overbought = vpvr_resolver.resolve("LONG", 122.0, self._sig("LONG"), bars)
        self.assertGreater(res_discount.unload_zone_ratio, res_overbought.unload_zone_ratio)

        # Зеркально для SHORT: выше VAH (122.0) > ниже VAL (93.0)
        res_s_top = vpvr_resolver.resolve("SHORT", 122.0, self._sig("SHORT"), bars)
        res_s_bot = vpvr_resolver.resolve("SHORT", 93.0, self._sig("SHORT"), bars)
        self.assertGreater(res_s_top.unload_zone_ratio, res_s_bot.unload_zone_ratio)

        # Markov strength: сильный тренд даёт большую долю разгрузки, чем слабый
        p_ms = StrictConfigLoader.load_strategy_passport(
            STRATEGIES_DIR / "markov_grid_arith_markov_strength.json", "s2", self.slot_cfg
        )
        ms_res = ZoneRatioResolverFactory.create(p_ms.zone_ratio)
        r_strong = ms_res.resolve("LONG", 105.0, self._sig("LONG", net_score=0.7, pers=0.9), bars)
        r_weak = ms_res.resolve("LONG", 105.0, self._sig("LONG", net_score=0.16, pers=0.5), bars)
        self.assertGreater(r_strong.unload_zone_ratio, r_weak.unload_zone_ratio)

        # Hybrid лежит строго в границах [min, max]
        p_hyb = StrictConfigLoader.load_strategy_passport(
            STRATEGIES_DIR / "markov_grid_arith_hybrid.json", "s3", self.slot_cfg
        )
        hyb_res = ZoneRatioResolverFactory.create(p_hyb.zone_ratio).resolve("LONG", 105.0, self._sig("LONG"), bars)
        self.assertGreaterEqual(hyb_res.unload_zone_ratio, p_hyb.zone_ratio.min_unload_zone_ratio)
        self.assertLessEqual(hyb_res.unload_zone_ratio, p_hyb.zone_ratio.max_unload_zone_ratio)

    def test_arithmetic_builder_long_short_and_sl_gap(self) -> None:
        passport = StrictConfigLoader.load_strategy_passport(
            STRATEGIES_DIR / "markov_grid_arith_static.json", "s1", self.slot_cfg
        )
        sizer = GridCapitalSizer(passport.sizing)
        builder = GridBuilderFactory.create(passport.grid, sizer, self.specs)
        validator = GridValidator(self.specs, min_notional_safety_ratio=0.05)

        for side in ("LONG", "SHORT"):
            bp = builder.build("SOLUSDT", side, 100.0, 0.625, "static", 1000.0, 1.0)  # type: ignore[arg-type]
            self.assertIsNotNone(bp)
            assert bp is not None
            self.assertTrue(validator.validate(bp).ok)
            # 8 интервалов = 9 ценовых точек
            self.assertEqual(len(bp.levels), 9)
            # SL с +1 шагом сетки за внешним краем закупки (шаг = 1.2)
            if side == "LONG":
                self.assertAlmostEqual(bp.stop_loss_price, bp.lower_price - 1.2, places=2)
                unload_cnt = sum(1 for l in bp.levels if l.role == "UNLOAD")
                self.assertEqual(unload_cnt, 5)  # 62.5% из 8 = 5 уровней вверх, 3 вниз
                self.assertAlmostEqual(bp.initial_entry_qty, unload_cnt * bp.single_level_qty, places=6)
            else:
                self.assertAlmostEqual(bp.stop_loss_price, bp.upper_price + 1.2, places=2)
                unload_cnt = sum(1 for l in bp.levels if l.role == "UNLOAD")
                self.assertEqual(unload_cnt, 5)
                self.assertAlmostEqual(bp.initial_entry_qty, unload_cnt * bp.single_level_qty, places=6)

    def test_custom_fibonacci_builder_and_risk_parity_exact_math(self) -> None:
        passport = StrictConfigLoader.load_strategy_passport(
            STRATEGIES_DIR / "markov_grid_fibo_custom.json", "s_fibo", self.slot_cfg
        )
        sizer = GridCapitalSizer(passport.sizing)
        builder = GridBuilderFactory.create(passport.grid, sizer, self.specs)
        validator = GridValidator(self.specs, min_notional_safety_ratio=0.05)

        bp = builder.build("SOLUSDT", "LONG", 100.0, 0.55, "static", 1000.0, 1.0)
        self.assertIsNotNone(bp)
        assert bp is not None
        self.assertTrue(validator.validate(bp).ok)
        # 4 acc + 1 anchor + 4 unload = 9 уровней
        self.assertEqual(len(bp.levels), 9)
        self.assertEqual(bp.anchor_index, 4)
        # Проверяем точный убыток на SL при полном наборе всех закупочных уровней (~$25 риск)
        loss_at_sl = bp.initial_entry_qty * (bp.entry_price - bp.stop_loss_price)
        for lvl in bp.levels:
            if lvl.role == "ACCUMULATE":
                loss_at_sl += lvl.base_qty * (lvl.price - bp.stop_loss_price)
        # Учитываем возможный кламп risk_min_notional_usd..risk_max_notional_usd
        self.assertGreater(loss_at_sl, 15.0)
        self.assertLess(loss_at_sl, 40.0)

    def test_validator_rejects_min_notional_violation_on_eth(self) -> None:
        small_sizing = SizingConfig(
            mode="fixed",
            fixed_notional_usd=50.0,  # 50 / 8 = 6.25 USDT < ETH minNotional 20 USDT!
            fixed_apply_multipliers=False,
            reinvest_notional_equity_ratio=0.1,
            reinvest_apply_multipliers=False,
            risk_per_trade_usd=10.0,
            risk_per_trade_equity_ratio=None,
            risk_min_notional_usd=50.0,
            risk_max_notional_usd=200.0,
            risk_apply_multipliers=False,
        )
        passport = StrictConfigLoader.load_strategy_passport(
            STRATEGIES_DIR / "markov_grid_arith_static.json", "s1", self.slot_cfg
        )
        builder = GridBuilderFactory.create(passport.grid, GridCapitalSizer(small_sizing), self.specs)
        validator = GridValidator(self.specs, min_notional_safety_ratio=0.05)
        bp = builder.build("ETHUSDT", "LONG", 3000.0, 0.5, "static", 1000.0, 1.0)
        self.assertIsNotNone(bp)
        assert bp is not None
        val = validator.validate(bp)
        self.assertFalse(val.ok)
        self.assertTrue(any("minNotional" in err for err in val.errors))


if __name__ == "__main__":
    unittest.main()
