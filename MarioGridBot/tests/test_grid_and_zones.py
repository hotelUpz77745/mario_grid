# Path: MarioGridBot/tests/test_grid_and_zones.py
# Role: Тесты ATR-диапазонного билдера (3 политики высокого ATR, 2:4 R:R, сайзинг) и 3-дневного GridRangeRebuilder (current_price/entry_price, храповик SL, риск-лимит)

from __future__ import annotations

import dataclasses
import os
import unittest
from pathlib import Path

os.environ["MARIOGRID_SILENT"] = "1"

from MarioGridBot.CORE.config_loader import SizingConfig, StrictConfigLoader
from MarioGridBot.CORE.GRID.grid_builder import GridBuilderFactory, GridCapitalSizer
from MarioGridBot.CORE.GRID.grid_rebuilder import GridRangeRebuilder, MS_PER_DAY
from MarioGridBot.CORE.GRID.grid_validator import GridValidator
from MarioGridBot.CORE.models import GridPositionState, PositionLifecycleState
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


class TestAtrGridBuilderAndRebuilder(unittest.TestCase):
    def setUp(self) -> None:
        self.app_cfg = StrictConfigLoader.read_json(APP_CFG_PATH)
        self.slot_cfg = self.app_cfg["active_strategies"]["markov_grid_main"]
        self.specs = _make_spec_manager()

    def _load_2x4_passport(self, **grid_overrides):
        base = StrictConfigLoader.load_strategy_passport(
            STRATEGIES_DIR / "atr_grid_5x30_curpx_r3d.json", "s1", self.slot_cfg
        )
        kw = {
            "sl_atr_mult": 2.0,
            "tp_atr_mult": 4.0,
            "target_step_ratio": 0.01,
            "min_step_ratio": 0.01,
            "max_step_ratio": 0.02,
            "max_sl_span_ratio": 0.15,
        }
        kw.update(grid_overrides)
        return dataclasses.replace(base, grid=dataclasses.replace(base.grid, **kw))

    def test_atr_builder_2x4_geometry_and_risk_parity_long_short(self) -> None:
        passport = self._load_2x4_passport()
        builder = GridBuilderFactory.create(passport.grid, GridCapitalSizer(passport.sizing), self.specs, 0.05)
        validator = GridValidator(self.specs, min_notional_safety_ratio=0.05)

        # ATR=2.0 при цене 100.0 -> sl_span=4% (SL=96/104), tp_span=8% (edge=108/92), target_step=1%
        for side in ("LONG", "SHORT"):
            bp = builder.build("SOLUSDT", side, 100.0, 2.0, 1000.0, 1.0)  # type: ignore[arg-type]
            self.assertIsNotNone(bp)
            assert bp is not None
            self.assertTrue(validator.validate(bp).ok)
            acc_cnt = sum(1 for l in bp.levels if l.role == "ACCUMULATE")
            unl_cnt = sum(1 for l in bp.levels if l.role == "UNLOAD")
            # 4% SL с зазором 1 шаг -> 3 уровня закупки; 8% TP -> 8 уровней разгрузки
            self.assertEqual(acc_cnt, 3)
            self.assertEqual(unl_cnt, 8)
            self.assertAlmostEqual(bp.initial_entry_qty, unl_cnt * bp.single_level_qty, places=6)
            if side == "LONG":
                self.assertAlmostEqual(bp.stop_loss_price, 96.0, places=2)
                self.assertAlmostEqual(bp.upper_price, 108.0, places=2)
                self.assertGreater(bp.lower_price, bp.stop_loss_price)
            else:
                self.assertAlmostEqual(bp.stop_loss_price, 104.0, places=2)
                self.assertAlmostEqual(bp.lower_price, 92.0, places=2)
                self.assertLess(bp.upper_price, bp.stop_loss_price)
            # Точный риск до SL близок к текущему risk_per_trade_equity_pct от equity=$1000
            target_risk_usd = 1000.0 * (passport.sizing.risk_per_trade_equity_ratio or 0.015)
            self.assertGreater(bp.initial_sl_risk_usd, target_risk_usd * 0.65)
            self.assertLess(bp.initial_sl_risk_usd, target_risk_usd * 1.40)

    def test_three_high_atr_cap_policies(self) -> None:
        # Экстремальный ATR = 12.0 при цене 100.0 -> raw SL = 24%, raw TP = 48%
        p_cap = self._load_2x4_passport(atr_cap_mode="cap_sl_pct", max_sl_span_ratio=0.15)
        bp_cap = GridBuilderFactory.create(p_cap.grid, GridCapitalSizer(p_cap.sizing), self.specs, 0.05).build(
            "SOLUSDT", "LONG", 100.0, 12.0, 1000.0, 1.0
        )
        assert bp_cap is not None
        # cap_sl_pct режет SL ровно до 15% (85.0) и пропорционально сохраняет TP = 30% (130.0)
        self.assertAlmostEqual(bp_cap.stop_loss_price, 85.0, places=2)
        self.assertAlmostEqual(bp_cap.upper_price, 130.0, places=2)

        # auto_widen_step на ETH ($20 minNotional) с малым бюджетом $100 укрупняет шаг и проходит валидацию
        small_sz = SizingConfig("fixed", 100.0, False, 0.1, False, 10.0, None, 100.0, 200.0, False)
        p_widen = self._load_2x4_passport(atr_cap_mode="auto_widen_step")
        bp_widen = GridBuilderFactory.create(p_widen.grid, GridCapitalSizer(small_sz), self.specs, 0.05).build(
            "ETHUSDT", "LONG", 3000.0, 300.0, 1000.0, 1.0
        )
        assert bp_widen is not None
        self.assertAlmostEqual(bp_widen.stop_loss_price, 2400.0, places=2)  # 2*ATR=20% без подрезки
        self.assertTrue(GridValidator(self.specs, 0.05).validate(bp_widen).ok)
        self.assertLessEqual(len(bp_widen.levels) - 1, 5)

        # strict_skip на том же малом бюджете $100 не укрупняет шаг и отбраковывается GridValidator
        p_strict = self._load_2x4_passport(atr_cap_mode="strict_skip")
        bp_strict = GridBuilderFactory.create(p_strict.grid, GridCapitalSizer(small_sz), self.specs, 0.05).build(
            "ETHUSDT", "LONG", 3000.0, 300.0, 1000.0, 1.0
        )
        assert bp_strict is not None
        val_s = GridValidator(self.specs, 0.05).validate(bp_strict)
        self.assertFalse(val_s.ok)
        self.assertTrue(any("minNotional" in err for err in val_s.errors))

    def test_rebuilder_current_price_ratchet_and_risk_cap(self) -> None:
        p_cur = self._load_2x4_passport(rebuild_anchor_mode="current_price")
        builder = GridBuilderFactory.create(p_cur.grid, GridCapitalSizer(p_cur.sizing), self.specs, 0.05)
        rebuilder = GridRangeRebuilder(p_cur.grid, self.specs, 0.05, 1e-8)

        t0 = 1_700_000_000_000
        bp = builder.build("SOLUSDT", "LONG", 100.0, 2.0, 1000.0, 1.0)
        assert bp is not None
        st = GridPositionState(symbol="SOLUSDT", side="LONG")
        st.apply_opened_grid(
            fill_px=100.0, fill_qty=bp.initial_entry_qty, allocated_notional_usd=bp.allocated_notional_usd,
            grid_mode=bp.grid_mode, atr_cap_mode=bp.atr_cap_mode, entry_atr=2.0,
            initial_sl_risk_usd=bp.initial_sl_risk_usd, lower_price=bp.lower_price, upper_price=bp.upper_price,
            stop_loss_price=bp.stop_loss_price, anchor_index=bp.anchor_index, single_level_qty=bp.single_level_qty,
            levels=bp.levels, entry_fee_usd=0.1, opened_ts_ms=t0,
        )
        st.lifecycle = PositionLifecycleState.ACTIVE

        # Раньше 3 дней ребилд не срабатывает
        self.assertEqual(rebuilder.plan_rebuild(st, 104.0, 3.0, t0 + 2 * MS_PER_DAY).action, "SKIP")

        # Через 3 дня: цена ушла вниз к 98, ATR расширился до 5.0 -> с sl_ratchet_only=True SL НЕ опускается ниже 96.0!
        plan_ratchet = rebuilder.plan_rebuild(st, 98.0, 5.0, t0 + 3 * MS_PER_DAY)
        self.assertEqual(plan_ratchet.action, "REBUILD")
        self.assertGreaterEqual(plan_ratchet.stop_loss_price, 96.0)
        # Суммарный объём разгрузки точно равен текущему остатку position_qty
        unl_sum = sum(l.order_qty for l in plan_ratchet.levels if l.role == "UNLOAD")
        self.assertAlmostEqual(unl_sum, st.position_qty, places=2)
        # Суммарный риск позы + новых уровней закупки не превышает initial_sl_risk_usd * (1 + 2%)
        acc_risk = sum(max(0.0, l.price - plan_ratchet.stop_loss_price) * l.order_qty for l in plan_ratchet.levels if l.role == "ACCUMULATE")
        pos_risk = max(0.0, (st.avg_entry_price or 100.0) - plan_ratchet.stop_loss_price) * st.position_qty
        self.assertLessEqual(pos_risk + acc_risk, bp.initial_sl_risk_usd * 1.021)

        # Цена выросла до 108, ATR=2.0 -> SL подтягивается вверх к 104.0 (в прибыль!)
        plan_up = rebuilder.plan_rebuild(st, 108.0, 2.0, t0 + 3 * MS_PER_DAY)
        self.assertEqual(plan_up.action, "REBUILD")
        self.assertAlmostEqual(plan_up.stop_loss_price, 104.0, places=2)

    def test_rebuilder_entry_price_mode_and_close_tp_sl(self) -> None:
        p_ent = self._load_2x4_passport(rebuild_anchor_mode="entry_price")
        builder = GridBuilderFactory.create(p_ent.grid, GridCapitalSizer(p_ent.sizing), self.specs, 0.05)
        rebuilder = GridRangeRebuilder(p_ent.grid, self.specs, 0.05, 1e-8)

        t0 = 1_700_000_000_000
        bp = builder.build("SOLUSDT", "LONG", 100.0, 2.0, 1000.0, 1.0)
        assert bp is not None
        st = GridPositionState(symbol="SOLUSDT", side="LONG")
        st.apply_opened_grid(
            fill_px=100.0, fill_qty=bp.initial_entry_qty, allocated_notional_usd=bp.allocated_notional_usd,
            grid_mode=bp.grid_mode, atr_cap_mode=bp.atr_cap_mode, entry_atr=2.0,
            initial_sl_risk_usd=bp.initial_sl_risk_usd, lower_price=bp.lower_price, upper_price=bp.upper_price,
            stop_loss_price=bp.stop_loss_price, anchor_index=bp.anchor_index, single_level_qty=bp.single_level_qty,
            levels=bp.levels, entry_fee_usd=0.1, opened_ts_ms=t0,
        )
        st.lifecycle = PositionLifecycleState.ACTIVE

        # ATR сжался до 1.0 (новый TP вокруг entry=100 -> 104.0), текущая цена 105.0 -> CLOSE_TP!
        p_tp = rebuilder.plan_rebuild(st, 105.0, 1.0, t0 + 3 * MS_PER_DAY)
        self.assertEqual(p_tp.action, "CLOSE_TP")

        # Цена 95.0 <= SL 96.0 -> CLOSE_SL!
        p_sl = rebuilder.plan_rebuild(st, 95.0, 2.0, t0 + 3 * MS_PER_DAY)
        self.assertEqual(p_sl.action, "CLOSE_SL")

        # Внутри коридора (cur_px=102.0, ATR=2.5 -> TP=110.0) -> REBUILD с ползунком строго в 102.0 (0 маркетабельных лимиток)
        p_mid = rebuilder.plan_rebuild(st, 102.0, 2.5, t0 + 3 * MS_PER_DAY)
        self.assertEqual(p_mid.action, "REBUILD")
        self.assertAlmostEqual(p_mid.levels[p_mid.cur_grid_index].price, 102.0, places=2)
        for lvl in p_mid.levels:
            if lvl.role == "ACCUMULATE":
                self.assertLess(lvl.price, 102.0)
            elif lvl.role == "UNLOAD":
                self.assertGreater(lvl.price, 102.0)

    def test_reinvest_risk_parity_grid_scales_bounds_with_equity(self) -> None:
        import copy

        slot_copy = copy.deepcopy(self.slot_cfg)
        slot_copy["sizing"]["mode"] = "reinvest_risk_parity_grid"
        p_rrpg = StrictConfigLoader.load_strategy_passport(
            STRATEGIES_DIR / "atr_grid_5x30_curpx_r3d.json", "rrpg", slot_copy
        )
        self.assertEqual(p_rrpg.sizing.mode, "reinvest_risk_parity_grid")
        sizer = GridCapitalSizer(p_rrpg.sizing)

        # unit_loss = 0.01 (малый SL) -> при $1,000 clamp max $1,000; при $15,000 clamp max $15,000 (вместо $1k!)
        n_start = sizer.compute_grid_notional_usd(1000.0, 1.0, 100.0, 99.0, 1.0, [])
        n_15k = sizer.compute_grid_notional_usd(15000.0, 1.0, 100.0, 99.0, 1.0, [])
        self.assertAlmostEqual(n_start, 1000.0, places=4)
        self.assertAlmostEqual(n_15k, 15000.0, places=4)

        # При просадке до $500 и широком SL (unit_loss=0.50 -> raw $25) clamp min сжимается с $100 до $50
        n_dd = sizer.compute_grid_notional_usd(500.0, 1.0, 100.0, 50.0, 1.0, [])
        self.assertAlmostEqual(n_dd, 50.0, places=4)

        # Строгий отказ без положительного start_balance_usd
        with self.assertRaises(ValueError):
            SizingConfig.from_dict(slot_copy["sizing"], start_balance_usd=0.0)

    def test_max_tp_span_pct_caps_tp_without_shrinking_sl(self) -> None:
        from dataclasses import replace

        app_cfg = StrictConfigLoader.read_json(APP_CFG_PATH)
        p = StrictConfigLoader.load_strategy_passport(
            STRATEGIES_DIR / "atr_grid_5x30_curpx_r3d.json", "tp_cap", app_cfg["active_strategies"]["markov_grid_main"]
        )
        specs = SpecManager(
            specs_cfg={"ONDOUSDT": {"tick_size": "0.0001", "step_size": "0.1", "min_qty": "0.1", "min_notional_usd": 5.0}}
        )
        # На высокой волатильности ONDO 5*ATR = 14%, а 30*ATR = 84%; max_tp_span_pct = 50% (в паспорте) сжимает ТОЛЬКО TP до 50% (SL остаётся 14%)
        g_raw = replace(p.grid, max_tp_span_ratio=None)
        gb_raw = GridBuilderFactory.create(g_raw, GridCapitalSizer(p.sizing), specs, 0.05)
        gb_cap = GridBuilderFactory.create(p.grid, GridCapitalSizer(p.sizing), specs, 0.05)
        bp_raw = gb_raw.build("ONDOUSDT", "SHORT", 0.1961, 0.00548, 1000.0, 1.75)
        bp_cap = gb_cap.build("ONDOUSDT", "SHORT", 0.1961, 0.00548, 1000.0, 1.75)
        self.assertIsNotNone(bp_raw)
        self.assertIsNotNone(bp_cap)
        assert bp_raw is not None and bp_cap is not None
        self.assertAlmostEqual(bp_cap.stop_loss_price, bp_raw.stop_loss_price, places=4)
        self.assertGreater(bp_cap.lower_price, bp_raw.lower_price)
        self.assertGreater(len(bp_cap.levels), len(bp_raw.levels))


if __name__ == "__main__":
    unittest.main()
