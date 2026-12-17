# Path: MarioGridBot/tests/test_per_symbol_sizing.py
# Role: Тесты пер-символьного сайзинга (HRON_3 bootstrap, сохранение ручных правок, ETH/LINK/BCH=$350 vs ADA=$100, защита CFG/sizing при clean_cache)

from __future__ import annotations

import copy
import json
import os
import tempfile
import unittest
from pathlib import Path

os.environ["MARIOGRID_SILENT"] = "1"

from clean_cache import MarioGridCacheCleaner
from MarioGridBot.CORE.config_loader import SizingConfig, StrictConfigLoader
from MarioGridBot.CORE.GRID.grid_builder import GridBuilderFactory, GridCapitalSizer
from MarioGridBot.CORE.GRID.grid_validator import GridValidator
from MarioGridBot.CORE.spec_manager import SpecManager
from MarioGridBot.STORAGE.sizing_bootstrap import PerSymbolSizingBootstrap


ROOT_DIR = Path(__file__).resolve().parent.parent.parent
BOT_DIR = ROOT_DIR / "MarioGridBot"
PAPER_DIR = ROOT_DIR / "MarioGridPaper"


class TestPerSymbolSizing(unittest.TestCase):
    def test_bootstrap_one_time_creation_and_never_overwrites_manual_edits(self) -> None:
        app_cfg = StrictConfigLoader.read_json(BOT_DIR / "CFG" / "app.json")
        slot_cfg = copy.deepcopy(app_cfg["active_strategies"]["markov_grid_main"])

        with tempfile.TemporaryDirectory() as td:
            sizing_dir = Path(td) / "sizing"
            loaded_1 = PerSymbolSizingBootstrap.bootstrap_and_load_for_slot(
                sizing_dir=sizing_dir,
                slot_cfg=slot_cfg,
                symbols=["ADAUSDT", "ETHUSDT", "LINKUSDT", "BCHUSDT"],
                create_missing=True,
            )
            tpl_path = sizing_dir / "template.json"
            eth_path = sizing_dir / "symbols" / "ETHUSDT.json"
            ada_path = sizing_dir / "symbols" / "ADAUSDT.json"
            self.assertTrue(tpl_path.exists())
            self.assertTrue(eth_path.exists())
            self.assertTrue(ada_path.exists())
            self.assertAlmostEqual(loaded_1["ETHUSDT"].risk_min_notional_usd, 100.0, places=6)

            # Ручная правка ETHUSDT.json (min_notional_usd = 350.0)
            eth_raw = json.loads(eth_path.read_text(encoding="utf-8"))
            eth_raw["reinvest_risk_parity_grid"]["min_notional_usd"] = 350.0
            eth_raw["risk_parity_grid"]["min_notional_usd"] = 350.0
            eth_path.write_text(json.dumps(eth_raw, indent=2), encoding="utf-8")

            # Изменяем template.json ($99) — существующие ETHUSDT/ADAUSDT НЕ должны перезаписаться,
            # а новая монета SOLUSDT должна подхватить шаблон
            tpl_raw = json.loads(tpl_path.read_text(encoding="utf-8"))
            tpl_raw["reinvest_risk_parity_grid"]["min_notional_usd"] = 99.0
            tpl_path.write_text(json.dumps(tpl_raw, indent=2), encoding="utf-8")

            loaded_2 = PerSymbolSizingBootstrap.bootstrap_and_load_for_slot(
                sizing_dir=sizing_dir,
                slot_cfg=slot_cfg,
                symbols=["ADAUSDT", "ETHUSDT", "SOLUSDT"],
                create_missing=True,
            )
            self.assertAlmostEqual(loaded_2["ETHUSDT"].risk_min_notional_usd, 350.0, places=6)
            self.assertAlmostEqual(loaded_2["ADAUSDT"].risk_min_notional_usd, 100.0, places=6)
            self.assertAlmostEqual(loaded_2["SOLUSDT"].risk_min_notional_usd, 99.0, places=6)

            # Без create_missing отсутствующий символ обязан падать с FileNotFoundError
            with self.assertRaises(FileNotFoundError):
                PerSymbolSizingBootstrap.bootstrap_and_load_for_slot(
                    sizing_dir=sizing_dir,
                    slot_cfg=slot_cfg,
                    symbols=["XRPUSDT"],
                    create_missing=False,
                )

    def test_prod_and_paper_configs_load_t1_14_with_eth_link_bch_350_overrides(self) -> None:
        for base_dir, cfg_name, expected_slot in (
            (BOT_DIR, "app.json", "markov_grid_main"),
            (PAPER_DIR, "app_paper.json", "markov_grid_paper"),
        ):
            app_cfg = StrictConfigLoader.read_json(base_dir / "CFG" / cfg_name)
            passports = PerSymbolSizingBootstrap.load_enabled_slots_with_sizing(
                base_dir=base_dir,
                app_cfg=app_cfg,
                create_missing=False,
            )
            self.assertEqual(len(passports), 1)
            p = passports[0]
            self.assertEqual(p.slot_id, expected_slot)
            self.assertEqual(len(p.symbols), 14)
            self.assertEqual(p.sizing.mode, "reinvest_risk_parity_grid")
            for must_have in ("ETHUSDT", "LINKUSDT", "BCHUSDT"):
                self.assertIn(must_have, p.symbols)
                self.assertAlmostEqual(p.resolve_sizing(must_have).risk_min_notional_usd, 350.0, places=6)
                self.assertAlmostEqual(p.resolve_sizing(must_have).risk_max_notional_usd, 1000.0, places=6)
            for regular in ("ADAUSDT", "SOLUSDT", "XRPUSDT"):
                self.assertIn(regular, p.symbols)
                self.assertAlmostEqual(p.resolve_sizing(regular).risk_min_notional_usd, 100.0, places=6)
            self.assertNotIn("ONDOUSDT", p.symbols)

    def test_grid_capital_sizer_per_symbol_resolution_scaling_and_eth_build(self) -> None:
        app_cfg = StrictConfigLoader.read_json(BOT_DIR / "CFG" / "app.json")
        passports = PerSymbolSizingBootstrap.load_enabled_slots_with_sizing(
            base_dir=BOT_DIR,
            app_cfg=app_cfg,
            create_missing=False,
        )
        p = passports[0]
        sizer = GridCapitalSizer(p.sizing, p.symbol_sizing)

        # Широкий SL (unit_loss=0.50 -> raw $25/$50/$75 < floor) -> срабатывает индивидуальный пол
        for eq, exp_eth, exp_ada in (
            (1000.0, 350.0, 100.0),
            (2000.0, 700.0, 200.0),
            (500.0, 175.0, 50.0),
        ):
            self.assertAlmostEqual(
                sizer.compute_grid_notional_usd(eq, 1.0, 100.0, 50.0, 1.0, [], symbol="ETHUSDT"),
                exp_eth,
                places=4,
            )
            self.assertAlmostEqual(
                sizer.compute_grid_notional_usd(eq, 1.0, 100.0, 50.0, 1.0, [], symbol="ADAUSDT"),
                exp_ada,
                places=4,
            )

        # Узкий SL (unit_loss=0.01 -> raw > max) -> оба масштабируются по $1,000 * (eq / start_balance_usd)
        self.assertAlmostEqual(
            sizer.compute_grid_notional_usd(3000.0, 1.0, 100.0, 99.0, 1.0, [], symbol="ETHUSDT"),
            3000.0,
            places=4,
        )
        self.assertAlmostEqual(
            sizer.compute_grid_notional_usd(3000.0, 1.0, 100.0, 99.0, 1.0, [], symbol="ADAUSDT"),
            3000.0,
            places=4,
        )

        # Проверка реального билда ETHUSDT (LONG и SHORT) при биржевом minNotional=$20
        specs = SpecManager(
            specs_cfg={"ETHUSDT": {"tick_size": "0.01", "step_size": "0.001", "min_qty": "0.001", "min_notional_usd": 20.0}}
        )
        builder = GridBuilderFactory.create(p.grid, sizer, specs, 0.05)
        validator = GridValidator(specs, min_notional_safety_ratio=0.05)
        for side in ("LONG", "SHORT"):
            bp = builder.build("ETHUSDT", side, 3000.0, 60.0, 1000.0, 1.0)  # type: ignore[arg-type]
            self.assertIsNotNone(bp)
            assert bp is not None
            self.assertTrue(validator.validate(bp).ok)
            self.assertGreaterEqual(bp.allocated_notional_usd, 350.0 * 0.98)

    def test_clean_cache_never_deletes_cfg_sizing_directory(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            bot_tpl = root / "MarioGridBot" / "CFG" / "sizing" / "template.json"
            bot_eth = root / "MarioGridBot" / "CFG" / "sizing" / "symbols" / "ETHUSDT.json"
            paper_tpl = root / "MarioGridPaper" / "CFG" / "sizing" / "template.json"
            paper_lnk = root / "MarioGridPaper" / "CFG" / "sizing" / "symbols" / "LINKUSDT.json"
            runtime_junk = root / "MarioGridBot" / "CFG" / "runtime" / "old.json"
            logs_junk = root / "MarioGridPaper" / "logs" / "old.log"

            for f in (bot_tpl, bot_eth, paper_tpl, paper_lnk, runtime_junk, logs_junk):
                f.parent.mkdir(parents=True, exist_ok=True)
                f.write_text("{}", encoding="utf-8")

            cleaner = MarioGridCacheCleaner(
                project_root=root,
                target="all",
                keep_specs=False,
                keep_market_data=False,
                include_backtest_cache=True,
                include_reports=False,
                dry_run=False,
            )
            cleaner.clean_all()

            self.assertFalse(runtime_junk.exists())
            self.assertFalse(logs_junk.exists())
            self.assertTrue(bot_tpl.exists())
            self.assertTrue(bot_eth.exists())
            self.assertTrue(paper_tpl.exists())
            self.assertTrue(paper_lnk.exists())


if __name__ == "__main__":
    unittest.main()
