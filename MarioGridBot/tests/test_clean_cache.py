# Path: MarioGridBot/tests/test_clean_cache.py
# Role: Юнит-тесты сервиса очистки кэша MarioGrid (clean_cache.py: paper/prod/all, защита specs и данных бэктеста)

from __future__ import annotations

import os
import shutil
import tempfile
import unittest
from pathlib import Path

os.environ["MARIOGRID_SILENT"] = "1"

from clean_cache import MarioGridCacheCleaner, format_bytes


class TestMarioGridCacheCleaner(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="test_mariogrid_clean_"))
        for rel in (
            "MarioGridPaper/CFG/runtime/markov_grid_paper/adausdt.json",
            "MarioGridPaper/CFG/paper_broker/markov_grid_paper.json",
            "MarioGridPaper/CACHE/specifications.json",
            "MarioGridPaper/CACHE/tmp.lock",
            "MarioGridPaper/ANALYTICS/LEDGERS/cycles_ledger_markov_grid_paper.csv",
            "MarioGridPaper/ANALYTICS/STATS/analytics_markov_grid_paper.json",
            "MarioGridPaper/ANALYTICS/images/equity.png",
            "MarioGridPaper/logs/all.log",
            "MarioGridBot/CFG/runtime/markov_grid_main/solusdt.json",
            "MarioGridBot/CACHE/specifications.json",
            "MarioGridBot/CACHE/temp_state.pid",
            "MarioGridBot/ANALYTICS/LEDGERS/cycles_ledger_markov_grid_main.csv",
            "MarioGridBot/ANALYTICS/STATS/analytics_markov_grid_main.json",
            "MarioGridBot/ANALYTICS/images/equity.png",
            "MarioGridBot/logs/all.log",
            "MarioGridBacktest/CACHE/alt_pool_1m/ADAUSDT.npz",
            "MarioGridBacktest/CACHE/alt_pool_aggtrades/2026-12-08/ADA.zip",
            "MarioGridBacktest/CACHE/alt_pool_funding/ADAUSDT_funding.npz",
            "MarioGridBacktest/CACHE/alt_pool_specs.json",
            "MarioGridBacktest/CACHE/precompiled_4h_2026-06-08_2026-12-08.npz",
            "MarioGridBacktest/REPORTS/report.md",
        ):
            p = self.tmp / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text("data", encoding="utf-8")

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_dry_run_deletes_nothing(self) -> None:
        cleaner = MarioGridCacheCleaner(project_root=self.tmp, target="all", dry_run=True)
        stats = cleaner.clean_all()
        self.assertGreater(stats["files_removed"], 0)
        self.assertTrue((self.tmp / "MarioGridPaper/logs/all.log").exists())
        self.assertTrue((self.tmp / "MarioGridBot/logs/all.log").exists())
        self.assertTrue((self.tmp / "MarioGridPaper/CFG/paper_broker/markov_grid_paper.json").exists())

    def test_target_paper_isolates_prod(self) -> None:
        cleaner = MarioGridCacheCleaner(project_root=self.tmp, target="paper", dry_run=False)
        stats = cleaner.clean_all()
        self.assertEqual(stats["errors"], [])

        self.assertFalse((self.tmp / "MarioGridPaper/logs/all.log").exists())
        self.assertFalse((self.tmp / "MarioGridPaper/CFG/runtime/markov_grid_paper/adausdt.json").exists())
        self.assertFalse((self.tmp / "MarioGridPaper/CFG/paper_broker/markov_grid_paper.json").exists())
        self.assertFalse((self.tmp / "MarioGridPaper/CACHE/tmp.lock").exists())
        self.assertFalse((self.tmp / "MarioGridPaper/ANALYTICS/STATS/analytics_markov_grid_paper.json").exists())
        self.assertTrue((self.tmp / "MarioGridPaper/CACHE/specifications.json").exists())

        self.assertTrue((self.tmp / "MarioGridBot/logs/all.log").exists())
        self.assertTrue((self.tmp / "MarioGridBot/CFG/runtime/markov_grid_main/solusdt.json").exists())

    def test_target_all_protects_specs_and_backtest_data_by_default(self) -> None:
        cleaner = MarioGridCacheCleaner(project_root=self.tmp, target="all", dry_run=False)
        stats = cleaner.clean_all()
        self.assertEqual(stats["errors"], [])

        self.assertFalse((self.tmp / "MarioGridBot/logs/all.log").exists())
        self.assertFalse((self.tmp / "MarioGridBot/CACHE/temp_state.pid").exists())
        self.assertTrue((self.tmp / "MarioGridBot/CACHE/specifications.json").exists())
        self.assertTrue((self.tmp / "MarioGridPaper/CACHE/specifications.json").exists())
        self.assertTrue((self.tmp / "MarioGridBacktest/CACHE/precompiled_4h_2026-06-08_2026-12-08.npz").exists())
        self.assertTrue((self.tmp / "MarioGridBacktest/REPORTS/report.md").exists())
        self.assertEqual(stats["skipped"], 2)

    def test_explicit_backtest_cache_and_drop_specs_still_protect_market_data(self) -> None:
        cleaner = MarioGridCacheCleaner(
            project_root=self.tmp,
            target="all",
            keep_specs=False,
            include_backtest_cache=True,
            include_reports=True,
            dry_run=False,
        )
        stats = cleaner.clean_all()
        self.assertEqual(stats["errors"], [])
        self.assertFalse((self.tmp / "MarioGridBot/CACHE/specifications.json").exists())
        self.assertFalse((self.tmp / "MarioGridBacktest/CACHE/precompiled_4h_2026-06-08_2026-12-08.npz").exists())
        self.assertFalse((self.tmp / "MarioGridBacktest/REPORTS/report.md").exists())
        self.assertTrue((self.tmp / "MarioGridBacktest/CACHE/alt_pool_1m/ADAUSDT.npz").exists())
        self.assertTrue((self.tmp / "MarioGridBacktest/CACHE/alt_pool_aggtrades/2026-12-08/ADA.zip").exists())
        self.assertTrue((self.tmp / "MarioGridBacktest/CACHE/alt_pool_funding/ADAUSDT_funding.npz").exists())
        self.assertTrue((self.tmp / "MarioGridBacktest/CACHE/alt_pool_specs.json").exists())

    def test_format_bytes(self) -> None:
        self.assertEqual(format_bytes(512), "512.0 B")
        self.assertIn("KB", format_bytes(2048))


if __name__ == "__main__":
    unittest.main()
