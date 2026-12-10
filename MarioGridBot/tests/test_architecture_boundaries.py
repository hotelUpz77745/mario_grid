# Path: MarioGridBot/tests/test_architecture_boundaries.py
# Role: Автоматический AST-тест соблюдения 3-слойной архитектуры (Логика / Интерфейс / База данных) и протокола кода

from __future__ import annotations

import ast
import os
import unittest
from pathlib import Path
from typing import List, Set

os.environ["MARIOGRID_SILENT"] = "1"


ROOT_DIR = Path(__file__).resolve().parent.parent.parent
BOT_DIR = ROOT_DIR / "MarioGridBot"


def _internal_imports(py_file: Path) -> Set[str]:
    tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
    out: Set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module and node.module.startswith("MarioGridBot"):
            out.add(node.module)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name.startswith("MarioGridBot"):
                    out.add(alias.name)
    return out


class TestArchitectureBoundaries(unittest.TestCase):
    """Жёсткий страж границ слоёв: Логика (CORE) — Интерфейс (API, TG) — База данных (STORAGE)."""

    def test_core_layer_is_pure_domain_logic(self) -> None:
        forbidden_prefixes = (
            "MarioGridBot.API",
            "MarioGridBot.TG",
            "MarioGridBot.STORAGE",
            "MarioGridBot.ANALYTICS",
            "MarioGridBot.runtime",
        )
        violations: List[str] = []
        html_violations: List[str] = []

        for py_file in sorted((BOT_DIR / "CORE").rglob("*.py")):
            for mod in _internal_imports(py_file):
                if mod.startswith(forbidden_prefixes):
                    violations.append(f"{py_file.relative_to(ROOT_DIR)} -> {mod}")
            src = py_file.read_text(encoding="utf-8")
            if "<b>" in src or "<code>" in src:
                html_violations.append(str(py_file.relative_to(ROOT_DIR)))

        self.assertEqual(violations, [], f"CORE layer boundary violations: {violations}")
        self.assertEqual(html_violations, [], f"HTML presentation leaked into CORE: {html_violations}")

    def test_storage_layer_does_not_depend_on_ui_api_or_fsm(self) -> None:
        forbidden_prefixes = (
            "MarioGridBot.API",
            "MarioGridBot.TG",
            "MarioGridBot.ANALYTICS",
            "MarioGridBot.CORE.FSM",
            "MarioGridBot.CORE.GRID",
            "MarioGridBot.CORE.MARKOV",
            "MarioGridBot.runtime",
        )
        violations: List[str] = []
        for py_file in sorted((BOT_DIR / "STORAGE").rglob("*.py")):
            for mod in _internal_imports(py_file):
                if mod.startswith(forbidden_prefixes):
                    violations.append(f"{py_file.relative_to(ROOT_DIR)} -> {mod}")
        self.assertEqual(violations, [], f"STORAGE layer boundary violations: {violations}")

    def test_tg_layer_does_not_depend_on_api_storage_or_trading_internals(self) -> None:
        forbidden_prefixes = (
            "MarioGridBot.API",
            "MarioGridBot.STORAGE",
            "MarioGridBot.CORE.FSM",
            "MarioGridBot.CORE.GRID",
            "MarioGridBot.CORE.MARKOV",
            "MarioGridBot.runtime",
        )
        violations: List[str] = []
        for py_file in sorted((BOT_DIR / "TG").rglob("*.py")):
            for mod in _internal_imports(py_file):
                if mod.startswith(forbidden_prefixes):
                    violations.append(f"{py_file.relative_to(ROOT_DIR)} -> {mod}")
        self.assertEqual(violations, [], f"TG layer boundary violations: {violations}")

    def test_api_layer_does_not_depend_on_tg_storage_fsm_or_analytics(self) -> None:
        forbidden_prefixes = (
            "MarioGridBot.TG",
            "MarioGridBot.STORAGE",
            "MarioGridBot.ANALYTICS",
            "MarioGridBot.CORE.FSM",
            "MarioGridBot.CORE.GRID",
            "MarioGridBot.CORE.MARKOV",
            "MarioGridBot.runtime",
        )
        violations: List[str] = []
        for py_file in sorted((BOT_DIR / "API").rglob("*.py")):
            for mod in _internal_imports(py_file):
                if mod.startswith(forbidden_prefixes):
                    violations.append(f"{py_file.relative_to(ROOT_DIR)} -> {mod}")
        self.assertEqual(violations, [], f"API layer boundary violations: {violations}")

    def test_analytics_layer_does_not_depend_on_storage_api_tg_or_fsm(self) -> None:
        forbidden_prefixes = (
            "MarioGridBot.API",
            "MarioGridBot.TG",
            "MarioGridBot.STORAGE",
            "MarioGridBot.CORE.FSM",
            "MarioGridBot.CORE.GRID",
            "MarioGridBot.CORE.MARKOV",
            "MarioGridBot.runtime",
        )
        violations: List[str] = []
        disk_io_violations: List[str] = []
        for py_file in sorted((BOT_DIR / "ANALYTICS").rglob("*.py")):
            for mod in _internal_imports(py_file):
                if mod.startswith(forbidden_prefixes):
                    violations.append(f"{py_file.relative_to(ROOT_DIR)} -> {mod}")
            src = py_file.read_text(encoding="utf-8")
            if "json.dump" in src or "csv.writer" in src or "os.replace" in src:
                disk_io_violations.append(str(py_file.relative_to(ROOT_DIR)))
        self.assertEqual(violations, [], f"ANALYTICS layer boundary violations: {violations}")
        self.assertEqual(disk_io_violations, [], f"Direct disk writes leaked into ANALYTICS: {disk_io_violations}")

    def test_core_has_no_direct_disk_writes(self) -> None:
        disk_io_violations: List[str] = []
        for py_file in sorted((BOT_DIR / "CORE").rglob("*.py")):
            src = py_file.read_text(encoding="utf-8")
            if "json.dump" in src or "os.replace" in src or ".write_text(" in src or ".write_bytes(" in src:
                disk_io_violations.append(str(py_file.relative_to(ROOT_DIR)))
        self.assertEqual(disk_io_violations, [], f"Direct disk writes leaked into CORE: {disk_io_violations}")

    def test_protocol_file_headers_line_limit_and_strict_config(self) -> None:
        bad_headers: List[str] = []
        oversized: List[str] = []

        for pkg in ("MarioGridBot", "MarioGridPaper", "MarioGridBacktest"):
            for py_file in sorted((ROOT_DIR / pkg).rglob("*.py")):
                lines = py_file.read_text(encoding="utf-8").splitlines()
                if len(lines) < 2 or not lines[0].startswith("# Path:") or not lines[1].startswith("# Role:"):
                    bad_headers.append(str(py_file.relative_to(ROOT_DIR)))
                if len(lines) > 600:
                    oversized.append(f"{py_file.relative_to(ROOT_DIR)} ({len(lines)} lines)")

        cfg_loader_src = (BOT_DIR / "CORE" / "config_loader.py").read_text(encoding="utf-8")
        self.assertNotIn(".get(", cfg_loader_src, "StrictConfigLoader must never call .get()")
        self.assertEqual(bad_headers, [], f"Files missing '# Path:' / '# Role:' headers: {bad_headers}")
        self.assertEqual(oversized, [], f"Files exceeding 600-line absolute limit: {oversized}")


if __name__ == "__main__":
    unittest.main()
