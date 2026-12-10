# Path: MarioGridPaper/main.py
# Role: Точка входа бумажного сеточного бота MarioGridPaper (--check для проверки конфига и сборки без сетевых сокетов)

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from MarioGridBot.c_log import UnifiedLogger
from MarioGridPaper.runtime import MarioGridPaperRuntime


def build_runtime() -> MarioGridPaperRuntime:
    paper_dir = Path(__file__).resolve().parent
    return MarioGridPaperRuntime.from_app_config(
        app_cfg_path=paper_dir / "CFG" / "app_paper.json",
        paper_dir=paper_dir,
    )


def main() -> None:
    logger = UnifiedLogger("MarioGridPaperMain")
    runtime = build_runtime()
    logger.info(
        f"MarioGridPaper initialized | slots={[s.passport.slot_id for s in runtime.slots]} | "
        f"passports={[s.passport.strategy_id for s in runtime.slots]} | "
        f"symbols={len(runtime.price_stream.symbols)} | paused={runtime.is_paused} | "
        f"tg_ready={bool(runtime.tg_receiver and runtime.tg_receiver.token)}"
    )
    if "--check" in sys.argv:
        return
    try:
        asyncio.run(runtime.run_forever())
    except KeyboardInterrupt:
        logger.info("MarioGridPaper stopped by Ctrl+C")


if __name__ == "__main__":
    main()
