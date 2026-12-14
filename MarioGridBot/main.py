# Path: MarioGridBot/main.py
# Role: Точка входа боевого сеточного бота MarioGridBot (--check для проверки конфигурации и графа зависимостей)

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.runtime import MarioGridRuntime


def build_runtime() -> MarioGridRuntime:
    bot_dir = Path(__file__).resolve().parent
    return MarioGridRuntime.from_app_config(
        app_cfg_path=bot_dir / "CFG" / "app.json",
        bot_dir=bot_dir,
    )


def main() -> None:
    logger = UnifiedLogger("MarioGridMain")
    runtime = build_runtime()
    logger.info(
        f"MarioGridBot initialized | slots={[s.passport.slot_id for s in runtime.slots]} | "
        f"passports={[s.passport.strategy_id for s in runtime.slots]} | "
        f"symbols={len(runtime.price_stream.symbols)} | paused={runtime.is_paused}"
    )
    if "--check" in sys.argv:
        return
    try:
        asyncio.run(runtime.run_forever())
    except KeyboardInterrupt:
        logger.info("MarioGridBot stopped by Ctrl+C")


if __name__ == "__main__":
    main()


# source C:/Users/User/Desktop/My_Pro/HP_EliteBook_735_old/WORKSPACE/COMMON/.ssh-autostart.sh

