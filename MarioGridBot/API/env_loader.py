# Path: MarioGridBot/API/env_loader.py
# Role: Минималистичный загрузчик переменных окружения из .env без внешних зависимостей

from __future__ import annotations

import os
from pathlib import Path
from typing import Dict


def load_dotenv_file(env_path: Path, override: bool = False) -> Dict[str, str]:
    """Читает пары KEY=VALUE из .env и записывает в os.environ (уважая override)."""
    loaded: Dict[str, str] = {}
    path = Path(env_path)
    if not path.exists():
        return loaded
    for raw_line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        if not key:
            continue
        if override or key not in os.environ:
            os.environ[key] = val
        loaded[key] = val
    return loaded
