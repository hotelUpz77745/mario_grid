# Path: MarioGridBot/STORAGE/json_io.py
# Role: Единые атомарные утилиты чтения и записи JSON на диск (temp -> os.replace)

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Dict, Optional


def atomic_write_json(path: Path, payload: Dict[str, Any]) -> None:
    """Атомарная запись JSON на диск (temp -> os.replace) с защитой от повреждения при краше."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.with_suffix(target.suffix + ".tmp")
    tmp_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp_path, target)


def read_json_safe(path: Path) -> Optional[Dict[str, Any]]:
    """Безопасное чтение JSON-словаря с диска; возвращает None если файла нет или JSON повреждён."""
    target = Path(path)
    if not target.exists():
        return None
    try:
        raw = json.loads(target.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else None
    except Exception:
        return None
