# Path: MarioGridBot/STORAGE/spec_cache_store.py
# Role: Реализация SpecCacheStorePort — файловый JSON-кэш биржевых спецификаций CACHE/specifications.json

from __future__ import annotations

import time
from pathlib import Path
from typing import Any, Dict, Optional

from MarioGridBot.STORAGE.json_io import atomic_write_json, read_json_safe


class JsonSpecCacheStore:
    """Хранит локальный кэш exchangeInfo на диске и проверяет его свежесть по ttl_sec."""

    def __init__(self, cache_path: Path, ttl_sec: float):
        self.cache_path = Path(cache_path)
        self.ttl_sec = float(ttl_sec)

    def is_stale(self) -> bool:
        if not self.cache_path.exists():
            return True
        return (time.time() - self.cache_path.stat().st_mtime) >= self.ttl_sec

    def load_payload(self) -> Optional[Dict[str, Any]]:
        return read_json_safe(self.cache_path)

    def save_payload(self, payload: Dict[str, Any]) -> None:
        atomic_write_json(self.cache_path, payload)
