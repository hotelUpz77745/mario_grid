# Path: MarioGridBot/TG/tg_adapter.py
# Role: Асинхронный адаптер HTML-алертов Telegram Bot API (IPv4 aiohttp, токен строго из .env)

from __future__ import annotations

import asyncio
import os
import socket
from typing import Any, Dict, List, Optional, Sequence, Union

import aiohttp

from MarioGridBot.c_log import UnifiedLogger


def resolve_tg_token_from_env(env_var_name: str = "TG_TOKEN") -> str:
    return (os.environ.get(env_var_name) or "").strip()


class TelegramAdapter:
    """Изолированный адаптер отправки HTML-уведомлений в Telegram."""

    def __init__(self, token: str, chat_ids: Sequence[Union[int, str]] = ()):
        self.logger = UnifiedLogger("TelegramAdapter")
        self.token = str(token or "").strip()
        self.chat_ids: List[Union[int, str]] = list(chat_ids)
        self._session: Optional[aiohttp.ClientSession] = None
        self._lock: Optional[asyncio.Lock] = None

    @staticmethod
    def _is_silent() -> bool:
        return os.environ.get("MARIOGRID_SILENT", "0") == "1"

    def _send_url(self) -> str:
        return f"https://api.telegram.org/bot{self.token}/sendMessage"

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is not None and not self._session.closed:
            return self._session
        if self._lock is None:
            self._lock = asyncio.Lock()
        async with self._lock:
            if self._session is None or self._session.closed:
                connector = aiohttp.TCPConnector(family=socket.AF_INET, ttl_dns_cache=300, force_close=True)
                self._session = aiohttp.ClientSession(connector=connector, timeout=aiohttp.ClientTimeout(total=15.0))
            return self._session

    async def aclose(self) -> None:
        if self._session is not None and not self._session.closed:
            try:
                await self._session.close()
            except Exception:
                pass
        self._session = None

    async def send_message(self, chat_id: Union[int, str], text: str, parse_mode: str = "HTML") -> bool:
        if self._is_silent() or not self.token:
            return False
        payload: Dict[str, Any] = {"chat_id": chat_id, "text": text, "parse_mode": parse_mode}
        try:
            session = await self._get_session()
            async with session.post(self._send_url(), json=payload) as resp:
                if resp.status == 200:
                    return True
                err = await resp.text()
                self.logger.warning(f"[TG] sendMessage HTTP {resp.status}: {err[:200]}")
                return False
        except Exception as exc:
            self.logger.warning(f"[TG] sendMessage error: {exc}")
            await self.aclose()
            return False

    async def send_alert(self, text: str) -> None:
        if self._is_silent() or not self.token or not self.chat_ids:
            return
        for cid in self.chat_ids:
            await self.send_message(cid, text)
