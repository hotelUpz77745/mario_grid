# Path: MarioGridBot/TG/tg_adapter.py
# Role: Асинхронный адаптер HTML-алертов и тихого Heartbeat Telegram Bot API (IPv4 aiohttp, токен строго из .env)

from __future__ import annotations

import asyncio
import inspect
import os
import socket
import time
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence, Tuple, Union

import aiohttp

from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.events import StatusSnapshot
from MarioGridBot.TG.alert_formatter import format_heartbeat_status_line, split_telegram_html


def resolve_tg_token_from_env(env_var_name: str = "TG_TOKEN") -> str:
    return (os.environ.get(env_var_name) or "").strip()


PostFn = Callable[[str, Dict[str, Any]], Any]


class TelegramAdapter:
    """Изолированный адаптер отправки HTML-уведомлений и тихого auto-edit/autodelete Heartbeat в Telegram."""

    def __init__(
        self,
        token: str,
        chat_ids: Sequence[Union[int, str]] = (),
        post_fn: Optional[PostFn] = None,
        now_fn: Optional[Callable[[], float]] = None,
        wall_now_fn: Optional[Callable[[], float]] = None,
    ):
        self.logger = UnifiedLogger("TelegramAdapter")
        self.token = str(token or "").strip()
        self.chat_ids: List[Union[int, str]] = list(chat_ids)
        self._post_fn: Optional[PostFn] = post_fn
        self._now_fn: Callable[[], float] = now_fn or time.monotonic
        self._wall_now_fn: Callable[[], float] = wall_now_fn or time.time
        self._session: Optional[aiohttp.ClientSession] = None
        self._lock: Optional[asyncio.Lock] = None
        self._hb_msg_ids: Dict[Union[int, str], int] = {}
        self._hb_created_at: Dict[Union[int, str], float] = {}

    @staticmethod
    def _is_silent() -> bool:
        return os.environ.get("MARIOGRID_SILENT", "0") == "1"

    def _method_url(self, method: str) -> str:
        return f"https://api.telegram.org/bot{self.token}/{method}"

    def _can_dispatch(self) -> bool:
        if not self.token:
            return False
        if self._is_silent() and self._post_fn is None:
            return False
        return True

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

    async def _api_post(self, method: str, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        url = self._method_url(method)
        if self._post_fn is not None:
            res = self._post_fn(url, payload)
            if inspect.isawaitable(res):
                res = await res
            if isinstance(res, tuple) and len(res) == 2:
                status, data = res
                return int(status), (data if isinstance(data, dict) else {})
            if isinstance(res, dict):
                return (200 if res.get("ok", True) else 400), res
            return (200 if res else 500), {}

        session = await self._get_session()
        async with session.post(url, json=payload) as resp:
            try:
                data = await resp.json(content_type=None)
            except Exception:
                data = {"ok": resp.status == 200, "description": await resp.text()}
            return int(resp.status), (data if isinstance(data, dict) else {})

    async def send_message(
        self,
        chat_id: Union[int, str],
        text: str,
        parse_mode: str = "HTML",
        disable_notification: bool = False,
    ) -> bool:
        if not self._can_dispatch():
            return False
        chunks = split_telegram_html(text) if parse_mode.upper() == "HTML" else [text]
        try:
            for chunk in chunks:
                payload: Dict[str, Any] = {"chat_id": chat_id, "text": chunk, "parse_mode": parse_mode}
                if disable_notification:
                    payload["disable_notification"] = True
                status, data = await self._api_post("sendMessage", payload)
                if not (status == 200 and data.get("ok", True)):
                    self.logger.warning(f"[TG] sendMessage HTTP {status}: {str(data.get('description', data))[:200]}")
                    return False
            return True
        except Exception as exc:
            self.logger.warning(f"[TG] sendMessage error: {exc}")
            await self.aclose()
            return False

    async def send_alert(self, text: str) -> None:
        if not self._can_dispatch() or not self.chat_ids:
            return
        for cid in self.chat_ids:
            await self.send_message(cid, text)

    async def _send_fresh_heartbeat(self, chat_id: Union[int, str], text: str, now: float) -> None:
        payload: Dict[str, Any] = {
            "chat_id": chat_id,
            "text": text,
            "parse_mode": "HTML",
            "disable_notification": True,
        }
        status, data = await self._api_post("sendMessage", payload)
        if status == 200 and data.get("ok", True):
            result = data.get("result")
            if isinstance(result, dict) and result.get("message_id") is not None:
                self._hb_msg_ids[chat_id] = int(result["message_id"])
                self._hb_created_at[chat_id] = now

    async def send_or_update_heartbeat(
        self,
        server_name: str,
        autodelete_sec: float = 600.0,
        status_line: str = "",
    ) -> None:
        """Тихий Heartbeat: обновляет прошлое сообщение (editMessageText) и пересоздаёт раз в autodelete_sec."""
        if not self._can_dispatch() or not self.chat_ids:
            return
        now = float(self._now_fn())
        ts_utc = datetime.fromtimestamp(float(self._wall_now_fn()), tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        header = f"💓 <b>Heartbeat</b> [<code>{server_name}</code>] | <code>{ts_utc}</code>"
        text = f"{header}\n{status_line}" if status_line else header

        for cid in self.chat_ids:
            msg_id = self._hb_msg_ids.get(cid)
            created_at = self._hb_created_at.get(cid)
            try:
                if msg_id is not None and created_at is not None:
                    if (now - created_at) >= float(autodelete_sec):
                        try:
                            await self._api_post("deleteMessage", {"chat_id": cid, "message_id": msg_id})
                        except Exception:
                            pass
                        self._hb_msg_ids.pop(cid, None)
                        self._hb_created_at.pop(cid, None)
                        await self._send_fresh_heartbeat(cid, text, now)
                    else:
                        status, data = await self._api_post(
                            "editMessageText",
                            {
                                "chat_id": cid,
                                "message_id": msg_id,
                                "text": text,
                                "parse_mode": "HTML",
                            },
                        )
                        desc = str(data.get("description", "")).lower()
                        if status == 200 and data.get("ok", True):
                            continue
                        if "message is not modified" in desc:
                            continue
                        self._hb_msg_ids.pop(cid, None)
                        self._hb_created_at.pop(cid, None)
                        await self._send_fresh_heartbeat(cid, text, now)
                else:
                    await self._send_fresh_heartbeat(cid, text, now)
            except Exception as exc:
                self.logger.warning(f"[TG] Heartbeat error ({cid}): {exc}")
                await self.aclose()


def create_tg_heartbeat_callback(
    tg_adapter: Optional[TelegramAdapter],
    app_name: str,
    autodelete_sec: float,
    get_snapshot_fn: Callable[[], Optional[StatusSnapshot]],
) -> Optional[Callable[[], Awaitable[None]]]:
    """Создаёт общий async-коллбек тихого Telegram Heartbeat для PROD и PAPER рантаймов."""
    if tg_adapter is None or not tg_adapter.token or not tg_adapter.chat_ids:
        return None
    server_name = f"{app_name}@{socket.gethostname()}"

    async def _send_heartbeat() -> None:
        snap = get_snapshot_fn()
        if snap is None:
            return
        await tg_adapter.send_or_update_heartbeat(
            server_name=server_name,
            autodelete_sec=autodelete_sec,
            status_line=format_heartbeat_status_line(snap),
        )

    return _send_heartbeat
