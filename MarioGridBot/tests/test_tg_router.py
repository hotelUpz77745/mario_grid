# Path: MarioGridBot/tests/test_tg_router.py
# Role: Регрессионные unit/async-тесты Telegram-роутера и жизненного цикла MarioGridTelegramReceiver

from __future__ import annotations

import asyncio
import contextlib
import os
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict, List, Optional
from unittest.mock import AsyncMock, patch

os.environ["MARIOGRID_SILENT"] = "1"

from aiogram import Bot
from aiogram.exceptions import TelegramConflictError
from aiogram.methods import DeleteWebhook, SendMessage
from aiogram.types import Update

from MarioGridBot.CORE.events import StatusSnapshot
from MarioGridBot.CORE.ports import BackupExportPort
from MarioGridBot.TG.tg_receiver import MarioGridTelegramReceiver, ResilientAiohttpSession


class _FakeRuntimePort:
    def __init__(self, is_paused: bool = True, price_ws_ready: bool = False) -> None:
        self.is_paused = is_paused
        self.price_ws_ready = price_ws_ready
        self.start_calls = 0
        self.stop_calls = 0

    def start_trading(self, persist_app_cfg: bool = True) -> bool:
        self.start_calls += 1
        if not self.is_paused:
            return False
        self.is_paused = False
        return True

    def stop_trading(self, persist_app_cfg: bool = True) -> bool:
        self.stop_calls += 1
        if self.is_paused:
            return False
        self.is_paused = True
        return True

    def get_status_snapshot(self) -> StatusSnapshot:
        return StatusSnapshot(
            mode_badge="PAPER HEDGE",
            is_paused=self.is_paused,
            price_ws_ready=self.price_ws_ready,
            game_loop_interval_sec=0.10,
            uds_connected=True,
            slot_id="markov_grid_paper",
            strategy_id="atr_grid_5x30_curpx_r3d",
            grid_mode="ATR_RANGE",
            atr_cap_mode="ATR_DYNAMIC",
            hedge_mode=True,
            sizing_mode="RISK_PARITY_ATR",
            symbols_count=14,
            equity_usd=1000.0,
            max_open_grids=10,
            active_grids=[],
        )

    def get_primary_analytics_state(self) -> Optional[Dict[str, Any]]:
        return None

    def get_primary_ledger_path(self) -> Optional[Path]:
        return None

    def generate_primary_equity_chart(self) -> Optional[Path]:
        return None

    def get_backup_exporter(self) -> Optional[BackupExportPort]:
        return None


def _make_message_update(update_id: int, user_id: int, text: str) -> Update:
    return Update.model_validate(
        {
            "update_id": update_id,
            "message": {
                "message_id": update_id,
                "date": 1700000000,
                "chat": {"id": user_id, "type": "private"},
                "from": {"id": user_id, "is_bot": False, "first_name": "Op"},
                "text": text,
            },
        }
    )


class _DummyBot:
    """Минимальная заглушка aiogram Bot, перехватывающая исходящие SendMessage без сетевых запросов."""

    id = 999999

    def __init__(self) -> None:
        self.sent_texts: List[str] = []

    async def __call__(self, method: Any, request_timeout: Optional[int] = None) -> Any:
        if isinstance(method, SendMessage):
            self.sent_texts.append(method.text)
        return True


class TestMarioGridTelegramRouter(unittest.IsolatedAsyncioTestCase):
    async def test_router_commands_and_text_aliases(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            rt = _FakeRuntimePort(is_paused=True, price_ws_ready=False)
            rec = MarioGridTelegramReceiver(
                runtime=rt,
                token="123456:TEST_TOKEN",
                allowed_users=[610822492],
                logs_dir=Path(td),
            )
            dummy_bot = _DummyBot()

            async def feed(uid: int, user_id: int, text: str) -> None:
                await rec.dp.feed_update(dummy_bot, _make_message_update(uid, user_id, text))  # type: ignore[arg-type]

            # 1. Чужой user_id игнорируется middleware
            await feed(1, 111111, "старт")
            self.assertEqual(rt.start_calls, 0)
            self.assertEqual(dummy_bot.sent_texts, [])

            # 2. /start открывает табло Paused с подсказкой, но НЕ снимает с паузы сам
            await feed(2, 610822492, "/start")
            self.assertTrue(rt.is_paused)
            self.assertEqual(rt.start_calls, 0)
            self.assertIn("Paused", dummy_bot.sent_texts[-1])
            self.assertIn("старт", dummy_bot.sent_texts[-1])

            # 3. Обычный текст "старт" запускает торговлю (даже пока идёт стартовый прогрев)
            await feed(3, 610822492, "старт")
            self.assertFalse(rt.is_paused)
            self.assertIn("Торговля запущена", dummy_bot.sent_texts[-1])
            self.assertIn("прогрев", dummy_bot.sent_texts[-1])

            # 4. /stop и "стоп" ставят обратно на паузу, "▶ Start" (без FE0F) и /run снова запускают
            await feed(4, 610822492, "/stop")
            self.assertTrue(rt.is_paused)
            self.assertIn("поставлена на паузу", dummy_bot.sent_texts[-1])

            await feed(5, 610822492, "▶ Start")
            self.assertFalse(rt.is_paused)

            await feed(6, 610822492, "⏸ Stop")
            self.assertTrue(rt.is_paused)

            await feed(7, 610822492, "/run")
            self.assertFalse(rt.is_paused)

            await feed(8, 610822492, "статус")
            self.assertIn("Running", dummy_bot.sent_texts[-1])

    async def test_receiver_conflict_cleans_up_session_before_retry(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            rt = _FakeRuntimePort()
            rec = MarioGridTelegramReceiver(
                runtime=rt,
                token="123456:TEST_TOKEN",
                allowed_users=[610822492],
                logs_dir=Path(td),
            )

            stop_calls = 0
            orig_stop = rec.stop

            async def wrapped_stop() -> None:
                nonlocal stop_calls
                stop_calls += 1
                await orig_stop()

            poll_calls = 0

            async def fake_start_polling(*args: Any, **kwargs: Any) -> None:
                nonlocal poll_calls
                poll_calls += 1
                if poll_calls == 1:
                    raise TelegramConflictError(DeleteWebhook(drop_pending_updates=True), "Conflict")
                raise asyncio.CancelledError

            fake_bot = Bot(token="123456:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", session=ResilientAiohttpSession())
            rec.bot = fake_bot

            try:
                with (
                    patch.object(rec, "stop", side_effect=wrapped_stop),
                    patch.object(rec.dp, "start_polling", side_effect=fake_start_polling),
                    patch.object(Bot, "delete_webhook", new=AsyncMock(return_value=True)),
                    patch("MarioGridBot.TG.tg_receiver.asyncio.sleep", new=AsyncMock(return_value=None)),
                ):
                    with self.assertRaises(asyncio.CancelledError):
                        await rec.start()
            finally:
                with contextlib.suppress(Exception):
                    await fake_bot.session.close()

            self.assertGreaterEqual(stop_calls, 1)
            self.assertGreaterEqual(poll_calls, 2)


if __name__ == "__main__":
    unittest.main()
