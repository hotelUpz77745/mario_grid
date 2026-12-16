# Path: MarioGridBot/tests/test_tg_router.py
# Role: Регрессионные unit/async-тесты Telegram-роутера и жизненного цикла MarioGridTelegramReceiver

from __future__ import annotations

import asyncio
import contextlib
import os
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict, List, Optional, get_type_hints
from unittest.mock import AsyncMock, patch

os.environ["MARIOGRID_SILENT"] = "1"

from aiogram import Bot
from aiogram.exceptions import TelegramConflictError
from aiogram.methods import DeleteWebhook, SendMessage
from aiogram.types import Update

from MarioGridBot.ANALYTICS.formatters import format_active_grids_html
from MarioGridBot.API.BINANCE.user_data_stream import BinanceListenKeyManager
from MarioGridBot.CORE.events import StatusSnapshot
from MarioGridBot.CORE.ports import BackupExportPort
from MarioGridBot.TG.alert_formatter import _tg_utf16_len, split_telegram_html
from MarioGridBot.TG.tg_adapter import TelegramAdapter
from MarioGridBot.TG.tg_receiver import MarioGridTelegramReceiver, ResilientAiohttpSession


class _FakeRuntimePort:
    def __init__(
        self,
        is_paused: bool = True,
        price_ws_ready: bool = False,
        analytics_state: Optional[Dict[str, Any]] = None,
    ) -> None:
        self.is_paused = is_paused
        self.price_ws_ready = price_ws_ready
        self.analytics_state = analytics_state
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
        return self.analytics_state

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

    async def test_long_active_grids_html_splits_safely_below_4096_and_typing_hints_resolve(self) -> None:
        detail = [
            {
                "symbol": f"COIN{i}USDT",
                "side": "SHORT",
                "cur_price": 10.5,
                "avg_entry_price": 10.8,
                "position_qty": 25.0,
                "lower_price": 5.0,
                "upper_price": 11.2,
                "stop_loss_price": 11.5,
                "cur_grid_index": 23,
                "total_levels": 28,
                "open_limits": 9,
                "grid_fills_count": 4,
                "peels_count": 3,
                "accumulate_fills_count": 1,
                "avg_peel_usd": 1.85,
                "avg_peel_pct": 1.62,
                "realized_grid_net_usd": 5.55,
                "unrealized_pnl_usd": -2.10,
                "total_cycle_pnl_usd": 3.45,
                "pos_capital_usd": 247.0,
                "open_unload_capital_usd": 43.0,
                "queued_unload_capital_usd": 204.0,
                "open_unload_orders_count": 5,
                "queued_unload_orders_count": 18,
                "open_unload_pct": 17.4,
                "queued_unload_pct": 82.6,
                "open_acc_capital_usd": 35.0,
                "queued_acc_capital_usd": 0.0,
                "open_acc_orders_count": 4,
                "queued_acc_orders_count": 0,
                "open_acc_pct": 100.0,
                "queued_acc_pct": 0.0,
                "planned_capital_usd": 286.0,
                "cur_unload_pct": 87.6,
                "cur_acc_pct": 12.4,
            }
            for i in range(10)
        ]
        st = {
            "slot_id": "markov_grid_main",
            "active_grids_detail": detail,
            "per_side": {
                f"COIN{i}USDT|SHORT": {
                    "symbol": f"COIN{i}USDT", "side": "SHORT", "cycles": 2, "wins": 1,
                    "net_pnl_usd": 12.5, "peels": 3, "grid_fills": 4,
                    "peel_realized_net_usd": 5.5, "peel_move_pct_sum": 4.8, "sl_count": 1,
                }
                for i in range(25)
            },
        }
        full_html = format_active_grids_html(st)
        self.assertGreater(_tg_utf16_len(full_html), 4096)
        chunks = split_telegram_html(full_html)
        self.assertGreaterEqual(len(chunks), 2)
        for ch in chunks:
            self.assertLessEqual(_tg_utf16_len(ch), 3950)
            for tag in ("b", "code", "i"):
                self.assertEqual(ch.count(f"<{tag}>"), ch.count(f"</{tag}>"))

        with tempfile.TemporaryDirectory() as td:
            rt = _FakeRuntimePort(is_paused=False, price_ws_ready=True, analytics_state=st)
            rec = MarioGridTelegramReceiver(runtime=rt, token="123456:TEST_TOKEN", allowed_users=[610822492], logs_dir=Path(td))
            dummy_bot = _DummyBot()
            cb_update = Update.model_validate(
                {
                    "update_id": 99,
                    "callback_query": {
                        "id": "cb_99",
                        "from": {"id": 610822492, "is_bot": False, "first_name": "Op"},
                        "chat_instance": "99",
                        "data": "mg_an_grids",
                        "message": {
                            "message_id": 50,
                            "date": 1700000000,
                            "chat": {"id": 610822492, "type": "private"},
                            "from": {"id": 999999, "is_bot": True, "first_name": "Bot"},
                            "text": "analytics",
                        },
                    },
                }
            )
            await rec.dp.feed_update(dummy_bot, cb_update)  # type: ignore[arg-type]
            self.assertEqual(len(dummy_bot.sent_texts), len(chunks))

            posted_chunks: List[str] = []
            adapter = TelegramAdapter("123456:TEST_TOKEN", [610822492], post_fn=lambda _u, p: (posted_chunks.append(p["text"]) or (200, {"ok": True})))
            self.assertTrue(await adapter.send_message(610822492, full_html))
            self.assertEqual(len(posted_chunks), len(chunks))

        from MarioGridPaper.STORAGE.paper_broker_store import PaperBrokerStore
        self.assertIn("return", get_type_hints(BinanceListenKeyManager.keepalive_once))
        self.assertIn("funding_events", get_type_hints(PaperBrokerStore.save))
        self.assertIn("return", get_type_hints(split_telegram_html))


if __name__ == "__main__":
    unittest.main()
