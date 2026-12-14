# Path: MarioGridBot/tests/test_watchdog.py
# Role: Юнит- и интеграционные тесты сторожевого таймера (Watchdog) и тихого Telegram Heartbeat

from __future__ import annotations

import asyncio
import copy
import json
import os
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict, List, Tuple

os.environ["MARIOGRID_SILENT"] = "1"

from MarioGridBot.CORE.config_loader import StrictConfigLoader, WatchdogConfig
from MarioGridBot.CORE.events import PriceTick, StatusSnapshot, WatchdogAlertEvent
from MarioGridBot.CORE.watchdog import MarioGridWatchdog
from MarioGridBot.runtime import MarioGridRuntime
from MarioGridBot.TG.alert_formatter import (
    format_domain_event_html,
    format_heartbeat_status_line,
    format_status_snapshot_html,
)
from MarioGridBot.TG.tg_adapter import TelegramAdapter, create_tg_heartbeat_callback
from MarioGridPaper.runtime import MarioGridPaperRuntime


BOT_DIR = Path(__file__).resolve().parent.parent
APP_CFG_PATH = BOT_DIR / "CFG" / "app.json"
PAPER_CFG_PATH = BOT_DIR.parent / "MarioGridPaper" / "CFG" / "app_paper.json"


class _DummyBrokerClient:
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.api_key = "TEST"

    async def shutdown(self) -> None:
        return None


class TestWatchdogAndHeartbeat(unittest.IsolatedAsyncioTestCase):
    def test_watchdog_config_strict_loading_and_validation(self) -> None:
        for cfg_path in (APP_CFG_PATH, PAPER_CFG_PATH):
            raw = StrictConfigLoader.read_json(cfg_path)
            wd_cfg = WatchdogConfig.from_dict(raw["watchdog"])
            self.assertTrue(wd_cfg.enabled)
            self.assertAlmostEqual(wd_cfg.loop_timeout_sec, 60.0)
            self.assertAlmostEqual(wd_cfg.ws_silence_timeout_sec, 60.0)
            self.assertAlmostEqual(wd_cfg.check_interval_sec, 10.0)
            self.assertAlmostEqual(wd_cfg.heartbeat_interval_sec, 300.0)
            self.assertAlmostEqual(wd_cfg.heartbeat_autodelete_sec, 600.0)

        broken = copy.deepcopy(StrictConfigLoader.read_json(APP_CFG_PATH)["watchdog"])
        broken.pop("heartbeat_autodelete_sec")
        with self.assertRaises(KeyError):
            WatchdogConfig.from_dict(broken)

        invalid = copy.deepcopy(StrictConfigLoader.read_json(APP_CFG_PATH)["watchdog"])
        invalid["loop_timeout_sec"] = 0.0
        with self.assertRaises(ValueError):
            WatchdogConfig.from_dict(invalid)

    async def test_watchdog_detects_loop_freeze_ws_silence_and_recovery(self) -> None:
        clock = [100.0]
        events: List[WatchdogAlertEvent] = []
        hb_calls = [0]

        async def _on_hb() -> None:
            hb_calls[0] += 1

        cfg = WatchdogConfig(
            enabled=True,
            loop_timeout_sec=60.0,
            ws_silence_timeout_sec=45.0,
            check_interval_sec=5.0,
            heartbeat_interval_sec=300.0,
            heartbeat_autodelete_sec=600.0,
        )
        wd = MarioGridWatchdog(
            cfg,
            on_event=events.append,
            on_heartbeat=_on_hb,
            now_fn=lambda: clock[0],
            is_backtest=False,
        )

        # Первый check_once на t=100 -> сразу отправляет первый Heartbeat без алертов
        await wd.check_once()
        self.assertEqual(hb_calls[0], 1)
        self.assertEqual(events, [])

        # На t=150 тишина WS >= 45s, но loop (50s) < 60s
        clock[0] = 150.0
        await wd.check_once()
        self.assertEqual([e.alert_kind for e in events], ["WS_SILENT"])

        # На t=165 лупа >= 60s, WS_SILENT не дублируется
        clock[0] = 165.0
        await wd.check_once()
        self.assertEqual([e.alert_kind for e in events], ["WS_SILENT", "LOOP_FROZEN"])

        # На t=220 без восстановления новые дубли не летят
        clock[0] = 220.0
        await wd.check_once()
        self.assertEqual([e.alert_kind for e in events], ["WS_SILENT", "LOOP_FROZEN"])
        self.assertEqual(hb_calls[0], 1)

        # Восстановление обоих контуров на t=220
        wd.beat_game_loop()
        wd.record_price_tick()
        await wd.check_once()
        self.assertEqual(
            [e.alert_kind for e in events],
            ["WS_SILENT", "LOOP_FROZEN", "LOOP_RECOVERED", "WS_RECOVERED"],
        )

        # Проверяем HTML-форматтер для всех 4 видов событий
        for ev in events:
            html = format_domain_event_html(ev)
            self.assertIsNotNone(html)
            assert html is not None
            self.assertIn("WATCHDOG", html)

        # Проверяем heartbeat интервал на t=401 (100 + 300 < 401 -> 2-й вызов)
        clock[0] = 401.0
        wd.beat_game_loop()
        wd.record_price_tick()
        await wd.check_once()
        self.assertEqual(hb_calls[0], 2)

        # В режиме бэктеста Watchdog полностью безмолвен
        bt_events: List[WatchdogAlertEvent] = []
        bt_wd = MarioGridWatchdog(
            cfg,
            on_event=bt_events.append,
            on_heartbeat=_on_hb,
            now_fn=lambda: clock[0],
            is_backtest=True,
        )
        clock[0] = 9999.0
        await bt_wd.check_once()
        self.assertEqual(bt_events, [])
        self.assertEqual(hb_calls[0], 2)

    async def test_tg_quiet_heartbeat_edit_and_autodelete(self) -> None:
        mono = [1000.0]
        wall = [1_700_000_000.0]
        calls: List[Tuple[str, Dict[str, Any]]] = []
        next_msg_id = [100]
        not_modified_mode = [False]

        async def _fake_post(url: str, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
            method = url.rsplit("/", 1)[-1]
            calls.append((method, dict(payload)))
            if method == "sendMessage":
                next_msg_id[0] += 1
                return 200, {"ok": True, "result": {"message_id": next_msg_id[0]}}
            if method == "editMessageText":
                if not_modified_mode[0]:
                    return 400, {"ok": False, "description": "Bad Request: message is not modified"}
                return 200, {"ok": True}
            if method == "deleteMessage":
                return 200, {"ok": True}
            return 404, {"ok": False}

        adapter = TelegramAdapter(
            token="TEST_TOKEN",
            chat_ids=[610822492],
            post_fn=_fake_post,
            now_fn=lambda: mono[0],
            wall_now_fn=lambda: wall[0],
        )

        # 1. Первый Heartbeat -> тихий sendMessage(disable_notification=True)
        await adapter.send_or_update_heartbeat("MarioGridBot@vps", autodelete_sec=600.0, status_line="State: RUNNING")
        self.assertEqual(calls[-1][0], "sendMessage")
        self.assertTrue(calls[-1][1]["disable_notification"])
        self.assertEqual(adapter._hb_msg_ids[610822492], 101)

        # 2. Через 300с (< 600с) -> editMessageText на тот же message_id=101
        mono[0] = 1300.0
        wall[0] += 300.0
        await adapter.send_or_update_heartbeat("MarioGridBot@vps", autodelete_sec=600.0, status_line="State: PAUSED")
        self.assertEqual(calls[-1][0], "editMessageText")
        self.assertEqual(calls[-1][1]["message_id"], 101)
        self.assertIn("State: PAUSED", calls[-1][1]["text"])

        # 3. Если edit возвращает "message is not modified", ID сохраняется (без спама)
        not_modified_mode[0] = True
        await adapter.send_or_update_heartbeat("MarioGridBot@vps", autodelete_sec=600.0, status_line="State: PAUSED")
        self.assertEqual([c[0] for c in calls], ["sendMessage", "editMessageText", "editMessageText"])
        self.assertEqual(adapter._hb_msg_ids[610822492], 101)
        not_modified_mode[0] = False

        # 4. Через >= 600с -> deleteMessage(101) + свежий тихий sendMessage(102)
        mono[0] = 1601.0
        wall[0] += 301.0
        await adapter.send_or_update_heartbeat("MarioGridBot@vps", autodelete_sec=600.0, status_line="Eq: $1,234.56")
        self.assertEqual(
            [c[0] for c in calls],
            ["sendMessage", "editMessageText", "editMessageText", "deleteMessage", "sendMessage"],
        )
        self.assertEqual(calls[3][1]["message_id"], 101)
        self.assertTrue(calls[4][1]["disable_notification"])
        self.assertEqual(adapter._hb_msg_ids[610822492], 102)

        # 5. Реальный фоновый цикл watchdog start() -> check -> stop()
        hb_bg = [0]
        bg_wd = MarioGridWatchdog(
            WatchdogConfig(
                enabled=True,
                loop_timeout_sec=60.0,
                ws_silence_timeout_sec=60.0,
                check_interval_sec=0.02,
                heartbeat_interval_sec=300.0,
                heartbeat_autodelete_sec=600.0,
            ),
            on_heartbeat=lambda: asyncio.sleep(0, result=hb_bg.__setitem__(0, hb_bg[0] + 1)),
            is_backtest=False,
        )
        await bg_wd.start()
        await asyncio.sleep(0.06)
        await bg_wd.stop()
        self.assertGreaterEqual(hb_bg[0], 1)

    async def test_prod_and_paper_runtime_wire_watchdog_and_status_snapshot(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_root = Path(tmp)

            # 1) PROD Runtime wiring
            prod_raw = StrictConfigLoader.read_json(APP_CFG_PATH)
            prod_raw["paths"]["strategies_dir"] = str((BOT_DIR / "CFG" / "strategies").resolve())
            prod_raw["telegram"]["enabled"] = False
            prod_cfg_path = tmp_root / "app_prod.json"
            prod_cfg_path.write_text(json.dumps(prod_raw, ensure_ascii=False), encoding="utf-8")

            prod_rt = MarioGridRuntime.from_app_config(
                prod_cfg_path,
                tmp_root / "prod_dir",
                client_factory=_DummyBrokerClient,
                configure_logs=False,
            )
            self.assertIsNotNone(prod_rt.watchdog)
            await prod_rt.on_price_tick(PriceTick(symbol="BTCUSDT", price=90000.0, event_time_ms=1000))
            prod_rt.watchdog.beat_game_loop()  # type: ignore[union-attr]
            snap_prod = prod_rt.get_status_snapshot()
            self.assertTrue(snap_prod.watchdog_enabled)
            html_prod = format_status_snapshot_html(snap_prod)
            self.assertIn("Watchdog:", html_prod)
            self.assertIn("🟢 ON", html_prod)
            hb_line = format_heartbeat_status_line(snap_prod)
            self.assertIn("WD: <code>ON(", hb_line)

            # 2) PAPER Runtime wiring
            paper_raw = StrictConfigLoader.read_json(PAPER_CFG_PATH)
            paper_raw["paths"]["strategies_dir"] = str((BOT_DIR / "CFG" / "strategies").resolve())
            paper_raw["telegram"]["enabled"] = False
            paper_cfg_path = tmp_root / "app_paper.json"
            paper_cfg_path.write_text(json.dumps(paper_raw, ensure_ascii=False), encoding="utf-8")

            paper_rt = MarioGridPaperRuntime.from_app_config(
                paper_cfg_path,
                tmp_root / "paper_dir",
                configure_logs=False,
            )
            self.assertIsNotNone(paper_rt.watchdog)
            snap_paper = paper_rt.get_status_snapshot()
            self.assertEqual(snap_paper.mode_badge, "PAPER HEDGE")
            self.assertTrue(snap_paper.watchdog_enabled)
            self.assertIn("🟢 ON", format_status_snapshot_html(snap_paper))

            # 3) Heartbeat callback bridge works on StatusSnapshot
            sent_payloads: List[Tuple[str, Dict[str, Any]]] = []

            async def _capture_post(url: str, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
                sent_payloads.append((url.rsplit("/", 1)[-1], payload))
                return 200, {"ok": True, "result": {"message_id": 55}}

            tg_bridge = TelegramAdapter(token="T", chat_ids=[123], post_fn=_capture_post)
            cb = create_tg_heartbeat_callback(tg_bridge, "MarioGridPaper", 600.0, paper_rt.get_status_snapshot)
            assert cb is not None
            await cb()
            self.assertEqual(len(sent_payloads), 1)
            self.assertEqual(sent_payloads[0][0], "sendMessage")
            self.assertIn("MarioGridPaper@", sent_payloads[0][1]["text"])
            self.assertIn("Grids:", sent_payloads[0][1]["text"])
            await paper_rt.public_client.shutdown()
            await prod_rt.public_client.shutdown()

            # Быстрая проверка базового StatusSnapshot без watchdog (watchdog_enabled=False -> OFF)
            off_snap = StatusSnapshot(is_paused=True, price_ws_ready=False, game_loop_interval_sec=0.1)
            self.assertIn("⚪ OFF", format_status_snapshot_html(off_snap))
            await asyncio.sleep(0)
