# Path: MarioGridBot/TG/router.py
# Role: Тонкий Dumb-View роутер Telegram поверх RuntimeControlPort (0 доступа к FSM/API/STORAGE)

from __future__ import annotations

import asyncio
import contextlib
from typing import Any

from aiogram import F, Router
from aiogram.filters import Command
from aiogram.types import CallbackQuery, FSInputFile, Message

from MarioGridBot.ANALYTICS.formatters import format_active_grids_html, format_analytics_dashboard_html
from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.ports import RuntimeControlPort
from MarioGridBot.TG.alert_formatter import format_status_snapshot_html, split_telegram_html
from MarioGridBot.TG.keyboards import (
    get_analytics_inline_keyboard,
    get_logs_inline_keyboard,
    get_main_keyboard,
)
from MarioGridBot.TG.log_export_service import LogExportService


_START_TEXTS = frozenset({"▶ start", "start", "старт"})
_STOP_TEXTS = frozenset({"⏸ stop", "stop", "стоп"})
_STATUS_TEXTS = frozenset({"ℹ status", "status", "статус"})
_ANALYTICS_TEXTS = frozenset({"📊 analytics", "analytics", "аналитика"})
_LOGS_TEXTS = frozenset({"📜 logs", "logs", "логи"})


def _norm_tg_btn(text: str | None) -> str:
    """Нормализует текст кнопки/команды Telegram (убирает variation selector U+FE0F и лишние пробелы)."""
    if not text:
        return ""
    return " ".join(str(text).replace("\ufe0f", "").strip().lower().split())


class MarioGridTelegramRouter:
    """
    Чистый View-роутер панели управления MarioGridBot (работает строго через RuntimeControlPort):
    - не знает про FSM, WebSocket, Binance и дисковое хранилище;
    - легко переносится в любой другой проект простым внедрением RuntimeControlPort.
    """

    def __init__(self, runtime: RuntimeControlPort, log_service: LogExportService):
        self.runtime = runtime
        self.log_service = log_service
        self.logger = UnifiedLogger("TGMarioGridRouter")
        self.router = Router(name="mariogrid_router")
        self._register_routes()

    def _register_routes(self) -> None:
        r = self.router
        r.message(Command("start"))(self.on_status)
        r.message(Command("help"))(self.on_status)
        r.message(Command("status"))(self.on_status)
        r.message(Command("run", "go"))(self.on_start_trading)
        r.message(Command("stop"))(self.on_stop_trading)
        r.message(Command("analytics"))(self.on_analytics)
        r.message(Command("logs"))(self.on_logs)
        r.message(F.text.func(lambda t: _norm_tg_btn(t) in _START_TEXTS))(self.on_start_trading)
        r.message(F.text.func(lambda t: _norm_tg_btn(t) in _STOP_TEXTS))(self.on_stop_trading)
        r.message(F.text.func(lambda t: _norm_tg_btn(t) in _STATUS_TEXTS))(self.on_status)
        r.message(F.text.func(lambda t: _norm_tg_btn(t) in _ANALYTICS_TEXTS))(self.on_analytics)
        r.message(F.text.func(lambda t: _norm_tg_btn(t) in _LOGS_TEXTS))(self.on_logs)
        r.callback_query(F.data == "mg_an_chart")(self.cb_analytics_chart)
        r.callback_query(F.data == "mg_an_grids")(self.cb_analytics_grids)
        r.callback_query(F.data == "mg_an_refresh")(self.cb_analytics_refresh)
        r.callback_query(F.data == "mg_an_csv")(self.cb_analytics_csv)
        r.callback_query(F.data == "mg_logs_tail")(self.cb_logs_tail)
        r.callback_query(F.data == "mg_logs_zip")(self.cb_logs_zip)
        r.callback_query(F.data == "mg_logs_all")(self.cb_logs_all)
        r.callback_query(F.data == "mg_logs_backup")(self.cb_logs_backup)

    def format_status_text(self) -> str:
        return format_status_snapshot_html(self.runtime.get_status_snapshot())

    def format_primary_analytics_text(self) -> str:
        st = self.runtime.get_primary_analytics_state()
        if st is None:
            return "⚠️ Активные слоты не найдены."
        return format_analytics_dashboard_html(st)

    async def on_start_trading(self, message: Message) -> None:
        changed = self.runtime.start_trading(persist_app_cfg=True)
        if changed:
            snap = self.runtime.get_status_snapshot()
            note = (
                ""
                if snap.price_ws_ready
                else "\n⏳ Идёт стартовый прогрев/подключение потоков — торговля включится сразу по завершении."
            )
            text = f"✅ <b>Торговля запущена!</b> (<code>auto_start=true</code> сохранён).{note}"
        else:
            text = "ℹ️ Торговля уже запущена (<b>▶️ Running</b>)."
        await message.answer(text, reply_markup=get_main_keyboard(), parse_mode="HTML")

    async def on_stop_trading(self, message: Message) -> None:
        changed = self.runtime.stop_trading(persist_app_cfg=True)
        text = (
            "⏸️ <b>Торговля поставлена на паузу</b> (<code>auto_start=false</code> сохранён).\n"
            "Новые сетки заблокированы. Открытые сетки, пинг-понг и SL продолжают сопровождаться."
            if changed
            else "ℹ️ Торговля уже на паузе (<b>⏸️ Paused</b>)."
        )
        await message.answer(text, reply_markup=get_main_keyboard(), parse_mode="HTML")

    async def _answer_html_chunks(self, target_msg: Message, text: str, reply_markup: Any = None) -> None:
        chunks = split_telegram_html(text)
        last_idx = len(chunks) - 1
        for i, chunk in enumerate(chunks):
            await target_msg.answer(
                chunk,
                reply_markup=(reply_markup if i == last_idx else None),
                parse_mode="HTML",
            )

    async def on_status(self, message: Message) -> None:
        await self._answer_html_chunks(message, self.format_status_text(), reply_markup=get_main_keyboard())

    async def on_analytics(self, message: Message) -> None:
        await self._answer_html_chunks(
            message,
            self.format_primary_analytics_text(),
            reply_markup=get_analytics_inline_keyboard(),
        )

    async def cb_analytics_refresh(self, callback: CallbackQuery) -> None:
        await callback.answer("Обновлено")
        if callback.message is None:
            return
        chunks = split_telegram_html(self.format_primary_analytics_text())
        with contextlib.suppress(Exception):
            await callback.message.edit_text(
                chunks[0],
                reply_markup=(get_analytics_inline_keyboard() if len(chunks) == 1 else None),
                parse_mode="HTML",
            )
            for i, chunk in enumerate(chunks[1:], start=1):
                await callback.message.answer(
                    chunk,
                    reply_markup=(get_analytics_inline_keyboard() if i == len(chunks) - 1 else None),
                    parse_mode="HTML",
                )

    async def cb_analytics_grids(self, callback: CallbackQuery) -> None:
        await callback.answer()
        if callback.message is None:
            return
        st = self.runtime.get_primary_analytics_state()
        if st is None:
            await callback.message.answer("⚠️ Активные слоты не найдены.")
            return
        await self._answer_html_chunks(callback.message, format_active_grids_html(st))

    async def cb_analytics_chart(self, callback: CallbackQuery) -> None:
        await callback.answer("Строю график эквити...")
        if callback.message is None:
            return
        wait_msg = await callback.message.answer("⏳ <i>Генерация графика эквити...</i>", parse_mode="HTML")
        try:
            plot_path = await asyncio.to_thread(self.runtime.generate_primary_equity_chart)
        except Exception as exc:
            self.logger.error(f"[TG] Ошибка генерации графика эквити: {exc}")
            plot_path = None
        finally:
            with contextlib.suppress(Exception):
                await wait_msg.delete()

        if plot_path is None or not plot_path.exists():
            await callback.message.answer("⚠️ Не удалось построить график эквити (проверьте matplotlib).")
            return

        st = self.runtime.get_primary_analytics_state() or {}
        caption = (
            f"📈 <b>График эквити MarioGrid</b> (<code>{st.get('slot_id', '—')}</code>)\n"
            f"Equity: <b>${float(st.get('current_equity_usd', 0.0)):,.2f}</b> | "
            f"Net: <b>${float(st.get('net_pnl_usd', 0.0)):+,.2f}</b> "
            f"(<code>{float(st.get('roi_pct', 0.0)):+.2f}%</code>) | "
            f"MaxDD: <code>{float(st.get('max_drawdown_pct', 0.0)):.2f}%</code>"
        )
        await callback.message.answer_photo(
            FSInputFile(str(plot_path), filename=plot_path.name),
            caption=caption,
            parse_mode="HTML",
        )

    async def cb_analytics_csv(self, callback: CallbackQuery) -> None:
        await callback.answer()
        if callback.message is None:
            return
        csv_path = self.runtime.get_primary_ledger_path()
        if csv_path is None or not csv_path.exists():
            await callback.message.answer("⚠️ Файл циклов ещё пуст.")
            return
        await callback.message.answer_document(
            FSInputFile(str(csv_path), filename=csv_path.name),
            caption=f"📝 <b>Cycles Ledger (.csv)</b>",
            parse_mode="HTML",
        )

    async def on_logs(self, message: Message) -> None:
        await message.answer(
            "📜 <b>Выберите выгрузку логов или бэкап рантайма:</b>",
            reply_markup=get_logs_inline_keyboard(),
            parse_mode="HTML",
        )

    async def cb_logs_tail(self, callback: CallbackQuery) -> None:
        await callback.answer("Готовлю срез 1000 строк...")
        await self.log_service.send_part_tail(callback, max_lines=1000)

    async def cb_logs_zip(self, callback: CallbackQuery) -> None:
        await callback.answer("Упаковываю all.log...")
        await self.log_service.send_current_zip(callback)

    async def cb_logs_all(self, callback: CallbackQuery) -> None:
        await callback.answer("Собираю ротации...")
        await self.log_service.send_all_archives(callback)

    async def cb_logs_backup(self, callback: CallbackQuery) -> None:
        await callback.answer("Создаю Runtime Backup...")
        await self.log_service.send_runtime_backup(callback)
