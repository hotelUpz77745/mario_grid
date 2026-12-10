# Path: MarioGridBot/TG/router.py
# Role: Роутер Telegram-команд MarioGridBot (Start/Stop/Status, обновляемый дашборд аналитики, график эквити, Logs)

from __future__ import annotations

import asyncio
import contextlib
from typing import Any, Optional

from aiogram import F, Router
from aiogram.filters import Command
from aiogram.types import CallbackQuery, FSInputFile, Message

from MarioGridBot.ANALYTICS.formatters import format_active_grids_html, format_analytics_dashboard_html
from MarioGridBot.ANALYTICS.plotter import MATPLOTLIB_AVAILABLE, generate_equity_curve
from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.TG.keyboards import (
    get_analytics_inline_keyboard,
    get_logs_inline_keyboard,
    get_main_keyboard,
)
from MarioGridBot.TG.log_export_service import LogExportService


class MarioGridTelegramRouter:
    """
    Роутер панели управления MarioGridBot (Dumb Executor поверх MarioGridRuntime):
    - Start / Stop / Status идемпотентны;
    - Дашборд Analytics обновляется на месте кнопкой '🔄 Обновить' + строит график эквити (matplotlib);
    - Logs — срез 1000 строк, ZIP, все ротации и Runtime Backup (.json).
    """

    def __init__(self, runtime: Any, log_service: LogExportService):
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
        r.message(Command("analytics"))(self.on_analytics)
        r.message(Command("logs"))(self.on_logs)
        r.message(F.text == "▶️ Start")(self.on_start_trading)
        r.message(F.text == "⏸️ Stop")(self.on_stop_trading)
        r.message(F.text == "ℹ️ Status")(self.on_status)
        r.message(F.text == "📊 Analytics")(self.on_analytics)
        r.message(F.text == "📜 Logs")(self.on_logs)
        r.callback_query(F.data == "mg_an_chart")(self.cb_analytics_chart)
        r.callback_query(F.data == "mg_an_grids")(self.cb_analytics_grids)
        r.callback_query(F.data == "mg_an_refresh")(self.cb_analytics_refresh)
        r.callback_query(F.data == "mg_an_csv")(self.cb_analytics_csv)
        r.callback_query(F.data == "mg_logs_tail")(self.cb_logs_tail)
        r.callback_query(F.data == "mg_logs_zip")(self.cb_logs_zip)
        r.callback_query(F.data == "mg_logs_all")(self.cb_logs_all)
        r.callback_query(F.data == "mg_logs_backup")(self.cb_logs_backup)

    def _primary_slot(self) -> Optional[Any]:
        return self.runtime.slots[0] if getattr(self.runtime, "slots", None) else None

    def format_status_text(self) -> str:
        rt = self.runtime
        run_badge = "⏸️ Paused" if getattr(rt, "is_paused", False) else "▶️ Running"
        price_ok = "🟢 Ready" if getattr(getattr(rt, "price_stream", None), "ready", None) and rt.price_stream.ready.is_set() else "🟡 Connecting"

        lines = [
            f"🕸 <b>MarioGrid Control Panel</b> (<code>LIVE HEDGE</code>)",
            f"Статус торговли: <b>{run_badge}</b>",
            f"Price WS: <b>{price_ok}</b> | SL-лупа: <code>{rt.game_loop_interval_sec:.2f}s</code>",
        ]

        slot = self._primary_slot()
        if slot is not None:
            p = slot.passport
            uds_ok = "🟢 Connected" if getattr(slot.user_stream, "is_connected", False) else "🔴 Disconnected"
            eq = slot.fsm.get_equity_usd()
            active = slot.fsm.get_active_states()
            lines.append(f"UserDataStream: <b>{uds_ok}</b>")
            lines.append("")
            lines.append(f"🎯 <b>Слот:</b> <code>{p.slot_id}</code> (<code>{p.strategy_id}</code>)")
            lines.append(
                f"Режим сетки: <code>{p.grid.mode}</code> | Зоны: <code>{p.zone_ratio.mode}</code> | "
                f"Hedge: <code>{p.hedge_mode}</code>"
            )
            lines.append(f"Сайзинг: <code>{p.sizing.mode}</code> | Монет в пуле: <code>{len(p.symbols)}</code>")
            lines.append(
                f"Equity: <b>${eq:,.2f}</b> | Активных сеток: <b>{len(active)}/{p.max_open_grids}</b>"
            )
            if active:
                lines.append("")
                for gs in active:
                    emoji = "🟢" if gs.side == "LONG" else "🔴"
                    tot = max(1, len(gs.levels) - 1)
                    lines.append(
                        f"{emoji} <code>{gs.symbol}</code> {gs.side}: "
                        f"L<code>{gs.cur_grid_index}/{tot}</code> | "
                        f"[<code>{gs.lower_price}..{gs.upper_price}</code>] SL=<code>{gs.stop_loss_price}</code> | "
                        f"fills=<code>{gs.grid_fills_count}</code>"
                    )
        return "\n".join(lines)

    def _refresh_slot_analytics(self, slot: Any) -> None:
        slot.analytics.update_active_grids(
            slot.fsm.get_active_states(),
            slot.fsm.last_prices,
            slot.fsm.get_equity_usd(),
        )

    def format_primary_analytics_text(self) -> str:
        slot = self._primary_slot()
        if slot is None:
            return "⚠️ Активные слоты не найдены."
        self._refresh_slot_analytics(slot)
        return format_analytics_dashboard_html(slot.analytics.state)

    async def on_start_trading(self, message: Message) -> None:
        changed = self.runtime.start_trading(persist_app_cfg=True)
        if not changed:
            await message.answer("ℹ️ Торговля уже запущена (<b>▶️ Running</b>).", reply_markup=get_main_keyboard(), parse_mode="HTML")
            return
        await message.answer(
            "✅ <b>Торговля запущена!</b> (<code>auto_start=true</code> сохранён).",
            reply_markup=get_main_keyboard(),
            parse_mode="HTML",
        )

    async def on_stop_trading(self, message: Message) -> None:
        changed = self.runtime.stop_trading(persist_app_cfg=True)
        if not changed:
            await message.answer("ℹ️ Торговля уже на паузе (<b>⏸️ Paused</b>).", reply_markup=get_main_keyboard(), parse_mode="HTML")
            return
        await message.answer(
            "⏸️ <b>Торговля поставлена на паузу</b> (<code>auto_start=false</code> сохранён).\n"
            "Новые сетки заблокированы. Открытые сетки, пинг-понг и SL продолжают сопровождаться.",
            reply_markup=get_main_keyboard(),
            parse_mode="HTML",
        )

    async def on_status(self, message: Message) -> None:
        await message.answer(self.format_status_text(), reply_markup=get_main_keyboard(), parse_mode="HTML")

    async def on_analytics(self, message: Message) -> None:
        await message.answer(
            self.format_primary_analytics_text(),
            reply_markup=get_analytics_inline_keyboard(),
            parse_mode="HTML",
        )

    async def cb_analytics_refresh(self, callback: CallbackQuery) -> None:
        await callback.answer("Обновлено")
        if callback.message is None:
            return
        with contextlib.suppress(Exception):
            await callback.message.edit_text(
                self.format_primary_analytics_text(),
                reply_markup=get_analytics_inline_keyboard(),
                parse_mode="HTML",
            )

    async def cb_analytics_grids(self, callback: CallbackQuery) -> None:
        await callback.answer()
        slot = self._primary_slot()
        if slot is None or callback.message is None:
            return
        self._refresh_slot_analytics(slot)
        await callback.message.answer(format_active_grids_html(slot.analytics.state), parse_mode="HTML")

    async def cb_analytics_chart(self, callback: CallbackQuery) -> None:
        await callback.answer("Строю график эквити...")
        slot = self._primary_slot()
        if slot is None or callback.message is None:
            return
        if not MATPLOTLIB_AVAILABLE:
            await callback.message.answer("⚠️ Модуль <code>matplotlib</code> не установлен.", parse_mode="HTML")
            return
        self._refresh_slot_analytics(slot)
        slot.analytics.flush()
        wait_msg = await callback.message.answer("⏳ <i>Генерация графика эквити...</i>", parse_mode="HTML")
        try:
            plot_path = await asyncio.to_thread(generate_equity_curve, slot.analytics)
        except Exception as exc:
            self.logger.error(f"[TG] Ошибка генерации графика эквити: {exc}")
            plot_path = None
        finally:
            with contextlib.suppress(Exception):
                await wait_msg.delete()

        if plot_path is None or not plot_path.exists():
            await callback.message.answer("⚠️ Не удалось построить график эквити.")
            return
        st = slot.analytics.state
        caption = (
            f"📈 <b>График эквити MarioGrid</b> (<code>{slot.passport.slot_id}</code>)\n"
            f"Equity: <b>${st['current_equity_usd']:,.2f}</b> | "
            f"Net: <b>${st['net_pnl_usd']:+,.2f}</b> (<code>{st['roi_pct']:+.2f}%</code>) | "
            f"MaxDD: <code>{st['max_drawdown_pct']:.2f}%</code>"
        )
        await callback.message.answer_photo(
            FSInputFile(str(plot_path), filename=plot_path.name),
            caption=caption,
            parse_mode="HTML",
        )

    async def cb_analytics_csv(self, callback: CallbackQuery) -> None:
        await callback.answer()
        slot = self._primary_slot()
        if slot is None or callback.message is None:
            return
        slot.analytics.flush()
        csv_path = slot.analytics.ledger_path
        if not csv_path.exists():
            await callback.message.answer("⚠️ Файл циклов ещё пуст.")
            return
        await callback.message.answer_document(
            FSInputFile(str(csv_path), filename=csv_path.name),
            caption=f"📝 <b>Cycles Ledger (.csv)</b>: <code>{slot.passport.slot_id}</code>",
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
