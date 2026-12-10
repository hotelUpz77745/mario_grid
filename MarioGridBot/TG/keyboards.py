# Path: MarioGridBot/TG/keyboards.py
# Role: Reply и Inline клавиатуры панели управления MarioGridBot (по образцу Mario)

from __future__ import annotations

from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup, KeyboardButton, ReplyKeyboardMarkup


def get_main_keyboard() -> ReplyKeyboardMarkup:
    """Главная Reply-клавиатура: Start, Status, Stop, Analytics, Logs."""
    return ReplyKeyboardMarkup(
        keyboard=[
            [
                KeyboardButton(text="▶️ Start"),
                KeyboardButton(text="ℹ️ Status"),
                KeyboardButton(text="⏸️ Stop"),
            ],
            [
                KeyboardButton(text="📊 Analytics"),
                KeyboardButton(text="📜 Logs"),
            ],
        ],
        resize_keyboard=True,
    )


def get_analytics_inline_keyboard() -> InlineKeyboardMarkup:
    """Inline-кнопки дашборда аналитики с обновлением и графиком эквити."""
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="📈 График эквити", callback_data="mg_an_chart"),
                InlineKeyboardButton(text="🕸 Сетки / Монеты", callback_data="mg_an_grids"),
            ],
            [
                InlineKeyboardButton(text="📝 Cycles (.csv)", callback_data="mg_an_csv"),
                InlineKeyboardButton(text="🔄 Обновить", callback_data="mg_an_refresh"),
            ],
        ]
    )


def get_logs_inline_keyboard() -> InlineKeyboardMarkup:
    """Inline-меню выгрузки логов и рантайм-бэкапа."""
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="📄 1. Срез лога (хвост 1000 строк)", callback_data="mg_logs_tail")],
            [InlineKeyboardButton(text="📦 2. Текущий лог в ZIP (all.log)", callback_data="mg_logs_zip")],
            [InlineKeyboardButton(text="📚 3. Полный архив всех ротаций (.zip)", callback_data="mg_logs_all")],
            [InlineKeyboardButton(text="💾 4. Runtime Backup (.json)", callback_data="mg_logs_backup")],
        ]
    )
