# Path: MarioGridBot/TG/alert_formatter.py
# Role: Рендерер доменных событий (GridOpened/GridClosed/OrphanCleaned) и StatusSnapshot в HTML для Telegram

from __future__ import annotations

from typing import List, Optional

from MarioGridBot.CORE.events import (
    DomainEvent,
    GridClosedEvent,
    GridOpenedEvent,
    OrphanCleanedEvent,
    StatusSnapshot,
)


def format_domain_event_html(event: DomainEvent) -> Optional[str]:
    """Преобразует чистое доменное событие ядра в HTML-уведомление Telegram."""
    if isinstance(event, GridOpenedEvent):
        tot = max(1, event.total_levels - 1)
        return (
            f"🕸 <b>GRID OPEN {event.symbol} {event.side}</b> "
            f"(<code>{event.grid_mode}</code> | <code>{event.atr_cap_mode}</code>)\n"
            f"ТВХ: <code>{event.entry_price:.6g}</code> | Qty: <code>{event.entry_qty}</code> | "
            f"Бюджет: <code>${event.allocated_notional_usd:.2f}</code>\n"
            f"Сетка: <code>{event.lower_price:.6g} .. {event.upper_price:.6g}</code> | "
            f"SL: <code>{event.stop_loss_price:.6g}</code>\n"
            f"Ползунок: <code>L{event.cur_grid_index}/{tot}</code> | Лимиток: <code>{event.placed_limits_count}</code>"
        )

    if isinstance(event, GridClosedEvent):
        r = event.record
        detail_line = f"\n<i>{r.exit_detail}</i>" if r.exit_detail else ""
        return (
            f"🏁 <b>GRID CLOSED {r.symbol} {r.side}</b> (<code>{r.exit_reason}</code>)\n"
            f"Вход: <code>{r.entry_price:.6g}</code> → Выход: <code>{r.exit_price:.6g}</code> | "
            f"Сработок сетки: <code>{r.grid_fills_count}</code>\n"
            f"Gross: <code>${r.gross_pnl_usd:+.2f}</code> | Fee: <code>-${abs(r.fees_usd):.2f}</code> | "
            f"Fund: <code>${r.funding_usd:+.2f}</code>\n"
            f"Net PnL: <b>${r.net_pnl_usd:+.2f}</b> | Equity: <code>${event.equity_after_usd:,.2f}</code>"
            f"{detail_line}"
        )

    if isinstance(event, OrphanCleanedEvent):
        return (
            f"⚠️ <b>DESTRUCTIVE CLEANUP {event.symbol} {event.side}</b>\n"
            f"На бирже обнаружена поза без сетки (qty=<code>{event.liquidated_qty}</code>).\n"
            f"Лимитки отменены, позиция ликвидирована MARKET, стейт сброшен в <code>IDLE</code>."
        )

    return None


def format_status_snapshot_html(snap: StatusSnapshot) -> str:
    """Рендерит иммутабельный StatusSnapshot в HTML-карточку статуса Telegram."""
    run_badge = "⏸️ Paused" if snap.is_paused else "▶️ Running"
    price_ok = "🟢 Ready" if snap.price_ws_ready else "🟡 Connecting"
    lines: List[str] = [
        f"🕸 <b>MarioGrid Control Panel</b> (<code>{snap.mode_badge}</code>)",
        f"Статус торговли: <b>{run_badge}</b>",
        f"Price WS: <b>{price_ok}</b> | SL-лупа: <code>{snap.game_loop_interval_sec:.2f}s</code>",
    ]

    if snap.slot_id is not None:
        uds_ok = "🟢 Connected" if snap.uds_connected else "🔴 Disconnected"
        lines.append(f"UserDataStream: <b>{uds_ok}</b>")
        lines.append("")
        lines.append(f"🎯 <b>Слот:</b> <code>{snap.slot_id}</code> (<code>{snap.strategy_id}</code>)")
        lines.append(
            f"Режим сетки: <code>{snap.grid_mode}</code> | ATR-cap: <code>{snap.atr_cap_mode}</code> | "
            f"Hedge: <code>{snap.hedge_mode}</code>"
        )
        lines.append(f"Сайзинг: <code>{snap.sizing_mode}</code> | Монет в пуле: <code>{snap.symbols_count}</code>")
        lines.append(
            f"Equity: <b>${snap.equity_usd:,.2f}</b> | "
            f"Активных сеток: <b>{len(snap.active_grids)}/{snap.max_open_grids}</b>"
        )
        if snap.active_grids:
            lines.append("")
            for g in snap.active_grids:
                emoji = "🟢" if g.side == "LONG" else "🔴"
                tot = max(1, g.total_levels - 1)
                lim_str = (
                    f"lim=<code>{g.open_limits_count}/{g.target_limits_count}</code> | "
                    if g.target_limits_count > 0
                    else ""
                )
                sum_pnl = g.realized_grid_net_usd + g.unrealized_pnl_usd
                lo_s = f"{g.lower_price:.6g}" if g.lower_price is not None else "—"
                hi_s = f"{g.upper_price:.6g}" if g.upper_price is not None else "—"
                sl_s = f"{g.stop_loss_price:.6g}" if g.stop_loss_price is not None else "—"
                lines.append(
                    f"{emoji} <code>{g.symbol}</code> {g.side}: "
                    f"L<code>{g.cur_grid_index}/{tot}</code> | {lim_str}"
                    f"[<code>{lo_s}..{hi_s}</code>] SL=<code>{sl_s}</code> | "
                    f"fills=<code>{g.grid_fills_count}</code> | "
                    f"Сеткой=<b>${g.realized_grid_net_usd:+.2f}</b> | Float=<b>${g.unrealized_pnl_usd:+.2f}</b> (Σ <b>${sum_pnl:+.2f}</b>)"
                )
    if snap.is_paused:
        lines.append("")
        lines.append("💡 Для запуска торговли нажмите <b>▶️ Start</b> или отправьте <code>/run</code> / <code>старт</code>.")
    return "\n".join(lines)
