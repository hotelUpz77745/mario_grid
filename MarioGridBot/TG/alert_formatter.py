# Path: MarioGridBot/TG/alert_formatter.py
# Role: Рендерер доменных событий (GridOpened/GridClosed/OrphanCleaned) и StatusSnapshot в HTML для Telegram

from __future__ import annotations

from datetime import datetime, timezone
from typing import List, Optional

from MarioGridBot.CORE.events import (
    DomainEvent,
    GridClosedEvent,
    GridOpenedEvent,
    OrphanCleanedEvent,
    StatusSnapshot,
    WatchdogAlertEvent,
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
        r_acc = max(0, int(r.grid_fills_count) - int(r.peels_count))
        return (
            f"🏁 <b>GRID CLOSED {r.symbol} {r.side}</b> (<code>{r.exit_reason}</code>)\n"
            f"Вход: <code>{r.entry_price:.6g}</code> → Выход: <code>{r.exit_price:.6g}</code> | "
            f"Ping-Pong: добор <code>{r_acc}</code> | fills <b>{r.peels_count}</b>\n"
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

    if isinstance(event, WatchdogAlertEvent):
        if event.alert_kind == "LOOP_FROZEN":
            return (
                f"🚨 <b>WATCHDOG: GAME LOOP FROZEN</b>\n"
                f"Игровая лупа не подаёт сердцебиение <code>{event.age_sec:.1f}s</code> "
                f"(порог <code>{event.threshold_sec:.0f}s</code>)!"
            )
        if event.alert_kind == "LOOP_RECOVERED":
            return (
                f"✅ <b>WATCHDOG: GAME LOOP RECOVERED</b>\n"
                f"Игровая лупа возобновила работу (age=<code>{event.age_sec:.1f}s</code>)."
            )
        if event.alert_kind == "WS_SILENT":
            return (
                f"🚨 <b>WATCHDOG: PRICE WS SILENCE</b>\n"
                f"Нет тиков котировок Price WS уже <code>{event.age_sec:.1f}s</code> "
                f"(порог <code>{event.threshold_sec:.0f}s</code>)!"
            )
        if event.alert_kind == "WS_RECOVERED":
            return (
                f"✅ <b>WATCHDOG: PRICE WS RECOVERED</b>\n"
                f"Поток котировок Price WS восстановлен (age=<code>{event.age_sec:.1f}s</code>)."
            )

    return None


def format_heartbeat_status_line(snap: StatusSnapshot) -> str:
    """Компактная строка телеметрии для тихого Telegram Heartbeat."""
    state = "PAUSED" if snap.is_paused else "RUNNING"
    ws_s = "Ready" if snap.price_ws_ready else "Connecting"
    uds_s = "ON" if snap.uds_connected else "OFF"
    grids_s = f"{len(snap.active_grids)}/{snap.max_open_grids}" if snap.slot_id is not None else "0/0"
    wd_s = (
        f"ON({snap.watchdog_loop_age_sec:.1f}s/{snap.watchdog_ws_silence_sec:.1f}s)"
        if (snap.watchdog_enabled and snap.watchdog_loop_age_sec is not None and snap.watchdog_ws_silence_sec is not None)
        else "OFF"
    )
    return (
        f"State: <b>{state}</b> | WS: <code>{ws_s}</code> | UDS: <code>{uds_s}</code> | "
        f"WD: <code>{wd_s}</code> | Grids: <b>{grids_s}</b> | Eq: <b>${snap.equity_usd:,.2f}</b>"
    )


def format_status_snapshot_html(snap: StatusSnapshot) -> str:
    """Рендерит иммутабельный StatusSnapshot в HTML-карточку статуса Telegram."""
    run_badge = "⏸️ Paused" if snap.is_paused else "▶️ Running"
    price_ok = "🟢 Ready" if snap.price_ws_ready else "🟡 Connecting"
    if snap.watchdog_enabled and snap.watchdog_loop_age_sec is not None and snap.watchdog_ws_silence_sec is not None:
        wd_badge = (
            f"🟢 ON (loop <code>{snap.watchdog_loop_age_sec:.1f}s</code> | "
            f"ws <code>{snap.watchdog_ws_silence_sec:.1f}s</code>)"
        )
    else:
        wd_badge = "⚪ OFF"
    lines: List[str] = [
        f"🕸 <b>MarioGrid Control Panel</b> (<code>{snap.mode_badge}</code>)",
        f"Статус торговли: <b>{run_badge}</b>",
        f"Price WS: <b>{price_ok}</b> | SL-лупа: <code>{snap.game_loop_interval_sec:.2f}s</code>",
        f"🐶 Watchdog: <b>{wd_badge}</b>",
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
        if snap.last_scan_summary is not None or snap.last_candle_ts_ms is not None:
            bar_s = (
                datetime.fromtimestamp(snap.last_candle_ts_ms / 1000.0, tz=timezone.utc).strftime("%m-%d %H:%M UTC")
                if snap.last_candle_ts_ms is not None
                else "—"
            )
            scan_s = snap.last_scan_summary or "ожидает 04:00 UTC"
            lines.append(f"Скан Маркова: <code>{scan_s}</code> | 4H: <code>{bar_s}</code>")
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
                acc = max(0, int(g.grid_fills_count) - int(g.peels_count))
                peel_avg_s = (
                    f" (ср. <code>${0.0 if abs(g.avg_peel_usd) < 0.005 else g.avg_peel_usd:+.2f}/{g.avg_peel_pct:+.2f}%</code>)"
                    if g.peels_count > 0
                    else ""
                )
                unl_s = (
                    f" (ст.{g.open_unload_orders_count}=${g.open_unload_capital_usd:,.0f}/оч.{g.queued_unload_orders_count}=${g.queued_unload_capital_usd:,.0f})"
                    if (g.open_unload_orders_count + g.queued_unload_orders_count) > 0
                    else ""
                )
                tot_acc = g.open_acc_capital_usd + g.queued_acc_capital_usd
                acc_s = (
                    f" (ст.{g.open_acc_orders_count}=${g.open_acc_capital_usd:,.0f}/оч.{g.queued_acc_orders_count}=${g.queued_acc_capital_usd:,.0f})"
                    if (g.open_acc_orders_count + g.queued_acc_orders_count) > 0
                    else ""
                )
                pct_s = (
                    f" | баланс <code>{g.cur_unload_pct:.0f}%/{g.cur_acc_pct:.0f}%</code> (план <code>{g.plan_unload_pct:.0f}%/{g.plan_acc_pct:.0f}%</code>)"
                    if (g.cur_unload_pct + g.cur_acc_pct) > 0.0
                    else ""
                )
                cap_s = (
                    f" | Поза <code>${g.pos_capital_usd:,.0f}</code>{unl_s} / Добор <code>${tot_acc:,.0f}</code>{acc_s} / План <code>${g.planned_capital_usd:,.0f}</code>{pct_s}"
                    if g.planned_capital_usd > 0.0 or g.pos_capital_usd > 0.0 or tot_acc > 0.0
                    else ""
                )
                grid_net_s = f"${0.0 if abs(g.realized_grid_net_usd) < 0.005 else g.realized_grid_net_usd:+.2f}"
                unr_s = f"${0.0 if abs(g.unrealized_pnl_usd) < 0.005 else g.unrealized_pnl_usd:+.2f}"
                sum_s = f"${0.0 if abs(sum_pnl) < 0.005 else sum_pnl:+.2f}"
                lines.append(
                    f"{emoji} <code>{g.symbol}</code> {g.side}: "
                    f"L<code>{g.cur_grid_index}/{tot}</code> | {lim_str}"
                    f"[<code>{lo_s}..{hi_s}</code>] SL=<code>{sl_s}</code> | "
                    f"добор=<code>{acc}</code> | fills=<b>{g.peels_count}</b>{peel_avg_s} | "
                    f"Сеткой=<b>{grid_net_s}</b> | Float=<b>{unr_s}</b> (Σ <b>{sum_s}</b>){cap_s}"
                )
    if snap.is_paused:
        lines.append("")
        lines.append("💡 Для запуска торговли нажмите <b>▶️ Start</b> или отправьте <code>/run</code> / <code>старт</code>.")
    return "\n".join(lines)
