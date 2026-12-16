# Path: MarioGridBot/ANALYTICS/formatters.py
# Role: HTML-форматтеры для Telegram-дашборда аналитики, статуса и карточек активных сеток

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, List


def _fmt_num(val: Any) -> str:
    if val is None:
        return "—"
    try:
        return f"{float(val):.6g}"
    except (TypeError, ValueError):
        return str(val)


def format_analytics_dashboard_html(state: Dict[str, Any]) -> str:
    """Компактное обновляемое табло аналитики (по образцу MarioBot)."""
    start_b = float(state["start_balance_usd"])
    cur_eq = float(state["current_equity_usd"])
    peak_eq = max(float(state["peak_equity_usd"]), cur_eq, start_b)
    peak_roi = ((peak_eq - start_b) / max(1e-9, start_b)) * 100.0
    open_l = int(state["open_long_grids"])
    open_s = int(state["open_short_grids"])
    upd_ts = state.get("updated_ts_ms")
    upd_str = (
        datetime.fromtimestamp(float(upd_ts) / 1000.0, tz=timezone.utc).strftime("%H:%M:%S UTC")
        if upd_ts
        else "—"
    )
    ex_map = state.get("exit_reasons") or {}
    ex_line = (
        "\nВыходы: " + " | ".join(f"<code>{k}={v}</code>" for k, v in sorted(ex_map.items()))
        if ex_map
        else ""
    )
    open_grid_real = float(state.get("open_realized_grid_pnl_usd", 0.0))
    open_entry_fees = float(state.get("open_entry_fees_usd", 0.0))
    entry_fee_tag = f" | Вход: <code>-${open_entry_fees:.2f}</code>" if open_entry_fees > 0.0 else ""
    closed_fills = int(state["grid_fills_total"])
    open_fills = int(state.get("open_grid_fills_total", 0))
    total_fills = closed_fills + open_fills
    fills_str = (
        f"<b>{total_fills}</b> (закр: <code>{closed_fills}</code> | акт: <code>{open_fills}</code>)"
        if open_fills > 0
        else f"<b>{closed_fills}</b>"
    )
    closed_peels = int(state.get("peels_total", 0))
    open_peels = int(state.get("open_peels_total", 0))
    total_peels = closed_peels + open_peels
    tot_peel_net = float(state.get("peel_realized_net_total", 0.0)) + float(state.get("open_peel_realized_net_total", 0.0))
    tot_peel_pct = float(state.get("peel_move_pct_total", 0.0)) + float(state.get("open_peel_move_pct_total", 0.0))
    avg_peel_tag = (
        f" | ср. чек: <b>${tot_peel_net / total_peels:+.2f}</b> (<code>+{tot_peel_pct / total_peels:.2f}%</code>)"
        if total_peels > 0
        else ""
    )
    peels_str = (
        f"<b>{total_peels}</b> (закр: <code>{closed_peels}</code> | акт: <code>{open_peels}</code>){avg_peel_tag}"
        if open_peels > 0
        else f"<b>{closed_peels}</b>{avg_peel_tag}"
    )
    active_detail = state.get("active_grids_detail") or []
    pos_lines: List[str] = []
    if active_detail:
        pos_lines.append("")
        pos_lines.append("📌 <b>Позиции по сторонам (пиллинг / капитал):</b>")
        for g in active_detail:
            emoji = "🟢" if g["side"] == "LONG" else "🔴"
            peels = int(g.get("peels_count", 0))
            fills = int(g.get("grid_fills_count", 0))
            real_net = float(g.get("realized_grid_net_usd", 0.0))
            tot_v = float(g.get("total_cycle_pnl_usd", real_net + float(g.get("unrealized_pnl_usd", 0.0))))
            avg_u = float(g.get("avg_peel_usd", 0.0))
            avg_p = float(g.get("avg_peel_pct", 0.0))
            peel_avg_s = f" | ср. <b>${avg_u:+.2f}</b> (<code>{avg_p:+.2f}%</code>)" if peels > 0 else ""
            pos_cap = float(g.get("pos_capital_usd", 0.0))
            open_cap = float(g.get("open_acc_capital_usd", 0.0))
            q_cap = float(g.get("queued_acc_capital_usd", 0.0))
            plan_cap = float(g.get("planned_capital_usd", 0.0))
            cap_s = (
                f"\n  Капитал: Поза <code>${pos_cap:,.0f}</code> | В сетке(орд./очер.): <code>${open_cap:,.0f} / ${q_cap:,.0f}</code> | План <code>${plan_cap:,.0f}</code>"
                if plan_cap > 0.0 or pos_cap > 0.0
                else ""
            )
            pos_lines.append(
                f"• {emoji} <code>{g['symbol']}</code> {g['side']}: "
                f"пиллинг <b>{peels}</b> (fills <code>{fills}</code>{peel_avg_s}) | "
                f"Сеткой <b>${real_net:+.2f}</b> | Σ <b>${tot_v:+.2f}</b>{cap_s}"
            )
    pos_block = ("\n" + "\n".join(pos_lines)) if pos_lines else ""
    return (
        f"📊 <b>MarioGrid Analytics</b> (<code>{state['slot_id']}</code>)\n"
        f"Паспорт: <code>{state['strategy_id']}</code>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"Старт: <code>${start_b:,.2f}</code> → Equity: <b>${cur_eq:,.2f}</b>\n"
        f"Net PnL: <b>${state['net_pnl_usd']:+,.2f}</b> (<b>{state['roi_pct']:+.2f}%</b>)\n"
        f"[Real закр.: <code>${state['realized_pnl_usd']:+.2f}</code> | Сетка акт.: <code>${open_grid_real:+.2f}</code> | Float: <code>${state['unrealized_pnl_usd']:+.2f}</code>{entry_fee_tag}]\n"
        f"🏆 ATH: <code>${peak_eq:,.2f}</code> (<code>{peak_roi:+.2f}%</code>) | MinEq: <code>${state['min_equity_usd']:,.2f}</code>\n"
        f"MaxDD: <code>{state['max_drawdown_pct']:.2f}%</code> (<code>${state['max_drawdown_usd']:,.2f}</code>)\n"
        f"Циклов: <b>{state['cycles_total']}</b> | WR: <b>{state['winrate_pct']:.1f}%</b> | PF: <b>{state['profit_factor']:.2f}</b>\n"
        f"Пиллинг (Ping-Pong): {peels_str} | Fills: {fills_str}\n"
        f"Комиссии: <code>-${abs(state['total_fees_usd']):,.2f}</code> | Funding: <code>${state['total_funding_usd']:+,.2f}</code>\n"
        f"Активных сеток: <b>{open_l + open_s}</b> (<code>{open_l}L / {open_s}S</code>)"
        f"{pos_block}"
        f"{ex_line}\n"
        f"🕒 <i>Обновлено: {upd_str}</i>"
    )


def format_active_grids_html(state: Dict[str, Any]) -> str:
    """Подробная сводка по открытым сеткам и статистике по сторонам монет."""
    lines: List[str] = [f"🕸 <b>Активные сетки ({state['slot_id']})</b>"]
    active = state.get("active_grids_detail") or []
    if not active:
        lines.append("<i>Активных сеток сейчас нет.</i>")
    else:
        for g in active:
            emoji = "🟢" if g["side"] == "LONG" else "🔴"
            tot = max(1, int(g["total_levels"]) - 1)
            cur_idx = g["cur_grid_index"] if g["cur_grid_index"] is not None else "?"
            real_net = float(g.get("realized_grid_net_usd", 0.0))
            unr_v = float(g.get("unrealized_pnl_usd", 0.0))
            tot_v = float(g.get("total_cycle_pnl_usd", real_net + unr_v))
            fills = int(g.get("grid_fills_count", 0))
            peels = int(g.get("peels_count", 0))
            acc = int(g.get("accumulate_fills_count", max(0, fills - peels)))
            avg_u = float(g.get("avg_peel_usd", 0.0))
            avg_p = float(g.get("avg_peel_pct", 0.0))
            peel_s = f"ср. ${avg_u:+.2f} / +{avg_p:.2f}% | " if peels > 0 else ""
            pos_cap = float(g.get("pos_capital_usd", 0.0))
            open_cap = float(g.get("open_acc_capital_usd", 0.0))
            q_cap = float(g.get("queued_acc_capital_usd", 0.0))
            plan_cap = float(g.get("planned_capital_usd", 0.0))
            lines.append(
                f"\n{emoji} <b>{g['symbol']} {g['side']}</b> [<code>L{cur_idx}/{tot}</code> | lim: <code>{g['open_limits']}</code>]\n"
                f"  Цена: <code>{_fmt_num(g['cur_price'])}</code> | Avg: <code>{_fmt_num(g['avg_entry_price'])}</code> | Qty: <code>{_fmt_num(g['position_qty'])}</code>\n"
                f"  Капитал: Поза <code>${pos_cap:,.0f}</code> | В сетке(орд./очер.): <code>${open_cap:,.0f} / ${q_cap:,.0f}</code> | План: <code>${plan_cap:,.0f}</code>\n"
                f"  Диапазон: <code>{_fmt_num(g['lower_price'])} .. {_fmt_num(g['upper_price'])}</code> | SL: <code>{_fmt_num(g['stop_loss_price'])}</code>\n"
                f"  Пиллинг (Ping-Pong): <b>{peels}</b> ({peel_s}добор: <code>{acc}</code> | fills: <code>{fills}</code>)\n"
                f"  Сеткой: <b>${real_net:+.2f}</b> | Float: <b>${unr_v:+.2f}</b> | Σ: <b>${tot_v:+.2f}</b>"
            )

    per_side = state.get("per_side") or {}
    traded_sides = [(k, c) for k, c in per_side.items() if int(c.get("cycles", 0)) > 0]
    if traded_sides:
        traded_sides.sort(key=lambda item: float(item[1]["net_pnl_usd"]), reverse=True)
        lines.append("\n📊 <b>Итоги по сторонам:</b>")
        for _, c in traded_sides:
            wr = (c["wins"] / c["cycles"] * 100.0) if c["cycles"] > 0 else 0.0
            c_peels = int(c.get("peels", 0))
            p_net = float(c.get("peel_realized_net_usd", 0.0))
            p_pct = float(c.get("peel_move_pct_sum", 0.0))
            avg_s = f" (ср. ${p_net / c_peels:+.2f} / +{p_pct / c_peels:.2f}%)" if c_peels > 0 else ""
            s_em = "🟢" if c.get("side") == "LONG" else "🔴"
            lines.append(
                f"• {s_em} <code>{c['symbol']}</code> {c['side']}: <b>${c['net_pnl_usd']:+.2f}</b> "
                f"(циклов: {c['cycles']}, WR: {wr:.0f}%, пиллинг: {c_peels}{avg_s}, fills: {c['grid_fills']}, SL: {c['sl_count']})"
            )
    else:
        per_coin = state.get("per_coin") or {}
        traded = [(sym, c) for sym, c in per_coin.items() if int(c.get("cycles", 0)) > 0]
        if traded:
            traded.sort(key=lambda item: float(item[1]["net_pnl_usd"]), reverse=True)
            lines.append("\n🪙 <b>Итоги по монетам:</b>")
            for sym, c in traded:
                wr = (c["wins"] / c["cycles"] * 100.0) if c["cycles"] > 0 else 0.0
                c_peels = int(c.get("peels", 0))
                lines.append(
                    f"• <code>{sym}</code>: <b>${c['net_pnl_usd']:+.2f}</b> "
                    f"(циклов: {c['cycles']}, WR: {wr:.0f}%, пиллинг: {c_peels}, fills: {c['grid_fills']}, SL: {c['sl_count']})"
                )
    return "\n".join(lines)
