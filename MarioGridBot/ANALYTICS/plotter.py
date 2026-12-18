# Path: MarioGridBot/ANALYTICS/plotter.py
# Role: Генератор PNG-графика кривой эквити и ATH (matplotlib) для Telegram-дашборда MarioGrid

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Optional

try:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.dates as mdates
    import matplotlib.pyplot as plt
    import numpy as np

    MATPLOTLIB_AVAILABLE = True
except ImportError:
    MATPLOTLIB_AVAILABLE = False

if TYPE_CHECKING:
    from MarioGridBot.ANALYTICS.grid_analytics import GridAnalyticsManager


def generate_equity_curve(
    analytics: "GridAnalyticsManager",
    title_prefix: str = "MarioGrid",
) -> Optional[Path]:
    """Строит PNG-график движения эквити бота и абсолютного пика (ATH)."""
    if not MATPLOTLIB_AVAILABLE:
        return None

    st = analytics.state
    start_b = float(st["start_balance_usd"])
    cur_eq = float(st["current_equity_usd"])
    net_pnl = float(st["net_pnl_usd"])
    roi_pct = float(st["roi_pct"])
    tot_fees = abs(float(st.get("total_fees_usd", 0.0))) + abs(float(st.get("open_entry_fees_usd", 0.0))) + abs(float(st.get("open_accrued_fees_usd", 0.0)))
    tot_funding = float(st.get("total_funding_usd", 0.0)) + float(st.get("open_funding_usd_total", 0.0))
    peak_eq = max(float(st["peak_equity_usd"]), cur_eq, start_b)
    min_eq = min(float(st["min_equity_usd"]), cur_eq, start_b)
    max_dd_pct = float(st["max_drawdown_pct"])
    max_dd_usd = float(st["max_drawdown_usd"])
    cycles_total = int(st["cycles_total"])
    winrate_pct = float(st["winrate_pct"])
    grid_fills = int(st["grid_fills_total"]) + int(st.get("open_grid_fills_total", 0))
    peels_total = int(st.get("peels_total", 0)) + int(st.get("open_peels_total", 0))
    peel_profit_total = float(st.get("peel_realized_net_total", 0.0)) + float(st.get("open_peel_realized_net_total", 0.0))
    acc_total = max(0, grid_fills - peels_total)

    times, balances = analytics.extract_equity_series()

    series_max_idx = max(range(len(balances)), key=lambda i: balances[i])
    ath_val = max(peak_eq, balances[series_max_idx])
    peak_roi = ((ath_val - start_b) / max(1e-9, start_b)) * 100.0

    analytics.images_dir.mkdir(parents=True, exist_ok=True)
    plot_file = analytics.images_dir / f"equity_curve_{analytics.slot_id}.png"

    plt.style.use("dark_background")
    fig, ax1 = plt.subplots(figsize=(11.0, 5.8), dpi=130)
    try:
        fig.patch.set_facecolor("#0F131A")
        ax1.set_facecolor("#161B24")

        ax1.plot(times, balances, color="#29B6F6", linewidth=2.2, label="Эквити MarioGrid", zorder=4)
        ax1.axhline(
            start_b,
            color="#78909C",
            linestyle="--",
            linewidth=1.2,
            alpha=0.75,
            label=f"Старт ({start_b:,.2f} USDT)",
            zorder=3,
        )
        b_arr = np.array(balances, dtype=float)
        ax1.fill_between(times, b_arr, start_b, where=(b_arr >= start_b), color="#00D26A", alpha=0.18, interpolate=True)
        ax1.fill_between(times, b_arr, start_b, where=(b_arr < start_b), color="#FF5252", alpha=0.18, interpolate=True)

        ax1.axhline(
            ath_val,
            color="#FFD54F",
            linestyle=":",
            linewidth=1.2,
            alpha=0.7,
            label=f"ATH ({ath_val:,.2f} USDT)",
            zorder=3,
        )
        ax1.scatter(
            [times[series_max_idx]],
            [balances[series_max_idx]],
            color="#FFD54F",
            marker="*",
            s=160,
            zorder=7,
            edgecolors="#FFFFFF",
            linewidths=0.8,
        )

        end_color = "#00D26A" if net_pnl >= 0.0 else "#FF5252"
        ax1.scatter([times[-1]], [balances[-1]], color=end_color, s=60, zorder=6, edgecolors="white", linewidths=1.2)

        all_vals = list(balances) + [start_b, ath_val, min_eq]
        lo_v, hi_v = min(all_vals), max(all_vals)
        pad = max(1.0, (hi_v - lo_v) * 0.22, start_b * 0.002)
        ax1.set_ylim(lo_v - pad, hi_v + pad)

        ax2 = ax1.twinx()
        ax2.set_ylim(lo_v - pad - start_b, hi_v + pad - start_b)
        ax2.set_ylabel("Net Profit (USDT)", color="#90CAF9", fontsize=10)
        ax2.tick_params(axis="y", labelcolor="#90CAF9", labelsize=9)

        ax1.set_title(
            f"{title_prefix} — Кривая эквити ({analytics.slot_id} | {analytics.strategy_id})",
            fontsize=12.5,
            fontweight="bold",
            pad=12,
            color="#ECEFF1",
        )
        ax1.set_xlabel("UTC время", fontsize=9.5, color="#B0BEC5")
        ax1.set_ylabel("Эквити (USDT)", fontsize=9.5, color="#ECEFF1")
        ax1.grid(True, linestyle=":", alpha=0.25, color="#CFD8DC")

        ax1.xaxis.set_major_locator(mdates.AutoDateLocator(minticks=4, maxticks=8))
        ax1.xaxis.set_major_formatter(mdates.DateFormatter("%m-%d %H:%M"))
        ax1.tick_params(axis="x", rotation=26, labelsize=8.5, colors="#B0BEC5")
        ax1.legend(loc="lower left", facecolor="#161B24", edgecolor="#37474F", fontsize=8.5)

        cur_dd_usd = max(0.0, ath_val - cur_eq)
        cur_dd_pct = (cur_dd_usd / ath_val) * 100.0 if ath_val > 0.0 else 0.0
        stats_box = (
            f"ИТОГИ MARIOGRID:\n"
            f"• Net PnL (Тотал): {net_pnl:+.2f} USDT ({roi_pct:+.2f}%)\n"
            f"• Сеткой (Σ профит): {peel_profit_total:+.2f} USDT | добор {acc_total} | fills {peels_total}\n"
            f"• ATH: {ath_val:,.2f} USDT ({peak_roi:+.2f}%)\n"
            f"• Тек. DD / MaxDD: {cur_dd_pct:.2f}% (-{cur_dd_usd:.2f}) / {max_dd_pct:.2f}% (-{max_dd_usd:.2f} USDT)\n"
            f"• Циклов: {cycles_total} (WR {winrate_pct:.1f}%) | Ком.: -{tot_fees:.2f}$ | Fund: {tot_funding:+.2f}$"
        )
        ax1.text(
            0.015,
            0.96,
            stats_box,
            transform=ax1.transAxes,
            verticalalignment="top",
            fontsize=8.5,
            family="monospace",
            color="#ECEFF1",
            parse_math=False,
            bbox=dict(boxstyle="round,pad=0.4", fc="#1E2633", ec="#37474F", alpha=0.92),
            zorder=9,
        )

        fig.tight_layout()
        fig.savefig(plot_file, dpi=130)
        return plot_file
    finally:
        plt.close(fig)
