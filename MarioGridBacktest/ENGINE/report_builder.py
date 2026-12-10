# Path: MarioGridBacktest/ENGINE/report_builder.py
# Role: Загрузчик эталонных отчётов Mario и генератор сравнительных отчётов (Markdown, JSON и PNG график эквити)

from __future__ import annotations

import datetime
import json
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from MarioGridBot.STORAGE.json_io import atomic_write_json
from MarioGridBacktest.ENGINE.backtest_runner import BacktestRunOutput

try:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.dates as mdates
    import matplotlib.pyplot as plt

    HAS_MPL = True
except Exception:
    HAS_MPL = False


def load_mario_6m_benchmarks(mario_reports_dir: Path | str) -> List[Dict[str, Any]]:
    """Загружает эталонные полугодовые метрики простого Mario напрямую из его JSON-отчётов."""
    rdir = Path(mario_reports_dir)
    benchmarks: List[Dict[str, Any]] = []

    ev_path = rdir / "exit_variants_3passports_study.json"
    if ev_path.exists():
        data = json.loads(ev_path.read_text(encoding="utf-8"))
        variants = data.get("variants", {})
        for key, label in (("V2_PROFIT_TRAIL10", "Mario V2_PROFIT_TRAIL10 (6M, reinvest 12%)"), ("BASE", "Mario BASE (6M, reinvest 12%)")):
            rec = variants.get(key, {}).get("6m")
            if isinstance(rec, dict):
                benchmarks.append(
                    {
                        "name": label,
                        "source_file": ev_path.name,
                        "period": "2026-05-19 .. 2026-11-18 (184d, 1m)",
                        "start_balance_usd": float(rec.get("start_balance_usd", 1000.0)),
                        "end_equity_usd": float(rec.get("end_equity_usd", 0.0)),
                        "net_pnl_usd": float(rec.get("net_pnl_usd", 0.0)),
                        "roi_pct": float(rec.get("roi_pct", 0.0)),
                        "max_dd_pct": float(rec.get("max_dd_pct", 0.0)),
                        "min_equity_usd": float(rec.get("min_equity_usd", 0.0)),
                        "trades_or_cycles": int(rec.get("trades", 0)),
                        "wr_pct": float(rec.get("wr_pct", 0.0)),
                        "pf": float(rec.get("pf", 0.0)),
                        "fees_usd": float(rec.get("fees_usd", 0.0)),
                        "funding_usd": float(rec.get("funding_usd", 0.0)),
                        "hold_avg_h": float(rec.get("hold_avg_h", 0.0)),
                        "positive_months": str(rec.get("positive_months", "—")),
                    }
                )

    a_path = rdir / "alpha14_final_metrics.json"
    if a_path.exists():
        data = json.loads(a_path.read_text(encoding="utf-8"))
        rec = data.get("6m_1k")
        if isinstance(rec, dict):
            fees_raw = float(rec.get("fees_usd", 0.0))
            benchmarks.append(
                {
                    "name": "Mario Alpha14 R15 (6M, risk 1.5%)",
                    "source_file": a_path.name,
                    "period": "2026-05-19 .. 2026-11-18 (184d, 1m)",
                    "start_balance_usd": float(rec.get("start_balance_usd", 1000.0)),
                    "end_equity_usd": float(rec.get("end_equity_usd", 0.0)),
                    "net_pnl_usd": float(rec.get("net_pnl_usd", 0.0)),
                    "roi_pct": float(rec.get("roi_pct", 0.0)),
                    "max_dd_pct": float(rec.get("max_dd_pct", 0.0)),
                    "min_equity_usd": float(rec.get("min_equity_usd", 0.0)),
                    "trades_or_cycles": int(rec.get("trades", 0)),
                    "wr_pct": float(rec.get("wr_pct", 0.0)),
                    "pf": float(rec.get("pf", 0.0)),
                    "fees_usd": -abs(fees_raw),
                    "funding_usd": float(rec.get("funding_usd", 0.0)),
                    "hold_avg_h": float(rec.get("hold_avg_h", 0.0)),
                    "positive_months": str(rec.get("positive_months", "—")),
                }
            )

    return benchmarks


def render_comparison_markdown(
    output: BacktestRunOutput,
    mario_benchmarks: List[Dict[str, Any]],
) -> str:
    """Формирует прозрачный Markdown-отчёт сравнения всех паспортов MarioGrid vs Mario."""
    sorted_mg = sorted(output.summaries, key=lambda x: float(x["end_equity_usd"]), reverse=True)
    lines: List[str] = [
        f"# MarioGrid Tick-by-Tick Backtest Report ({output.start_date} .. {output.end_date})",
        "",
        f"- **Период потикового прогона:** `{output.start_date} .. {output.end_date}` (`{output.days}` дней, сырые `aggTrades` из `Cocand` + `HRON_3`, 0 дублирования на диск)",
        f"- **Всего обработано сырых трейдов:** `{output.total_ticks_scanned:,}` | **Время прогона:** `{output.elapsed_sec:.1f}s` | **Кэш прекомпиляции:** `{output.used_precompiled_cache}`",
        "- **Эталон Mario (6M из отчётов):** `2026-05-19 .. 2026-11-18` (`184` дня, перекрытие `164/184` дней = `89%`, те же 14 монет, старт `$1,000`)",
        "",
        "## 1. Сводная таблица: MarioGrid (5 паспортов, потиковый) vs Простой Mario (6M отчёты)",
        "",
        "| Стратегия | Тип | End Eq (`$`) | Net PnL (`$`) | ROI% | MaxDD% | MinEq (`$`) | Циклов / Сделок | Grid Fills | WR% | PF | Fees (`$`) | Funding (`$`) | Hold avg | +Мес |",
        "| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |",
    ]

    for s in sorted_mg:
        lines.append(
            f"| **{s['strategy_id']}** | Tick Grid | `${s['end_equity_usd']:,.2f}` | `${s['net_pnl_usd']:+,.2f}` | "
            f"`{s['roi_pct']:+.2f}%` | `{s['max_dd_pct']:.2f}%` | `${s['min_equity_usd']:,.2f}` | "
            f"`{s['cycles']}` | `{s['grid_fills_total']}` | `{s['wr_pct']:.1f}%` | `{s['pf']:.2f}` | "
            f"`${s['fees_usd']:+.2f}` | `${s['funding_usd']:+.2f}` | `{s['hold_avg_h']:.1f}h` | `{s['positive_months']}` |"
        )
    for b in mario_benchmarks:
        lines.append(
            f"| *{b['name']}* | Mario 1m | `${b['end_equity_usd']:,.2f}` | `${b['net_pnl_usd']:+,.2f}` | "
            f"`{b['roi_pct']:+.2f}%` | `{b['max_dd_pct']:.2f}%` | `${b['min_equity_usd']:,.2f}` | "
            f"`{b['trades_or_cycles']}` | `—` | `{b['wr_pct']:.1f}%` | `{b['pf']:.2f}` | "
            f"`${b['fees_usd']:+.2f}` | `${b['funding_usd']:+.2f}` | `{b['hold_avg_h']:.1f}h` | `{b['positive_months']}` |"
        )

    lines.extend(["", "## 2. Причины закрытия циклов и помесячный PnL (MarioGrid)", ""])
    for s in sorted_mg:
        lines.append(f"### `{s['strategy_id']}`")
        lines.append(f"- Причины выхода: `{json.dumps(s['exit_reasons'], ensure_ascii=False)}`")
        lines.append(f"- Помесячный PnL (`$`): `{json.dumps(s['monthly_pnl_usd'], ensure_ascii=False)}`")
        top_coins = sorted(s["per_coin"].items(), key=lambda kv: kv[1]["net_pnl_usd"], reverse=True)
        best3 = ", ".join(f"{k}: ${v['net_pnl_usd']:+.2f}" for k, v in top_coins[:3])
        worst3 = ", ".join(f"{k}: ${v['net_pnl_usd']:+.2f}" for k, v in top_coins[-3:])
        lines.append(f"- Лучшие монеты: {best3} | Слабые монеты: {worst3}")
        lines.append("")

    return "\n".join(lines)


def render_equity_comparison_png(
    output: BacktestRunOutput,
    png_path: Path,
) -> Optional[Path]:
    """Строит сравнительный график эквити всех 5 паспортов MarioGrid (matplotlib Agg)."""
    if not HAS_MPL or not output.equity_series:
        return None
    target = Path(png_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    fig, ax = plt.subplots(figsize=(11, 5.5), dpi=130)
    fig.patch.set_facecolor("#0f1419")
    ax.set_facecolor("#151c24")

    palette = ["#26a69a", "#42a5f5", "#ffca28", "#ab47bc", "#ef5350"]
    for idx, (sid, pts) in enumerate(sorted(output.equity_series.items())):
        if not pts:
            continue
        xs = [datetime.datetime.fromtimestamp(t / 1000.0, datetime.timezone.utc) for t, _ in pts]
        ys = [eq for _, eq in pts]
        ax.plot(xs, ys, label=f"{sid} (${ys[-1]:,.0f})", linewidth=1.9, color=palette[idx % len(palette)])

    ax.axhline(1000.0, color="#78909c", linestyle="--", linewidth=1.0, alpha=0.7)
    ax.set_title(
        f"MarioGrid Tick-by-Tick 6M Equity Comparison ({output.start_date} .. {output.end_date})",
        color="#eceff1",
        fontsize=12,
        pad=10,
    )
    ax.set_ylabel("Equity (USDT)", color="#cfd8dc")
    ax.tick_params(colors="#b0bec5")
    ax.grid(color="#263238", linestyle=":", linewidth=0.8)
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y-%m-%d"))
    fig.autofmt_xdate()
    leg = ax.legend(facecolor="#151c24", edgecolor="#37474f", labelcolor="#eceff1", fontsize=9)
    _ = leg
    for spine in ax.spines.values():
        spine.set_color("#37474f")
    fig.tight_layout()
    fig.savefig(target, facecolor=fig.get_facecolor())
    plt.close(fig)
    return target


def save_backtest_reports(
    output: BacktestRunOutput,
    reports_dir: Path,
    mario_reports_dir: Path | str,
    prefix: str = "halfyear_tick_comparison",
) -> Dict[str, Optional[Path]]:
    """Сохраняет JSON, Markdown и PNG отчёты сравнения в MarioGridBacktest/REPORTS/."""
    rdir = Path(reports_dir)
    rdir.mkdir(parents=True, exist_ok=True)
    mario_bench = load_mario_6m_benchmarks(mario_reports_dir)

    json_path = rdir / f"{prefix}.json"
    atomic_write_json(
        json_path,
        {
            "period": {"start_date": output.start_date, "end_date": output.end_date, "days": output.days},
            "total_ticks_scanned": output.total_ticks_scanned,
            "elapsed_sec": output.elapsed_sec,
            "used_precompiled_cache": output.used_precompiled_cache,
            "mariogrid_results": output.summaries,
            "mario_6m_benchmarks": mario_bench,
        },
    )

    md_path = rdir / f"{prefix}.md"
    md_text = render_comparison_markdown(output, mario_bench)
    md_path.write_text(md_text, encoding="utf-8")

    png_path = render_equity_comparison_png(output, rdir / f"{prefix}.png")
    return {"json": json_path, "md": md_path, "png": png_path}
