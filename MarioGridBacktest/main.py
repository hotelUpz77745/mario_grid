# Path: MarioGridBacktest/main.py
# Role: CLI-точка входа потикового бэктеста MarioGridBacktest (--check, --precompile-only, --raw, --start, --end, --passports)

from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path
from typing import List, Optional

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from MarioGridBacktest.DATA.trade_source import ReadOnlyTradeRepository
from MarioGridBacktest.ENGINE.backtest_runner import TickBacktestRunner
from MarioGridBacktest.ENGINE.report_builder import load_mario_6m_benchmarks, save_backtest_reports


def _parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="MarioGridBacktest: Tick-by-Tick aggTrades Backtester")
    p.add_argument("--check", action="store_true", help="Проверить конфиг, покрытие aggTrades и эталоны Mario без запуска")
    p.add_argument("--precompile-only", action="store_true", help="Построить/проверить кэш прекомпиляции 4H+Markov")
    p.add_argument("--force-recompile", action="store_true", help="Принудительно пересобрать прекомпилированный кэш")
    p.add_argument("--raw", action="store_true", help="Эталонный RAW-режим (без коридорного сканера, для сверки паритета)")
    p.add_argument("--no-jit", action="store_true", help="Отключить Numba JIT (чистый Python коридорный сканер)")
    p.add_argument("--start", type=str, default=None, help="Начальная дата YYYY-MM-DD (по умолчанию из backtest.json)")
    p.add_argument("--end", type=str, default=None, help="Конечная дата YYYY-MM-DD (по умолчанию из backtest.json)")
    p.add_argument("--passports", type=str, default=None, help="Список паспортов через запятую")
    p.add_argument("--prefix", type=str, default="halfyear_tick_comparison", help="Префикс файлов отчёта")
    return p.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> None:
    args = _parse_args(argv)
    bt_dir = Path(__file__).resolve().parent
    runner = TickBacktestRunner(bt_dir)
    p_filter = [x.strip() for x in args.passports.split(",")] if args.passports else None
    passports = runner.build_passports(p_filter)

    s_date = args.start or str(runner.cfg["period"]["start_date"])
    e_date = args.end or str(runner.cfg["period"]["end_date"])
    symbols = [str(s).upper().strip() for s in runner.cfg["symbols"]]
    repo = ReadOnlyTradeRepository(runner.cfg["data_sources"]["trades_dirs"])
    cov = repo.audit_coverage(symbols, s_date, e_date)
    mario_bench = load_mario_6m_benchmarks(runner.cfg["data_sources"]["mario_reports_dir"])

    print(
        f"MarioGridBacktest | period={s_date}..{e_date} ({cov['days']}d) | "
        f"symbols={len(symbols)} | passports={[p.strategy_id for p in passports]} | "
        f"aggTrades={cov['found_total']}/{cov['total_expected']} (missing={cov['missing_count']}) | "
        f"mario_benchmarks={len(mario_bench)}"
    )
    if args.check:
        if cov["missing_count"] > 0:
            raise SystemExit(f"Missing aggTrades files: {cov['missing'][:5]}")
        return

    out = asyncio.run(
        runner.run(
            start_date=s_date,
            end_date=e_date,
            passport_filter=p_filter,
            use_jit=not args.no_jit,
            raw_mode=args.raw,
            force_recompile=args.force_recompile,
            precompile_only=args.precompile_only,
        )
    )
    if args.precompile_only:
        print(f"Precompile ready: {out.precompiled_cache_path} (used_cache={out.used_precompiled_cache}, {out.elapsed_sec}s)")
        return

    reports_dir = (bt_dir / str(runner.cfg["paths"]["reports_dir"])).resolve()
    saved = save_backtest_reports(out, reports_dir, runner.cfg["data_sources"]["mario_reports_dir"], prefix=args.prefix)
    print(f"\nCompleted {out.total_ticks_scanned:,} ticks in {out.elapsed_sec:.1f}s")
    print(f"Reports saved: md={saved['md']} | json={saved['json']} | png={saved['png']}\n")
    if saved["md"] is not None:
        print(saved["md"].read_text(encoding="utf-8"))


if __name__ == "__main__":
    main()
