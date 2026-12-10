# Path: MarioGridBacktest/DATA/trade_source.py
# Role: Read-only загрузчики суточных aggTrades через Polars, 220д 4H-прогрева из 1m кэша, 8h Funding Rate и спецификаций

from __future__ import annotations

import datetime
import json
import zipfile
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np
import polars as pl

from MarioGridBot.CORE.models import Candle
from MarioGridBot.CORE.spec_manager import SpecManager

FOUR_H_MS: int = 14_400_000
DAY_MS: int = 86_400_000


def date_to_utc_start_ms(date_str: str) -> int:
    dt = datetime.datetime.fromisoformat(f"{date_str}T00:00:00+00:00")
    return int(dt.timestamp() * 1000)


def build_date_range(start_date: str, end_date: str) -> List[str]:
    d1 = datetime.date.fromisoformat(start_date)
    d2 = datetime.date.fromisoformat(end_date)
    out: List[str] = []
    cur = d1
    while cur <= d2:
        out.append(cur.isoformat())
        cur += datetime.timedelta(days=1)
    return out


class ReadOnlyTradeRepository:
    """
    Read-only репозиторий суточных архивов Binance Vision aggTrades:
    `{root}/{YYYY-MM-DD}/{SYMBOL}-aggTrades-{YYYY-MM-DD}.zip`.
    Никогда не копирует и не модифицирует внешние архивы (экономия диска).
    """

    MIN_VALID_ZIP_BYTES: int = 200

    def __init__(self, trade_dirs: Sequence[Path | str]):
        self.trade_dirs: List[Path] = [Path(d) for d in trade_dirs if d and Path(d).exists() and Path(d).is_dir()]

    def get_zip_path(self, symbol: str, date_str: str) -> Optional[Path]:
        sym_u = symbol.upper().strip()
        filename = f"{sym_u}-aggTrades-{date_str}.zip"
        for root in self.trade_dirs:
            cand = root / date_str / filename
            if cand.exists() and cand.stat().st_size >= self.MIN_VALID_ZIP_BYTES:
                return cand
        return None

    def audit_coverage(self, symbols: Sequence[str], start_date: str, end_date: str) -> Dict[str, Any]:
        dates = build_date_range(start_date, end_date)
        missing: List[Tuple[str, str]] = []
        found = 0
        total_bytes = 0
        for sym in symbols:
            sym_u = sym.upper().strip()
            for d in dates:
                p = self.get_zip_path(sym_u, d)
                if p is None:
                    missing.append((sym_u, d))
                else:
                    found += 1
                    total_bytes += p.stat().st_size
        return {
            "days": len(dates),
            "total_expected": len(symbols) * len(dates),
            "found_total": found,
            "missing_count": len(missing),
            "missing": missing,
            "total_zip_bytes": total_bytes,
        }


@dataclass
class DayTickBatch:
    """Собранный и отсортированный по transact_time пакет всех тиков 1 UTC-суток + точные 4H-свечи из этих же тиков."""

    date_str: str
    day_start_ms: int
    day_end_ms: int
    symbols: Tuple[str, ...]
    sym_idx: np.ndarray        # (N,) int32
    ts_ms: np.ndarray          # (N,) int64
    price: np.ndarray          # (N,) float64
    bars_4h: Dict[str, List[Candle]]
    raw_tick_count: int


def _read_symbol_day_zip(
    sym_idx: int,
    symbol: str,
    zip_path: Path,
    day_start_ms: int,
    day_end_ms: int,
) -> Tuple[int, str, np.ndarray, np.ndarray, List[Candle], int]:
    """Читает 1 суточный aggTrades.zip через Polars, проверяет валидность и строит точные 4H OHLCV из сырых трейдов."""
    with zipfile.ZipFile(zip_path, "r") as zf:
        csv_names = [n for n in zf.namelist() if n.endswith(".csv")]
        if not csv_names:
            empty_i = np.empty(0, dtype=np.int64)
            empty_f = np.empty(0, dtype=np.float64)
            return sym_idx, symbol, empty_i, empty_f, [], 0
        raw_bytes = zf.read(csv_names[0])

    df = pl.read_csv(raw_bytes)
    del raw_bytes
    col_ts = "transact_time" if "transact_time" in df.columns else df.columns[5]
    col_p = "price" if "price" in df.columns else df.columns[1]
    col_q = "quantity" if "quantity" in df.columns else df.columns[2]

    df_sel = df.select(
        [
            pl.col(col_ts).cast(pl.Int64).alias("ts"),
            pl.col(col_p).cast(pl.Float64).alias("p"),
            pl.col(col_q).cast(pl.Float64).alias("q"),
        ]
    )
    del df
    raw_count = len(df_sel)
    df_sel = df_sel.filter(
        (pl.col("ts") >= day_start_ms)
        & (pl.col("ts") < day_end_ms)
        & (pl.col("p") > 0.0)
        & (pl.col("q") >= 0.0)
    )
    if len(df_sel) == 0:
        empty_i = np.empty(0, dtype=np.int64)
        empty_f = np.empty(0, dtype=np.float64)
        return sym_idx, symbol, empty_i, empty_f, [], raw_count

    ts = df_sel["ts"].to_numpy()
    p = df_sel["p"].to_numpy()
    q = df_sel["q"].to_numpy()
    del df_sel

    if ts.shape[0] > 1 and np.any(ts[1:] < ts[:-1]):
        order = np.argsort(ts, kind="mergesort")
        ts = ts[order]
        p = p[order]
        q = q[order]

    # Точная агрегация 6 четырёхчасовых свечей суток строго из тех же сырых трейдов (0 расхождений)
    bars: List[Candle] = []
    buckets = (ts - day_start_ms) // FOUR_H_MS
    for b in range(6):
        mask = buckets == b
        if not np.any(mask):
            continue
        p_b = p[mask]
        q_b = q[mask]
        b_open = day_start_ms + b * FOUR_H_MS
        bars.append(
            Candle(
                symbol=symbol,
                open_ts_ms=b_open,
                close_ts_ms=b_open + FOUR_H_MS,
                open=float(p_b[0]),
                high=float(np.max(p_b)),
                low=float(np.min(p_b)),
                close=float(p_b[-1]),
                volume=float(np.sum(q_b)),
            )
        )
    return sym_idx, symbol, ts, p, bars, raw_count


def load_day_ticks_polars(
    repo: ReadOnlyTradeRepository,
    symbols: Sequence[str],
    date_str: str,
    max_workers: int = 8,
) -> DayTickBatch:
    """Параллельно загружает все 14 монет за 1 UTC-день, сливая их в единый стабильно отсортированный по времени поток."""
    day_start_ms = date_to_utc_start_ms(date_str)
    day_end_ms = day_start_ms + DAY_MS
    sym_tuple = tuple(s.upper().strip() for s in symbols)

    jobs: List[Tuple[int, str, Path]] = []
    for idx, sym in enumerate(sym_tuple):
        zp = repo.get_zip_path(sym, date_str)
        if zp is None:
            raise FileNotFoundError(f"Missing aggTrades zip for {sym} on {date_str}")
        jobs.append((idx, sym, zp))

    def _run_job(item: Tuple[int, str, Path]):
        return _read_symbol_day_zip(item[0], item[1], item[2], day_start_ms, day_end_ms)

    if max_workers > 1 and len(jobs) > 1:
        with ThreadPoolExecutor(max_workers=min(max_workers, len(jobs))) as pool:
            results = list(pool.map(_run_job, jobs))
    else:
        results = [_run_job(j) for j in jobs]

    sym_parts: List[np.ndarray] = []
    ts_parts: List[np.ndarray] = []
    p_parts: List[np.ndarray] = []
    bars_4h: Dict[str, List[Candle]] = {s: [] for s in sym_tuple}
    raw_total = 0

    for s_idx, sym, ts, p, bars, raw_cnt in results:
        bars_4h[sym] = bars
        raw_total += raw_cnt
        if ts.shape[0] > 0:
            sym_parts.append(np.full(ts.shape[0], s_idx, dtype=np.int32))
            ts_parts.append(ts)
            p_parts.append(p)

    if not ts_parts:
        return DayTickBatch(
            date_str=date_str,
            day_start_ms=day_start_ms,
            day_end_ms=day_end_ms,
            symbols=sym_tuple,
            sym_idx=np.empty(0, dtype=np.int32),
            ts_ms=np.empty(0, dtype=np.int64),
            price=np.empty(0, dtype=np.float64),
            bars_4h=bars_4h,
            raw_tick_count=raw_total,
        )

    all_sym = np.concatenate(sym_parts)
    all_ts = np.concatenate(ts_parts)
    all_p = np.concatenate(p_parts)
    order = np.argsort(all_ts, kind="mergesort")
    return DayTickBatch(
        date_str=date_str,
        day_start_ms=day_start_ms,
        day_end_ms=day_end_ms,
        symbols=sym_tuple,
        sym_idx=all_sym[order],
        ts_ms=all_ts[order],
        price=all_p[order],
        bars_4h=bars_4h,
        raw_tick_count=raw_total,
    )


def _iter_year_months(start_ms: int, end_ms: int) -> List[str]:
    d1 = datetime.datetime.fromtimestamp(start_ms / 1000.0, datetime.timezone.utc).date().replace(day=1)
    d2 = datetime.datetime.fromtimestamp(max(start_ms, end_ms - 1) / 1000.0, datetime.timezone.utc).date().replace(day=1)
    out: List[str] = []
    cur = d1
    while cur <= d2:
        out.append(cur.strftime("%Y-%m"))
        cur = (cur.replace(day=28) + datetime.timedelta(days=4)).replace(day=1)
    return out


def load_warmup_4h_from_1m_cache(
    warmup_dirs: Sequence[Path | str],
    symbols: Sequence[str],
    warmup_start_ms: int,
    test_start_ms: int,
) -> Dict[str, List[Candle]]:
    """
    Собирает 220-дневный 4H-прогрев строго ДО test_start_ms из read-only 1m .npz кэша Mario + CHERRY_ROD.
    Гарантия 0 look-ahead: каждая возвращаемая свеча имеет close_ts_ms <= test_start_ms.
    """
    dirs = [Path(d) for d in warmup_dirs if d and Path(d).exists() and Path(d).is_dir()]
    months = _iter_year_months(warmup_start_ms, test_start_ms)
    out: Dict[str, List[Candle]] = {}

    for sym_raw in symbols:
        sym = sym_raw.upper().strip()
        ts_chunks: List[np.ndarray] = []
        oh_chunks: List[np.ndarray] = []

        for ym in months:
            fname = f"{sym}_1m_M_{ym}.npz"
            fpath = next((d / fname for d in dirs if (d / fname).exists()), None)
            if fpath is not None:
                with np.load(fpath, allow_pickle=False) as z:
                    ts_chunks.append(z["ts_ms"].astype(np.int64))
                    oh_chunks.append(z["ohlcv"].astype(np.float64))
            else:
                # Фоллбек на суточные 1m-файлы за месяц
                y_i, m_i = int(ym[:4]), int(ym[5:7])
                d_cur = datetime.date(y_i, m_i, 1)
                while d_cur.month == m_i:
                    dfname = f"{sym}_1m_D_{d_cur.isoformat()}.npz"
                    dfp = next((d / dfname for d in dirs if (d / dfname).exists()), None)
                    if dfp is not None:
                        with np.load(dfp, allow_pickle=False) as z:
                            ts_chunks.append(z["ts_ms"].astype(np.int64))
                            oh_chunks.append(z["ohlcv"].astype(np.float64))
                    d_cur += datetime.timedelta(days=1)

        if not ts_chunks:
            raise FileNotFoundError(f"No 1m warmup data found for {sym} ({months[0]}..{months[-1]})")

        ts_all = np.concatenate(ts_chunks)
        oh_all = np.concatenate(oh_chunks)
        mask = (ts_all >= warmup_start_ms) & (ts_all < test_start_ms)
        ts_all = ts_all[mask]
        oh_all = oh_all[mask]

        # Дедупликация и строгая сортировка по времени
        _, uniq_idx = np.unique(ts_all, return_index=True)
        ts_all = ts_all[uniq_idx]
        oh_all = oh_all[uniq_idx]

        bucket_ids = ts_all // FOUR_H_MS
        change_pts = np.flatnonzero(bucket_ids[1:] != bucket_ids[:-1]) + 1
        starts = np.concatenate(([0], change_pts))
        ends = np.concatenate((change_pts, [ts_all.shape[0]]))

        candles: List[Candle] = []
        for s_i, e_i in zip(starts.tolist(), ends.tolist()):
            b_open = int(bucket_ids[s_i]) * FOUR_H_MS
            b_close = b_open + FOUR_H_MS
            if b_close > test_start_ms:
                continue
            sub = oh_all[s_i:e_i]
            candles.append(
                Candle(
                    symbol=sym,
                    open_ts_ms=b_open,
                    close_ts_ms=b_close,
                    open=float(sub[0, 0]),
                    high=float(np.max(sub[:, 1])),
                    low=float(np.min(sub[:, 2])),
                    close=float(sub[-1, 3]),
                    volume=float(np.sum(sub[:, 4])),
                )
            )
        out[sym] = candles
    return out


def load_funding_rates(
    funding_dir: Path | str,
    symbols: Sequence[str],
    start_ts_ms: int,
    end_ts_ms: int,
) -> Dict[str, Tuple[np.ndarray, np.ndarray]]:
    """Загружает read-only исторический 8h Funding Rate из кэша Mario."""
    fdir = Path(funding_dir)
    out: Dict[str, Tuple[np.ndarray, np.ndarray]] = {}
    for sym_raw in symbols:
        sym = sym_raw.upper().strip()
        fpath = fdir / f"{sym}_funding.npz"
        if not fpath.exists():
            out[sym] = (np.empty(0, dtype=np.int64), np.empty(0, dtype=np.float64))
            continue
        with np.load(fpath, allow_pickle=False) as z:
            ts = z["ts_ms"].astype(np.int64)
            rt = z["rate"].astype(np.float64)
        mask = (ts >= start_ts_ms) & (ts <= end_ts_ms)
        ts = ts[mask]
        rt = rt[mask]
        if ts.shape[0] > 1:
            order = np.argsort(ts, kind="mergesort")
            ts, rt = ts[order], rt[order]
        out[sym] = (ts, rt)
    return out


def load_benchmark_4h_from_1m_cache(
    warmup_dirs: Sequence[Path | str],
    benchmark_symbol: str,
    start_ms: int,
    end_ms: int,
) -> List[Candle]:
    """Загружает полную 4H-историю барометра (например BTCUSDT) из read-only 1m кэша строго в [start_ms, end_ms]."""
    sym = benchmark_symbol.upper().strip()
    return load_warmup_4h_from_1m_cache(warmup_dirs, [sym], start_ms, end_ms).get(sym, [])


def load_specs_from_exchange_info_file(specs_file: Path | str) -> SpecManager:
    """Загружает реальные биржевые фильтры Binance Futures из read-only файла specifications.json."""
    raw = json.loads(Path(specs_file).read_text(encoding="utf-8"))
    sm = SpecManager()
    if isinstance(raw, dict) and isinstance(raw.get("symbols"), list):
        cnt = sm.load_exchange_info_payload(raw)
        if cnt <= 0:
            raise ValueError(f"Zero symbol specs parsed from {specs_file}")
        return sm
    raise ValueError(f"Unsupported specifications format in {specs_file}")
