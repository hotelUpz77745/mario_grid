# Path: MarioGridBacktest/DATA/vision_sync.py
# Role: Загрузчик и кэш-менеджер 1m свечей (Binance Vision), 8h Funding и live exchangeInfo для расширенных пулов (read-only к внешним кэшам)

from __future__ import annotations

import datetime
import io
import json
import urllib.error
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

import numpy as np

from MarioGridBot.CORE.spec_manager import SpecManager
from MarioGridBacktest.DATA.trade_source import _iter_year_months, load_specs_from_exchange_info_file

VISION_BASE = "https://data.binance.vision"
FAPI_BASE = "https://fapi.binance.com"

TOP20_CLASSIC_5Y: Tuple[str, ...] = (
    "TRXUSDT", "ZECUSDT", "XMRUSDT", "NEARUSDT", "LTCUSDT",
    "AAVEUSDT", "DOTUSDT", "ALGOUSDT", "ICPUSDT", "ETCUSDT",
    "ATOMUSDT", "DASHUSDT", "FILUSDT", "VETUSDT", "XTZUSDT",
    "CRVUSDT", "GRTUSDT", "RUNEUSDT", "IOTAUSDT", "THETAUSDT",
)

TOP10_MODERN_NON_MARIO: Tuple[str, ...] = (
    "HYPEUSDT", "TAOUSDT", "QNTUSDT", "1000PEPEUSDT", "ENAUSDT",
    "ONDOUSDT", "WLDUSDT", "ARBUSDT", "JUPUSDT", "INJUSDT",
)

TOP30_NON_MARIO: Tuple[str, ...] = TOP20_CLASSIC_5Y + TOP10_MODERN_NON_MARIO


def _http_get_bytes(url: str, timeout: float = 25.0, retries: int = 3) -> Optional[bytes]:
    last_err: Optional[Exception] = None
    for _ in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "MarioGridBacktest/1.0"})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                if resp.status == 200:
                    return resp.read()
        except urllib.error.HTTPError as he:
            if he.code == 404:
                return None
            last_err = he
        except Exception as exc:
            last_err = exc
    if last_err is not None:
        raise RuntimeError(f"Download failed for {url}: {last_err}")
    return None


def _parse_kline_zip(raw_bytes: bytes) -> Tuple[np.ndarray, np.ndarray]:
    ts_l: List[int] = []
    oh_l: List[Tuple[float, float, float, float, float]] = []
    with zipfile.ZipFile(io.BytesIO(raw_bytes)) as zf:
        for name in sorted(zf.namelist()):
            if not name.lower().endswith(".csv"):
                continue
            for line in zf.read(name).decode("utf-8", errors="replace").splitlines():
                s = line.strip()
                if not s or not s[0].isdigit():
                    continue
                p = s.split(",")
                if len(p) < 6:
                    continue
                ts = int(p[0])
                if ts >= 100_000_000_000_000:
                    ts //= 1000
                ts_l.append(ts)
                oh_l.append((float(p[1]), float(p[2]), float(p[3]), float(p[4]), float(p[5])))
    if not ts_l:
        return np.empty(0, dtype=np.int64), np.empty((0, 5), dtype=np.float64)
    ts_arr = np.asarray(ts_l, dtype=np.int64)
    oh_arr = np.asarray(oh_l, dtype=np.float64)
    _, uniq = np.unique(ts_arr, return_index=True)
    return ts_arr[uniq], oh_arr[uniq]


def _parse_funding_zip(raw_bytes: bytes) -> Tuple[List[int], List[float]]:
    ts_l: List[int] = []
    rt_l: List[float] = []
    with zipfile.ZipFile(io.BytesIO(raw_bytes)) as zf:
        for name in sorted(zf.namelist()):
            for line in zf.read(name).decode("utf-8", errors="replace").splitlines():
                s = line.strip()
                if not s or not s[0].isdigit():
                    continue
                p = s.split(",")
                if len(p) >= 3:
                    ts_l.append(int(p[0]))
                    rt_l.append(float(p[2]))
    return ts_l, rt_l


def sync_live_specs(target_path: Path) -> SpecManager:
    """Скачивает свежий Binance exchangeInfo (если нет на диске) и возвращает SpecManager."""
    if not target_path.exists():
        raw = _http_get_bytes(f"{FAPI_BASE}/fapi/v1/exchangeInfo", timeout=20.0)
        if raw is None:
            raise RuntimeError("Failed to fetch exchangeInfo from Binance")
        payload = json.loads(raw.decode("utf-8"))
        compact = []
        for row in payload.get("symbols", []):
            if row.get("contractType") == "PERPETUAL" and row.get("quoteAsset") == "USDT":
                keep = [f for f in row.get("filters", []) if f.get("filterType") in ("PRICE_FILTER", "LOT_SIZE", "MIN_NOTIONAL")]
                if keep:
                    compact.append({"symbol": row["symbol"], "status": row.get("status", "TRADING"), "contractType": "PERPETUAL", "filters": keep})
        target_path.parent.mkdir(parents=True, exist_ok=True)
        target_path.write_text(json.dumps({"symbols": compact}, indent=2), encoding="utf-8")
    return load_specs_from_exchange_info_file(target_path)


def sync_1m_range(
    symbols: Sequence[str],
    start_ms: int,
    end_ms: int,
    cache_dir: Path,
    read_only_dirs: Sequence[Path],
    max_workers: int = 12,
) -> Dict[str, int]:
    """Докачивает недостающие месячные (и хвостовые дневные) 1m .npz из Binance Vision без дублирования read-only кэшей."""
    cache_dir.mkdir(parents=True, exist_ok=True)
    search_dirs = [cache_dir] + [Path(d) for d in read_only_dirs if Path(d).exists()]

    def _exists_any(fname: str) -> bool:
        return any((d / fname).exists() for d in search_dirs)

    end_dt = datetime.datetime.fromtimestamp((end_ms - 1) / 1000.0, datetime.timezone.utc).date()
    today_utc = datetime.datetime.now(datetime.timezone.utc).date()
    months = _iter_year_months(start_ms, end_ms)
    full_months = [
        ym for ym in months
        if (int(ym[:4]), int(ym[5:7])) < (today_utc.year, today_utc.month)
        and not (int(ym[:4]) == end_dt.year and int(ym[5:7]) == end_dt.month and (end_dt + datetime.timedelta(days=1)).month == end_dt.month)
    ]
    tail_months = [ym for ym in months if ym not in full_months]

    def _fetch_m(sym: str, ym: str) -> Tuple[str, str, bool]:
        fn = f"{sym}_1m_M_{ym}.npz"
        if _exists_any(fn):
            return sym, ym, True
        url = f"{VISION_BASE}/data/futures/um/monthly/klines/{sym}/1m/{sym}-1m-{ym}.zip"
        raw = _http_get_bytes(url)
        if raw is None:
            return sym, ym, False
        ts_a, oh_a = _parse_kline_zip(raw)
        if ts_a.shape[0] > 0:
            np.savez_compressed(cache_dir / fn, ts_ms=ts_a, ohlcv=oh_a)
            return sym, ym, True
        return sym, ym, False

    def _fetch_d(sym: str, d_iso: str) -> Tuple[str, str, bool]:
        fn = f"{sym}_1m_D_{d_iso}.npz"
        if _exists_any(fn):
            return sym, d_iso, True
        url = f"{VISION_BASE}/data/futures/um/daily/klines/{sym}/1m/{sym}-1m-{d_iso}.zip"
        raw = _http_get_bytes(url)
        if raw is None:
            return sym, d_iso, False
        ts_a, oh_a = _parse_kline_zip(raw)
        if ts_a.shape[0] > 0:
            np.savez_compressed(cache_dir / fn, ts_ms=ts_a, ohlcv=oh_a)
            return sym, d_iso, True
        return sym, d_iso, False

    m_jobs = [(s.upper(), ym) for s in symbols for ym in full_months if not _exists_any(f"{s.upper()}_1m_M_{ym}.npz")]
    downloaded_m, downloaded_d = 0, 0
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        for ok in pool.map(lambda x: _fetch_m(*x)[2], m_jobs):
            if ok:
                downloaded_m += 1

    d_jobs: List[Tuple[str, str]] = []
    start_dt = datetime.datetime.fromtimestamp(start_ms / 1000.0, datetime.timezone.utc).date()
    for s in symbols:
        su = s.upper()
        for ym in tail_months:
            y_i, m_i = int(ym[:4]), int(ym[5:7])
            d_c = max(start_dt, datetime.date(y_i, m_i, 1))
            while d_c.month == m_i and d_c <= end_dt:
                if not _exists_any(f"{su}_1m_D_{d_c.isoformat()}.npz"):
                    d_jobs.append((su, d_c.isoformat()))
                d_c += datetime.timedelta(days=1)
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        for ok in pool.map(lambda x: _fetch_d(*x)[2], d_jobs):
            if ok:
                downloaded_d += 1
    return {"monthly_downloaded": downloaded_m, "daily_downloaded": downloaded_d}


def sync_and_load_funding(
    symbols: Sequence[str],
    start_ms: int,
    end_ms: int,
    cache_dir: Path,
    read_only_dirs: Sequence[Path],
    max_workers: int = 8,
) -> Dict[str, Tuple[np.ndarray, np.ndarray]]:
    """Загружает 8h Funding Rate из локальных кэшей и докачивает недостающие символы/хвост до end_ms."""
    cache_dir.mkdir(parents=True, exist_ok=True)
    ro_dirs = [Path(d) for d in read_only_dirs if Path(d).exists()]
    months = _iter_year_months(start_ms, end_ms)

    def _rest_tail(sym: str, s_ms: int, e_ms: int) -> Tuple[List[int], List[float]]:
        ts_l, rt_l = [], []
        cur = int(s_ms)
        while cur < e_ms:
            raw = _http_get_bytes(f"{FAPI_BASE}/fapi/v1/fundingRate?symbol={sym}&startTime={cur}&endTime={int(e_ms)}&limit=1000", timeout=15.0)
            if not raw:
                break
            rows = json.loads(raw.decode("utf-8"))
            if not rows:
                break
            last_t = cur
            for r in rows:
                t = int(r["fundingTime"])
                ts_l.append(t)
                rt_l.append(float(r["fundingRate"]))
                last_t = t
            if len(rows) < 1000 or last_t <= cur:
                break
            cur = last_t + 1
        return ts_l, rt_l

    def _one(sym_raw: str) -> Tuple[str, Tuple[np.ndarray, np.ndarray]]:
        sym = sym_raw.upper().strip()
        primary = cache_dir / f"{sym}_funding.npz"
        ts_all: List[int] = []
        rt_all: List[float] = []
        if primary.exists():
            with np.load(primary, allow_pickle=False) as z:
                ts_a, rt_a = z["ts_ms"].astype(np.int64), z["rate"].astype(np.float64)
            if ts_a.shape[0] > 0 and int(ts_a[-1]) >= end_ms - 10 * 3_600_000:
                m = (ts_a >= start_ms) & (ts_a <= end_ms)
                return sym, (ts_a[m], rt_a[m])
            ts_all, rt_all = ts_a.tolist(), rt_a.tolist()
        else:
            for d in ro_dirs:
                cand = d / f"{sym}_funding.npz"
                if cand.exists():
                    with np.load(cand, allow_pickle=False) as z:
                        ts_all, rt_all = z["ts_ms"].astype(np.int64).tolist(), z["rate"].astype(np.float64).tolist()
                    break

        if not ts_all:
            for ym in months:
                raw = _http_get_bytes(f"{VISION_BASE}/data/futures/um/monthly/fundingRate/{sym}/{sym}-fundingRate-{ym}.zip", timeout=15.0)
                if raw:
                    t_m, r_m = _parse_funding_zip(raw)
                    ts_all.extend(t_m)
                    rt_all.extend(r_m)
        tail_s = (max(ts_all) + 1) if ts_all else start_ms
        if tail_s < end_ms - 8 * 3_600_000:
            t_r, r_r = _rest_tail(sym, tail_s, end_ms)
            ts_all.extend(t_r)
            rt_all.extend(r_r)
        if not ts_all:
            return sym, (np.empty(0, dtype=np.int64), np.empty(0, dtype=np.float64))
        ts_arr = np.asarray(ts_all, dtype=np.int64)
        rt_arr = np.asarray(rt_all, dtype=np.float64)
        _, uniq = np.unique(ts_arr, return_index=True)
        ts_arr, rt_arr = ts_arr[uniq], rt_arr[uniq]
        np.savez_compressed(primary, ts_ms=ts_arr, rate=rt_arr)
        m = (ts_arr >= start_ms) & (ts_arr <= end_ms)
        return sym, (ts_arr[m], rt_arr[m])

    out: Dict[str, Tuple[np.ndarray, np.ndarray]] = {}
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        for sym, pair in pool.map(_one, symbols):
            out[sym] = pair
    return out
