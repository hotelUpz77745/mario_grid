# Path: MarioGridBacktest/DATA/alt_pool_sync.py
# Role: Непересекающийся пул Binance Rank 20-40 (без Mario14 и Top-15) и атомарная докачка 6M aggTrades из Binance Vision

from __future__ import annotations

import datetime
import io
import os
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Dict, List, Sequence, Tuple

import requests

MARIO14: Tuple[str, ...] = (
    "ADAUSDT",
    "SOLUSDT",
    "AVAXUSDT",
    "DOGEUSDT",
    "1000SHIBUSDT",
    "HBARUSDT",
    "SUIUSDT",
    "UNIUSDT",
    "XRPUSDT",
    "BCHUSDT",
    "BNBUSDT",
    "ETHUSDT",
    "LINKUSDT",
    "XLMUSDT",
)

# Живые ликвидные Binance USD-M Futures рангов ~#20-#40 по капе/обороту (исключены Mario14, Top-15, стейблы, золото и 2026-листинги)
RANK20_40_MIX18: Tuple[str, ...] = (
    "NEARUSDT",
    "LTCUSDT",
    "TAOUSDT",
    "QNTUSDT",
    "1000PEPEUSDT",
    "AAVEUSDT",
    "ENAUSDT",
    "ONDOUSDT",
    "DOTUSDT",
    "ALGOUSDT",
    "ICPUSDT",
    "WLDUSDT",
    "ETCUSDT",
    "ARBUSDT",
    "JUPUSDT",
    "ATOMUSDT",
    "INJUSDT",
    "FILUSDT",
)

# 17 классических Tier-2 альтов с полной 5-летней историей (onboard <= 2021-07, без Mario14 и без Top-15 TRX/ZEC/XMR)
TIER2_CLASSIC17_5Y: Tuple[str, ...] = (
    "NEARUSDT",
    "LTCUSDT",
    "AAVEUSDT",
    "DOTUSDT",
    "ALGOUSDT",
    "ICPUSDT",
    "ETCUSDT",
    "ATOMUSDT",
    "FILUSDT",
    "DASHUSDT",
    "VETUSDT",
    "CRVUSDT",
    "GRTUSDT",
    "RUNEUSDT",
    "XTZUSDT",
    "IOTAUSDT",
    "THETAUSDT",
)

if set(RANK20_40_MIX18) & set(MARIO14):
    raise RuntimeError("RANK20_40_MIX18 intersects MARIO14")
if set(TIER2_CLASSIC17_5Y) & set(MARIO14):
    raise RuntimeError("TIER2_CLASSIC17_5Y intersects MARIO14")

_VISION_DAILY_AGG_URL = "https://data.binance.vision/data/futures/um/daily/aggTrades/{sym}/{sym}-aggTrades-{date_str}.zip"
_TLS = threading.local()


def _get_session() -> requests.Session:
    sess = getattr(_TLS, "session", None)
    if sess is None:
        sess = requests.Session()
        adapter = requests.adapters.HTTPAdapter(pool_connections=16, pool_maxsize=16)
        sess.mount("https://", adapter)
        _TLS.session = sess
    return sess


def _iter_dates(start_date: str, end_date: str) -> List[str]:
    d0 = datetime.date.fromisoformat(start_date)
    d1 = datetime.date.fromisoformat(end_date)
    out: List[str] = []
    cur = d0
    while cur <= d1:
        out.append(cur.strftime("%Y-%m-%d"))
        cur += datetime.timedelta(days=1)
    return out


def _download_one_aggtrades_zip(
    sym: str,
    date_str: str,
    target_path: Path,
) -> Tuple[str, int]:
    if target_path.exists() and target_path.stat().st_size > 100:
        return "cached", 0

    url = _VISION_DAILY_AGG_URL.format(sym=sym, date_str=date_str)
    sess = _get_session()
    last_err = ""
    for attempt in range(4):
        try:
            resp = sess.get(url, timeout=30)
            if resp.status_code == 404:
                return "missing_404", 0
            resp.raise_for_status()
            raw = resp.content
            with zipfile.ZipFile(io.BytesIO(raw), "r") as zf:
                names = zf.namelist()
                if not names:
                    raise zipfile.BadZipFile("empty zip archive")
            target_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = target_path.with_name(f"{target_path.name}.{threading.get_ident()}.tmp")
            tmp.write_bytes(raw)
            os.replace(tmp, target_path)
            return "downloaded", len(raw)
        except Exception as exc:
            last_err = str(exc)
            time.sleep(0.5 * (2**attempt))
    return f"error:{last_err[:80]}", 0


def sync_aggtrades_range(
    symbols: Sequence[str],
    start_date: str,
    end_date: str,
    cache_dir: Path,
    read_only_dirs: Sequence[Path],
    max_workers: int = 12,
    verbose: bool = True,
) -> Dict[str, Any]:
    """Докачивает недостающие суточные aggTrades .zip в cache_dir/{YYYY-MM-DD}/, переиспользуя read_only_dirs."""
    cdir = Path(cache_dir)
    ro_list = [Path(d) for d in read_only_dirs]
    dates = _iter_dates(start_date, end_date)
    clean_syms = [str(s).upper().strip() for s in symbols]

    ro_hits = 0
    cache_hits = 0
    todo: List[Tuple[str, str, Path]] = []

    for ds in dates:
        for sym in clean_syms:
            fname = f"{sym}-aggTrades-{ds}.zip"
            found_ro = any((r / ds / fname).exists() and (r / ds / fname).stat().st_size > 100 for r in ro_list)
            if found_ro:
                ro_hits += 1
                continue
            dst = cdir / ds / fname
            if dst.exists() and dst.stat().st_size > 100:
                cache_hits += 1
                continue
            todo.append((sym, ds, dst))

    if verbose:
        print(
            f"aggTrades sync audit ({start_date}..{end_date}, {len(clean_syms)} syms, {len(dates)}d): "
            f"total={len(dates)*len(clean_syms)} | ro_hits={ro_hits} | cached={cache_hits} | to_download={len(todo)}",
            flush=True,
        )

    downloaded = 0
    bytes_dl = 0
    errors: List[str] = []
    if todo:
        t0 = time.time()
        with ThreadPoolExecutor(max_workers=max(1, int(max_workers))) as pool:
            futs = {pool.submit(_download_one_aggtrades_zip, sym, ds, dst): (sym, ds) for sym, ds, dst in todo}
            done_cnt = 0
            for fut in as_completed(futs):
                sym, ds = futs[fut]
                status, sz = fut.result()
                done_cnt += 1
                if status == "downloaded":
                    downloaded += 1
                    bytes_dl += sz
                elif status == "cached":
                    cache_hits += 1
                else:
                    errors.append(f"{sym}@{ds}:{status}")
                if verbose and (done_cnt % 250 == 0 or done_cnt == len(todo)):
                    elapsed = max(0.1, time.time() - t0)
                    gb_dl = bytes_dl / (1024**3)
                    print(
                        f"  aggTrades progress: {done_cnt}/{len(todo)} | dl={downloaded} ({gb_dl:.2f} GB) | errs={len(errors)} | {elapsed:.1f}s",
                        flush=True,
                    )

    return {
        "total_expected": len(dates) * len(clean_syms),
        "ro_hits": ro_hits,
        "cached": cache_hits,
        "downloaded": downloaded,
        "gb_downloaded": round(bytes_dl / (1024**3), 3),
        "error_count": len(errors),
        "errors": errors[:20],
    }
