# Path: MarioGridBot/CORE/spec_manager.py
# Role: Доменный менеджер биржевых спецификаций (Decimal tickSize, stepSize, minQty, minNotional; без сетевых вызовов)

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from decimal import Decimal, ROUND_DOWN, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, Optional


@dataclass(frozen=True, slots=True)
class SymbolSpec:
    symbol: str
    tick_size: Decimal
    step_size: Decimal
    min_qty: Decimal
    min_notional_usd: float


class SpecManager:
    """
    Чистый доменный менеджер округления цен/объёмов строго по правилам Binance USD-M Futures:
    - загружает спецификации из CACHE/specifications.json;
    - обновление выполняется только через DI-fetcher;
    - работает через Decimal для исключения ошибок float-представления.
    """

    def __init__(
        self,
        specs_cfg: Optional[Dict[str, Dict[str, Any]]] = None,
        cache_path: Optional[Path] = None,
        ttl_sec: float = 86400.0,
    ):
        self._specs: Dict[str, SymbolSpec] = {}
        self.cache_path: Optional[Path] = Path(cache_path) if cache_path is not None else None
        self.ttl_sec: float = float(ttl_sec)
        self._last_loaded_ts: Optional[float] = None

        if specs_cfg:
            for sym, raw in specs_cfg.items():
                self.upsert_spec(
                    symbol=sym,
                    tick_size=raw["tick_size"],
                    step_size=raw["step_size"],
                    min_qty=raw["min_qty"],
                    min_notional_usd=float(raw["min_notional_usd"]),
                )
            self._last_loaded_ts = time.time()

    def is_cache_stale(self) -> bool:
        if self.cache_path is None or not self.cache_path.exists():
            return True
        return (time.time() - self.cache_path.stat().st_mtime) >= self.ttl_sec

    def has_spec(self, symbol: str) -> bool:
        return symbol.upper().strip() in self._specs

    def load_from_cache_if_exists(self) -> int:
        if self.cache_path is None or not self.cache_path.exists():
            return 0
        raw = json.loads(self.cache_path.read_text(encoding="utf-8"))
        count = self.load_exchange_info_payload(raw)
        self._last_loaded_ts = time.time()
        return count

    async def refresh_from_exchange_async(
        self,
        fetcher: Callable[[], Awaitable[Dict[str, Any]]],
    ) -> int:
        payload = await fetcher()
        return self._save_and_load_payload(payload)

    def _save_and_load_payload(self, payload: Dict[str, Any]) -> int:
        compact_symbols = []
        for row in payload.get("symbols", []):
            if not isinstance(row, dict) or "symbol" not in row:
                continue
            keep_filters = [
                f for f in row.get("filters", [])
                if isinstance(f, dict) and f.get("filterType") in ("PRICE_FILTER", "LOT_SIZE", "MIN_NOTIONAL")
            ]
            if keep_filters:
                compact_symbols.append(
                    {
                        "symbol": str(row["symbol"]).upper().strip(),
                        "status": row.get("status", "TRADING"),
                        "contractType": row.get("contractType", "PERPETUAL"),
                        "filters": keep_filters,
                    }
                )
        out_payload = {"updated_ts_ms": int(time.time() * 1000), "symbols": compact_symbols}
        if self.cache_path is not None:
            self.cache_path.parent.mkdir(parents=True, exist_ok=True)
            self.cache_path.write_text(json.dumps(out_payload, indent=2), encoding="utf-8")
        count = self.load_exchange_info_payload(out_payload)
        self._last_loaded_ts = time.time()
        return count

    def load_exchange_info_payload(self, payload: Dict[str, Any]) -> int:
        loaded = 0
        if "symbols" in payload and isinstance(payload["symbols"], list):
            for row in payload["symbols"]:
                if not isinstance(row, dict) or "symbol" not in row:
                    continue
                f_map = {
                    str(f["filterType"]): f
                    for f in row.get("filters", [])
                    if isinstance(f, dict) and "filterType" in f
                }
                if "PRICE_FILTER" not in f_map or "LOT_SIZE" not in f_map:
                    continue
                pf = f_map["PRICE_FILTER"]
                ls = f_map["LOT_SIZE"]
                mn = f_map.get("MIN_NOTIONAL", {})
                min_notional = float(mn["notional"]) if "notional" in mn else 5.0
                self.upsert_spec(
                    symbol=str(row["symbol"]),
                    tick_size=str(pf["tickSize"]),
                    step_size=str(ls["stepSize"]),
                    min_qty=str(ls["minQty"]),
                    min_notional_usd=min_notional,
                )
                loaded += 1
            return loaded

        for sym, raw in payload.items():
            if isinstance(raw, dict) and "tick_size" in raw:
                self.upsert_spec(
                    symbol=sym,
                    tick_size=raw["tick_size"],
                    step_size=raw["step_size"],
                    min_qty=raw["min_qty"],
                    min_notional_usd=float(raw["min_notional_usd"]),
                )
                loaded += 1
        return loaded

    def get_spec(self, symbol: str) -> SymbolSpec:
        sym_u = symbol.upper().strip()
        if sym_u not in self._specs:
            raise KeyError(f"Symbol spec not found for '{sym_u}'")
        return self._specs[sym_u]

    def upsert_spec(
        self,
        symbol: str,
        tick_size: str | float,
        step_size: str | float,
        min_qty: str | float,
        min_notional_usd: float,
    ) -> SymbolSpec:
        sym_u = str(symbol).upper().strip()
        spec = SymbolSpec(
            symbol=sym_u,
            tick_size=Decimal(str(tick_size)),
            step_size=Decimal(str(step_size)),
            min_qty=Decimal(str(min_qty)),
            min_notional_usd=float(min_notional_usd),
        )
        self._specs[sym_u] = spec
        return spec

    def round_price(self, symbol: str, price: float) -> float:
        spec = self.get_spec(symbol)
        d_price = Decimal(str(price))
        rounded = (d_price / spec.tick_size).quantize(Decimal("1"), rounding=ROUND_HALF_UP) * spec.tick_size
        return float(rounded)

    def round_qty(self, symbol: str, qty: float) -> float:
        if qty <= 0.0:
            return 0.0
        spec = self.get_spec(symbol)
        d_qty = Decimal(str(qty))
        rounded = (d_qty / spec.step_size).quantize(Decimal("1"), rounding=ROUND_DOWN) * spec.step_size
        if rounded < spec.min_qty:
            return 0.0
        return float(rounded)

    def price_ticks_equal(self, symbol: str, px_a: float, px_b: float, tolerance_ticks: float = 1.0) -> bool:
        spec = self.get_spec(symbol)
        tol = float(spec.tick_size) * float(tolerance_ticks)
        return abs(float(px_a) - float(px_b)) <= (tol + 1e-12)

    def check_min_notional(
        self,
        symbol: str,
        qty: float,
        price: float,
        safety_ratio: float = 0.0,
    ) -> bool:
        spec = self.get_spec(symbol)
        required = spec.min_notional_usd * (1.0 + max(0.0, float(safety_ratio)))
        return (qty * price) >= required
