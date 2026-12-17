# Path: MarioGridBot/CORE/spec_manager.py
# Role: Чистая доменная математика биржевых спецификаций (Decimal tickSize, stepSize, minQty, minNotional; 0 дискового I/O)

from __future__ import annotations

import time
from dataclasses import dataclass
from decimal import Decimal, ROUND_DOWN, ROUND_HALF_UP
from typing import Any, Awaitable, Callable, Dict, Optional

from MarioGridBot.CORE.ports import SpecCacheStorePort


@dataclass(frozen=True, slots=True)
class SymbolSpec:
    symbol: str
    tick_size: Decimal
    step_size: Decimal
    min_qty: Decimal
    min_notional_usd: float
    multiplier_up: Optional[float] = None
    multiplier_down: Optional[float] = None


class SpecManager:
    """
    Чистый доменный менеджер округления цен/объёмов (0 прямого файлового и сетевого I/O):
    - персистентный кэш инжектится через SpecCacheStorePort (STORAGE/spec_cache_store.py);
    - обновление с биржи инжектится через async fetcher.
    """

    def __init__(
        self,
        specs_cfg: Optional[Dict[str, Dict[str, Any]]] = None,
        cache_store: Optional[SpecCacheStorePort] = None,
    ):
        self._specs: Dict[str, SymbolSpec] = {}
        self.cache_store: Optional[SpecCacheStorePort] = cache_store

        if specs_cfg:
            for sym, raw in specs_cfg.items():
                self.upsert_spec(
                    symbol=sym,
                    tick_size=raw["tick_size"],
                    step_size=raw["step_size"],
                    min_qty=raw["min_qty"],
                    min_notional_usd=float(raw["min_notional_usd"]),
                    multiplier_up=raw.get("multiplier_up"),
                    multiplier_down=raw.get("multiplier_down"),
                )

    def is_cache_stale(self) -> bool:
        return True if self.cache_store is None else self.cache_store.is_stale()

    def has_spec(self, symbol: str) -> bool:
        return symbol.upper().strip() in self._specs

    def load_from_cache_if_exists(self) -> int:
        if self.cache_store is None:
            return 0
        payload = self.cache_store.load_payload()
        if payload is None:
            return 0
        return self.load_exchange_info_payload(payload)

    async def refresh_from_exchange_async(
        self,
        fetcher: Callable[[], Awaitable[Dict[str, Any]]],
    ) -> int:
        payload = await fetcher()
        compact_symbols = []
        for row in payload.get("symbols", []):
            if not isinstance(row, dict) or "symbol" not in row:
                continue
            keep_filters = [
                f for f in row.get("filters", [])
                if isinstance(f, dict)
                and f.get("filterType") in ("PRICE_FILTER", "LOT_SIZE", "MIN_NOTIONAL", "PERCENT_PRICE")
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
        if self.cache_store is not None:
            self.cache_store.save_payload(out_payload)
        return self.load_exchange_info_payload(out_payload)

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
                pp = f_map.get("PERCENT_PRICE", {})
                m_up = float(pp["multiplierUp"]) if "multiplierUp" in pp else None
                m_dn = float(pp["multiplierDown"]) if "multiplierDown" in pp else None
                self.upsert_spec(
                    symbol=str(row["symbol"]),
                    tick_size=str(pf["tickSize"]),
                    step_size=str(ls["stepSize"]),
                    min_qty=str(ls["minQty"]),
                    min_notional_usd=min_notional,
                    multiplier_up=m_up if (m_up is not None and m_up > 0.0) else None,
                    multiplier_down=m_dn if (m_dn is not None and m_dn > 0.0) else None,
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
                    multiplier_up=raw.get("multiplier_up"),
                    multiplier_down=raw.get("multiplier_down"),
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
        multiplier_up: Optional[float] = None,
        multiplier_down: Optional[float] = None,
    ) -> SymbolSpec:
        sym_u = str(symbol).upper().strip()
        up_v = float(multiplier_up) if multiplier_up is not None and float(multiplier_up) > 0.0 else None
        dn_v = float(multiplier_down) if multiplier_down is not None and float(multiplier_down) > 0.0 else None
        spec = SymbolSpec(
            symbol=sym_u,
            tick_size=Decimal(str(tick_size)),
            step_size=Decimal(str(step_size)),
            min_qty=Decimal(str(min_qty)),
            min_notional_usd=float(min_notional_usd),
            multiplier_up=up_v,
            multiplier_down=dn_v,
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
        rounded = (d_qty / spec.step_size + Decimal("1e-9")).quantize(Decimal("1"), rounding=ROUND_DOWN) * spec.step_size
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

    def check_percent_price(
        self,
        symbol: str,
        order_price: float,
        ref_price: float,
        order_side: Optional[str] = None,
    ) -> bool:
        """
        Проверяет фильтр PERCENT_PRICE Binance USD-M Futures с учётом стороны ордера:
        - для BUY действует верхний предел `price <= ref_price * multiplier_up` (глубокий пассивный BUY снизу разрешён);
        - для SELL действует нижний предел `price >= ref_price * multiplier_down` (глубокий пассивный SELL сверху разрешён);
        - если `order_side` не передан, сохраняется симметричная проверка обеих границ.
        """
        if order_price <= 0.0 or ref_price <= 0.0:
            return True
        spec = self.get_spec(symbol)
        side_u = str(order_side).upper().strip() if order_side is not None else ""
        if side_u == "BUY":
            if spec.multiplier_up is not None and order_price > (ref_price * spec.multiplier_up):
                return False
            return True
        if side_u == "SELL":
            if spec.multiplier_down is not None and order_price < (ref_price * spec.multiplier_down):
                return False
            return True
        if spec.multiplier_up is not None and order_price > (ref_price * spec.multiplier_up):
            return False
        if spec.multiplier_down is not None and order_price < (ref_price * spec.multiplier_down):
            return False
        return True
