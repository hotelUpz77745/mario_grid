# Path: MarioGridBot/API/BINANCE/rest_client.py
# Role: Асинхронный REST-клиент Binance USD-M Futures HEDGE Mode (rate limiter, batchOrders, без set_leverage/reduceOnly)

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
import socket
import time
import urllib.parse
from decimal import Decimal
from typing import Any, Dict, List, Optional, Sequence

import aiohttp

from MarioGridBot.API.BINANCE.order_validator import APIResponse, OrderValidator
from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.config_loader import BinanceFuturesConfig
from MarioGridBot.CORE.models import OrderSideType, SideType


def format_decimal(val: Any) -> Optional[str]:
    """Форматирует число без научной нотации e/E (строгое требование Binance Futures API)."""
    if val is None:
        return None
    if isinstance(val, int):
        return str(val)
    d = Decimal(str(val)).normalize()
    if d == d.to_integral():
        return format(d, "f")
    return format(d, "f").rstrip("0").rstrip(".")


class BinanceFuturesAsyncClient:
    """
    Боевой асинхронный HEDGE-клиент Binance USD-M Futures (по образцу HRON_3 + расширения под сетку):
    - работает строго в HEDGE Mode (positionSide=LONG|SHORT, БЕЗ reduceOnly);
    - НЕ меняет плечо и тип маржи (полностью на стороне оператора);
    - соблюдает минимальный rate limit на каждый REST-запрос и поддерживает POST /fapi/v1/batchOrders (по 5 ордеров).
    """

    def __init__(
        self,
        cfg: BinanceFuturesConfig,
        api_key_name: str,
        api_secret_name: str,
        api_key: Optional[str] = None,
        api_secret: Optional[str] = None,
    ):
        self.cfg = cfg
        self.api_key_name = api_key_name.strip()
        self.api_secret_name = api_secret_name.strip()
        self.api_key: str = api_key if api_key is not None else os.environ.get(self.api_key_name, "")
        self.api_secret: str = api_secret if api_secret is not None else os.environ.get(self.api_secret_name, "")
        self.logger = UnifiedLogger(f"BinanceAsyncClient[{self.api_key_name}]")
        self.validator = OrderValidator(self.logger)

        base = cfg.base_url
        self._order_url = f"{base}/fapi/v1/order"
        self._batch_orders_url = f"{base}/fapi/v1/batchOrders"
        self._open_orders_url = f"{base}/fapi/v1/openOrders"
        self._account_url = f"{base}/fapi/v2/account"
        self._user_trades_url = f"{base}/fapi/v1/userTrades"
        self._income_url = f"{base}/fapi/v1/income"
        self._exchange_info_url = f"{base}/fapi/v1/exchangeInfo"
        self._klines_url = f"{base}/fapi/v1/klines"
        self._ticker_price_url = f"{base}/fapi/v1/ticker/price"
        self._time_url = f"{base}/fapi/v1/time"
        self._premium_index_url = f"{base}/fapi/v1/premiumIndex"
        self._funding_rate_url = f"{base}/fapi/v1/fundingRate"
        self._dual_side_url = f"{base}/fapi/v1/positionSide/dual"
        self._time_offset_ms: int = 0

        self._session: Optional[aiohttp.ClientSession] = None
        self._session_lock = asyncio.Lock()
        self._api_lock = asyncio.Lock()
        self._last_send_mono: float = 0.0
        self._kline_lock = asyncio.Lock()
        self._last_kline_mono: float = 0.0

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is not None and not self._session.closed:
            return self._session
        async with self._session_lock:
            if self._session is None or self._session.closed:
                connector = aiohttp.TCPConnector(family=socket.AF_INET, keepalive_timeout=30.0)
                timeout = aiohttp.ClientTimeout(total=self.cfg.timeout_sec)
                self._session = aiohttp.ClientSession(connector=connector, timeout=timeout)
            return self._session

    async def shutdown(self) -> None:
        async with self._session_lock:
            if self._session is not None and not self._session.closed:
                await self._session.close()
            self._session = None

    def _sign(self, query: str) -> str:
        return hmac.new(self.api_secret.encode("utf-8"), query.encode("utf-8"), hashlib.sha256).hexdigest()

    async def _request(
        self,
        method: str,
        url: str,
        params: Optional[Dict[str, Any]] = None,
        signed: bool = False,
        use_kline_limiter: bool = False,
    ) -> APIResponse:
        lock = self._kline_lock if use_kline_limiter else self._api_lock
        rate_limit = self.cfg.kline_rate_limit_sec if use_kline_limiter else self.cfg.api_rate_limit_sec

        async with lock:
            last_t = self._last_kline_mono if use_kline_limiter else self._last_send_mono
            elapsed = time.monotonic() - last_t
            if elapsed < rate_limit:
                await asyncio.sleep(rate_limit - elapsed)
            now_m = time.monotonic()
            if use_kline_limiter:
                self._last_kline_mono = now_m
            else:
                self._last_send_mono = now_m

        safe_params: Optional[Dict[str, Any]] = dict(params) if params else {}
        headers: Dict[str, str] = {}

        if signed:
            if not self.api_key or not self.api_secret:
                return APIResponse(
                    success=False,
                    error_msg=f"API credentials missing ({self.api_key_name} / {self.api_secret_name})",
                )
            safe_params["timestamp"] = int((time.time() - self.cfg.time_slack_sec) * 1000) + (
                self._time_offset_ms if self.cfg.time_sync_enabled else 0
            )
            safe_params["recvWindow"] = self.cfg.recv_window_ms
            query = urllib.parse.urlencode(safe_params, safe=",")
            sig = self._sign(query)
            sep = "&" if "?" in url else "?"
            url = f"{url}{sep}{query}&signature={sig}"
            safe_params = None
            headers["X-MBX-APIKEY"] = self.api_key

        try:
            session = await self._get_session()
            m = method.upper()
            if m == "POST":
                coro = session.post(url, headers=headers, params=safe_params)
            elif m == "DELETE":
                coro = session.delete(url, headers=headers, params=safe_params)
            else:
                coro = session.get(url, headers=headers, params=safe_params)

            async with coro as resp:
                http_status = resp.status
                text = await resp.text()
                try:
                    data = json.loads(text)
                except Exception:
                    data = text

                if http_status != 200:
                    code_val = data.get("code") if isinstance(data, dict) else None
                    msg_val = data.get("msg") if isinstance(data, dict) else text[:300]
                    return APIResponse(
                        success=False,
                        data=data,
                        error_code=code_val,
                        error_msg=str(msg_val),
                        meta={"http_status": http_status, "method": m},
                    )

                if isinstance(data, dict) and "code" in data:
                    try:
                        c = int(data["code"])
                        if c < 0:
                            return APIResponse(
                                success=False,
                                data=data,
                                error_code=c,
                                error_msg=str(data.get("msg", "")),
                                meta={"http_status": http_status, "method": m},
                            )
                    except (ValueError, TypeError):
                        pass

                return APIResponse(success=True, data=data, meta={"http_status": http_status, "method": m})

        except asyncio.TimeoutError:
            return APIResponse(success=False, error_code=-1, error_msg="TIMEOUT")
        except Exception as exc:
            return APIResponse(success=False, error_code=-1, error_msg=f"EXCEPTION {type(exc).__name__}: {exc}")

    # -------------------- Public Market Data --------------------

    async def get_exchange_info(self) -> Dict[str, Any]:
        res = await self._request("GET", self._exchange_info_url, signed=False)
        if not res.success or not isinstance(res.data, dict):
            raise RuntimeError(f"Failed to fetch exchangeInfo: {res.error_msg}")
        return res.data

    async def get_klines(
        self,
        symbol: str,
        interval: str,
        start_time_ms: Optional[int] = None,
        end_time_ms: Optional[int] = None,
        limit: int = 1500,
    ) -> List[List[Any]]:
        params: Dict[str, Any] = {"symbol": symbol.upper(), "interval": interval, "limit": min(1500, int(limit))}
        if start_time_ms is not None:
            params["startTime"] = int(start_time_ms)
        if end_time_ms is not None:
            params["endTime"] = int(end_time_ms)
        res = await self._request("GET", self._klines_url, params=params, signed=False, use_kline_limiter=True)
        if res.success and isinstance(res.data, list):
            return res.data
        self.logger.warning(f"[{symbol}] get_klines failed: {res.error_msg}")
        return []

    async def get_prices_bulk(self, symbols: Sequence[str]) -> Dict[str, float]:
        wanted = {s.upper().strip() for s in symbols if s.strip()}
        if not wanted:
            return {}
        res = await self._request("GET", self._ticker_price_url, signed=False)
        if not res.success or not isinstance(res.data, list):
            return {}
        out: Dict[str, float] = {}
        for row in res.data:
            if not isinstance(row, dict):
                continue
            sym = str(row.get("symbol", "")).upper().strip()
            if sym in wanted:
                try:
                    px = float(row.get("price", 0.0) or 0.0)
                    if px > 0.0:
                        out[sym] = px
                except (ValueError, TypeError):
                    continue
        return out

    def set_time_offset_ms(self, offset_ms: int) -> None:
        self._time_offset_ms = int(offset_ms)

    async def sync_server_time(self) -> Optional[int]:
        """Синхронизирует смещение локальных часов относительно Binance /fapi/v1/time при time_sync_enabled=true."""
        if not self.cfg.time_sync_enabled:
            self._time_offset_ms = 0
            return 0
        t0 = int(time.time() * 1000)
        res = await self._request("GET", self._time_url, signed=False)
        t1 = int(time.time() * 1000)
        if not res.success or not isinstance(res.data, dict) or "serverTime" not in res.data:
            self.logger.warning(f"sync_server_time failed: {res.error_msg}")
            return None
        mid_local = (t0 + t1) // 2
        self._time_offset_ms = int(res.data["serverTime"]) - mid_local
        self.logger.info(f"Server time synced | offset={self._time_offset_ms}ms")
        return self._time_offset_ms

    async def get_premium_index_bulk(self, symbols: Sequence[str]) -> Dict[str, Dict[str, float]]:
        """Запрашивает публичный /fapi/v1/premiumIndex (markPrice, lastFundingRate, nextFundingTime)."""
        wanted = {s.upper().strip() for s in symbols if s.strip()}
        if not wanted:
            return {}
        res = await self._request("GET", self._premium_index_url, signed=False)
        rows = [res.data] if isinstance(res.data, dict) else res.data
        if not res.success or not isinstance(rows, list):
            return {}
        out: Dict[str, Dict[str, float]] = {}
        for row in rows:
            if not isinstance(row, dict):
                continue
            sym = str(row.get("symbol", "")).upper().strip()
            if sym not in wanted:
                continue
            try:
                out[sym] = {
                    "mark_price": float(row.get("markPrice", 0.0) or 0.0),
                    "funding_rate": float(row.get("lastFundingRate", 0.0) or 0.0),
                    "next_funding_time_ms": float(row.get("nextFundingTime", 0) or 0),
                }
            except (TypeError, ValueError):
                continue
        return out

    async def get_funding_rate_history(
        self,
        symbol: str,
        start_time_ms: Optional[int] = None,
        end_time_ms: Optional[int] = None,
        limit: int = 1000,
    ) -> List[Dict[str, Any]]:
        """Запрашивает публичную историю 8h ставок фандинга (/fapi/v1/fundingRate)."""
        params: Dict[str, Any] = {"symbol": symbol.upper().strip(), "limit": min(1000, max(1, int(limit)))}
        if start_time_ms is not None:
            params["startTime"] = int(start_time_ms)
        if end_time_ms is not None:
            params["endTime"] = int(end_time_ms)
        res = await self._request("GET", self._funding_rate_url, params=params, signed=False)
        return res.data if (res.success and isinstance(res.data, list)) else []

    async def fetch_hedge_mode(self) -> Optional[bool]:
        """Проверяет режим позиций аккаунта (GET /fapi/v1/positionSide/dual): True=HEDGE, False=ONE-WAY."""
        res = await self._request("GET", self._dual_side_url, signed=True)
        if not res.success or not isinstance(res.data, dict) or "dualSidePosition" not in res.data:
            self.logger.warning(f"fetch_hedge_mode check failed: {res.error_msg}")
            return None
        return bool(res.data["dualSidePosition"])

    # -------------------- Signed Trading (HEDGE Mode) --------------------

    async def make_order(
        self,
        symbol: str,
        qty: float,
        side: OrderSideType,
        position_side: SideType,
        order_type: str = "MARKET",
        price: Optional[float] = None,
        client_order_id: Optional[str] = None,
    ) -> APIResponse:
        ot = order_type.upper()
        params: Dict[str, Any] = {
            "symbol": symbol.upper(),
            "side": side.upper(),
            "positionSide": position_side.upper(),
            "type": ot,
            "quantity": format_decimal(abs(qty)),
            "newOrderRespType": "RESULT",
        }
        if ot == "LIMIT":
            if price is None or price <= 0.0:
                return APIResponse(success=False, error_msg="LIMIT order requires positive price")
            params["price"] = format_decimal(price)
            params["timeInForce"] = "GTC"
        if client_order_id:
            params["newClientOrderId"] = str(client_order_id)[:36]

        res = await self._request("POST", self._order_url, params=params, signed=True)
        return self.validator.validate_order_create(res, order_type=ot)

    async def place_batch_limit_orders(self, order_specs: List[Dict[str, Any]]) -> List[APIResponse]:
        """
        Пакетное выставление лимитных ордеров сетки через POST /fapi/v1/batchOrders
        с разбиением по batch_order_size (макс. 5 на запрос) и соблюдением rate limit.
        """
        if not order_specs:
            return []
        all_results: List[APIResponse] = []
        chunk_sz = self.cfg.batch_order_size
        for i in range(0, len(order_specs), chunk_sz):
            chunk = order_specs[i : i + chunk_sz]
            payload_list = []
            for spec in chunk:
                item: Dict[str, Any] = {
                    "symbol": str(spec["symbol"]).upper(),
                    "side": str(spec["side"]).upper(),
                    "positionSide": str(spec["position_side"]).upper(),
                    "type": "LIMIT",
                    "timeInForce": "GTC",
                    "quantity": format_decimal(abs(float(spec["qty"]))),
                    "price": format_decimal(float(spec["price"])),
                    "newOrderRespType": "RESULT",
                }
                if spec.get("client_order_id"):
                    item["newClientOrderId"] = str(spec["client_order_id"])[:36]
                payload_list.append(item)

            if len(payload_list) == 1:
                one = chunk[0]
                single_res = await self.make_order(
                    symbol=str(one["symbol"]),
                    qty=float(one["qty"]),
                    side=one["side"],
                    position_side=one["position_side"],
                    order_type="LIMIT",
                    price=float(one["price"]),
                    client_order_id=one.get("client_order_id"),
                )
                all_results.append(single_res)
                continue

            params = {"batchOrders": json.dumps(payload_list, separators=(",", ":"))}
            res = await self._request("POST", self._batch_orders_url, params=params, signed=True)
            all_results.extend(self.validator.validate_batch_create(res, expected_count=len(chunk)))
        return all_results

    async def cancel_limit_orders(self, symbol: str, order_id_list: Sequence[int]) -> APIResponse:
        ids = [int(oid) for oid in order_id_list]
        if not ids:
            return APIResponse(success=True, data=[])
        last_res = APIResponse(success=True, data=[])
        for i in range(0, len(ids), 10):
            chunk = ids[i : i + 10]
            params = {"symbol": symbol.upper(), "orderIdList": f"[{','.join(str(x) for x in chunk)}]"}
            res = await self._request("DELETE", self._batch_orders_url, params=params, signed=True)
            val_res = self.validator.validate_order_cancel(res)
            if not val_res.success:
                last_res = val_res
        return last_res

    async def cancel_orders_for_side(self, symbol: str, position_side: SideType) -> APIResponse:
        """Отменяет все открытые ордера строго для указанной стороны (безопасно для hedge_mode=true)."""
        open_orders = await self.fetch_open_orders(symbol)
        if open_orders is None:
            return APIResponse(success=False, error_msg=f"FETCH_OPEN_ORDERS_FAILED({symbol})")
        ids = [
            int(o["orderId"])
            for o in open_orders
            if str(o.get("positionSide", "")).upper() == position_side.upper()
        ]
        if not ids:
            return APIResponse(success=True, data=[])
        self.logger.info(f"[{symbol}][{position_side}] Canceling {len(ids)} open limit orders")
        return await self.cancel_limit_orders(symbol, ids)

    async def fetch_positions(self, symbol: Optional[str] = None) -> Optional[List[Dict[str, Any]]]:
        res = await self._request("GET", self._account_url, signed=True)
        if not res.success or not isinstance(res.data, dict) or "positions" not in res.data:
            self.logger.warning(f"fetch_positions failed: {res.error_msg}")
            return None
        positions = res.data["positions"]
        if symbol:
            sym_u = symbol.upper().strip()
            return [p for p in positions if str(p.get("symbol", "")).upper() == sym_u]
        return positions

    async def fetch_open_orders(self, symbol: Optional[str] = None) -> Optional[List[Dict[str, Any]]]:
        params: Dict[str, Any] = {}
        if symbol:
            params["symbol"] = symbol.upper().strip()
        res = await self._request("GET", self._open_orders_url, params=params, signed=True)
        if res.success and isinstance(res.data, list):
            return res.data
        self.logger.warning(f"fetch_open_orders({symbol or 'ALL'}) failed: {res.error_msg}")
        return None

    async def fetch_user_trades(
        self,
        symbol: str,
        start_time_ms: Optional[int] = None,
        end_time_ms: Optional[int] = None,
        limit: int = 1000,
    ) -> List[Dict[str, Any]]:
        params: Dict[str, Any] = {"symbol": symbol.upper(), "limit": min(1000, int(limit))}
        if start_time_ms is not None:
            params["startTime"] = int(start_time_ms)
        if end_time_ms is not None:
            params["endTime"] = int(end_time_ms)
        res = await self._request("GET", self._user_trades_url, params=params, signed=True)
        return res.data if (res.success and isinstance(res.data, list)) else []

    async def fetch_income(
        self,
        symbol: Optional[str] = None,
        income_type: Optional[str] = None,
        start_time_ms: Optional[int] = None,
        end_time_ms: Optional[int] = None,
        limit: int = 1000,
    ) -> List[Dict[str, Any]]:
        params: Dict[str, Any] = {"limit": min(1000, int(limit))}
        if symbol:
            params["symbol"] = symbol.upper()
        if income_type:
            params["incomeType"] = income_type
        if start_time_ms is not None:
            params["startTime"] = int(start_time_ms)
        if end_time_ms is not None:
            params["endTime"] = int(end_time_ms)
        res = await self._request("GET", self._income_url, params=params, signed=True)
        return res.data if (res.success and isinstance(res.data, list)) else []
