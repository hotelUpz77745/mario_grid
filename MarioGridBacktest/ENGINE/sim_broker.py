# Path: MarioGridBacktest/ENGINE/sim_broker.py
# Role: Потиковый HEDGE-симулятор BacktestSimBroker (100% паритет с PaperGridBroker + реальный 8h Funding Rate)

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Deque, Dict, List, Optional, Sequence, Tuple

from MarioGridBot.API.BINANCE.order_validator import APIResponse
from MarioGridBot.CORE.events import OrderTradeUpdateEvent, PositionUpdateEvent
from MarioGridBot.CORE.models import GridPositionState, OrderSideType, PositionLifecycleState, SideType
from MarioGridBot.CORE.spec_manager import SpecManager
from MarioGridBacktest.ENGINE.backtest_metrics import BacktestMetricsCollector, InMemoryRuntimeStore  # noqa: F401


@dataclass(frozen=True)
class SimExecutionConfig:
    """Параметры симуляции исполнения ордеров (явная конвертация _pct -> rate)."""

    market_slippage_rate: float
    maker_fee_rate: float
    taker_fee_rate: float
    fill_on_touch: bool
    include_funding: bool
    qty_zero_epsilon: float

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> "SimExecutionConfig":
        return cls(
            market_slippage_rate=float(d["market_slippage_pct"]) / 100.0,
            maker_fee_rate=float(d["maker_fee_pct"]) / 100.0,
            taker_fee_rate=float(d["taker_fee_pct"]) / 100.0,
            fill_on_touch=bool(d["fill_on_touch"]),
            include_funding=bool(d["include_funding"]),
            qty_zero_epsilon=float(d["qty_zero_epsilon"]),
        )


class BacktestSimBroker:
    """
    Высокоскоростной потиковый HEDGE-брокер с 100% математическим паритетом с PaperGridBroker:
    - использует строго симулируемые часы sim_now_ms (0 обращений к time.time());
    - индексирует открытые ордера по символам для O(levels) расчёта коридорных триггеров;
    - начисляет реальный исторический 8h Funding Rate по каждой стороне LONG/SHORT.
    """

    def __init__(
        self,
        slot_id: str,
        cfg: SimExecutionConfig,
        spec_manager: SpecManager,
        on_position_update: Optional[Callable[[PositionUpdateEvent], Awaitable[None]]] = None,
        on_order_update: Optional[Callable[[OrderTradeUpdateEvent], Awaitable[None]]] = None,
    ):
        self.slot_id = str(slot_id)
        self.cfg = cfg
        self.spec_manager = spec_manager
        self.on_position_update = on_position_update
        self.on_order_update = on_order_update

        self.sim_now_ms: int = 0
        self.last_prices: Dict[str, float] = {}
        self._next_oid: int = 100_000
        self._next_tid: int = 1
        self._positions: Dict[Tuple[str, SideType], Dict[str, float]] = {}
        self._orders_by_sym: Dict[str, Dict[int, Dict[str, Any]]] = {}
        self._trades_by_side: Dict[Tuple[str, SideType], List[Dict[str, Any]]] = {}
        self._funding_by_side: Dict[Tuple[str, SideType], List[Tuple[int, float]]] = {}
        self._pending_events: Deque[Tuple[OrderTradeUpdateEvent, PositionUpdateEvent]] = deque()

    def clock_ms(self) -> int:
        return self.sim_now_ms

    def set_stream_callbacks(
        self,
        on_position_update: Optional[Callable[[PositionUpdateEvent], Awaitable[None]]],
        on_order_update: Optional[Callable[[OrderTradeUpdateEvent], Awaitable[None]]],
    ) -> None:
        self.on_position_update = on_position_update
        self.on_order_update = on_order_update

    def update_price(self, symbol: str, price: float) -> None:
        if price > 0.0:
            self.last_prices[symbol] = float(price)

    def _is_crossed(self, order_side: OrderSideType, limit_px: float, market_px: float) -> bool:
        if market_px <= 0.0:
            return False
        if self.cfg.fill_on_touch:
            return (market_px <= limit_px) if order_side == "BUY" else (market_px >= limit_px)
        return (market_px < limit_px) if order_side == "BUY" else (market_px > limit_px)

    def _apply_fill(
        self,
        *,
        order_id: int,
        client_order_id: str,
        symbol: str,
        order_side: OrderSideType,
        position_side: SideType,
        order_type: str,
        order_price: float,
        fill_price: float,
        qty: float,
        fee_rate: float,
        now_ms: int,
    ) -> Optional[Tuple[float, OrderTradeUpdateEvent, PositionUpdateEvent]]:
        sym = symbol
        eps = self.cfg.qty_zero_epsilon
        is_open = (position_side == "LONG" and order_side == "BUY") or (
            position_side == "SHORT" and order_side == "SELL"
        )
        cur = self._positions.get((sym, position_side), {"qty": 0.0, "entry_price": fill_price})
        cur_qty = float(cur["qty"])
        cur_ep = float(cur["entry_price"]) if cur_qty > eps else fill_price

        if is_open:
            exec_qty = self.spec_manager.round_qty(sym, abs(qty))
            if exec_qty <= eps:
                return None
            new_qty = self.spec_manager.round_qty(sym, cur_qty + exec_qty)
            new_ep = ((cur_qty * cur_ep) + (exec_qty * fill_price)) / new_qty if new_qty > 0.0 else fill_price
            realized_pnl = 0.0
            self._positions[(sym, position_side)] = {"qty": new_qty, "entry_price": new_ep}
        else:
            if cur_qty <= eps:
                return None
            exec_qty = min(cur_qty, abs(qty))
            if exec_qty <= eps:
                return None
            realized_pnl = (
                (fill_price - cur_ep) * exec_qty if position_side == "LONG" else (cur_ep - fill_price) * exec_qty
            )
            rem_qty = max(0.0, cur_qty - exec_qty)
            if rem_qty <= eps:
                self._positions.pop((sym, position_side), None)
                new_qty = 0.0
                new_ep = 0.0
            else:
                new_qty = self.spec_manager.round_qty(sym, rem_qty)
                if new_qty <= eps:
                    self._positions.pop((sym, position_side), None)
                    new_qty = 0.0
                    new_ep = 0.0
                else:
                    new_ep = cur_ep
                    self._positions[(sym, position_side)] = {"qty": new_qty, "entry_price": new_ep}

        fee_usd = abs(fill_price * exec_qty * fee_rate)
        tid = self._next_tid
        self._next_tid += 1
        self._trades_by_side.setdefault((sym, position_side), []).append(
            {"id": tid, "time": now_ms, "realizedPnl": realized_pnl, "commission": fee_usd}
        )

        ord_ev = OrderTradeUpdateEvent(
            symbol=sym,
            position_side=position_side,
            order_side=order_side,
            order_id=order_id,
            client_order_id=client_order_id,
            status="FILLED",
            order_type=order_type,
            price=order_price,
            avg_price=fill_price,
            orig_qty=qty,
            executed_qty=exec_qty,
            last_filled_qty=exec_qty,
            realized_pnl_usd=realized_pnl,
            commission_amount=fee_usd,
            commission_asset="USDT",
            event_time_ms=now_ms,
        )
        pos_ev = PositionUpdateEvent(
            symbol=sym,
            side=position_side,
            position_amt=new_qty if position_side == "LONG" else -new_qty,
            entry_price=new_ep,
            event_time_ms=now_ms,
        )
        return exec_qty, ord_ev, pos_ev

    def _live_pos_event(self, base_ev: PositionUpdateEvent) -> PositionUpdateEvent:
        info = self._positions.get((base_ev.symbol, base_ev.side))
        qty = float(info["qty"]) if info is not None and float(info.get("qty", 0.0)) > self.cfg.qty_zero_epsilon else 0.0
        ep = float(info["entry_price"]) if info is not None and qty > 0.0 else 0.0
        return PositionUpdateEvent(
            symbol=base_ev.symbol,
            side=base_ev.side,
            position_amt=qty if base_ev.side == "LONG" else -qty,
            entry_price=ep,
            event_time_ms=base_ev.event_time_ms,
        )

    async def flush_pending_events(self) -> int:
        delivered = 0
        while self._pending_events:
            ord_ev, pos_ev = self._pending_events.popleft()
            live_pos_ev = self._live_pos_event(pos_ev)
            if self.on_position_update is not None:
                await self.on_position_update(live_pos_ev)
            if self.on_order_update is not None:
                await self.on_order_update(ord_ev)
            delivered += 1
        return delivered

    def apply_funding_event(self, symbol: str, rate: float, mark_price: float, ts_ms: int) -> float:
        """Начисляет реальный 8h Funding Rate на открытые стороны HEDGE-позиции."""
        if not self.cfg.include_funding or rate == 0.0 or mark_price <= 0.0:
            return 0.0
        sym = symbol.upper().strip()
        total_cf = 0.0
        for side in ("LONG", "SHORT"):
            info = self._positions.get((sym, side))  # type: ignore[arg-type]
            if not info or info["qty"] <= self.cfg.qty_zero_epsilon:
                continue
            notional = info["qty"] * mark_price
            cf = (-notional * rate) if side == "LONG" else (notional * rate)
            self._funding_by_side.setdefault((sym, side), []).append((int(ts_ms), cf))  # type: ignore[arg-type]
            total_cf += cf
        return total_cf

    def get_symbol_trigger_bounds(
        self,
        symbol: str,
        side_states: Dict[SideType, GridPositionState],
    ) -> Tuple[float, float]:
        """Возвращает (low_trigger, high_trigger) для Numba коридорного сканера (O(levels))."""
        low_t = float("-inf")
        high_t = float("inf")
        sym_orders = self._orders_by_sym.get(symbol)
        if sym_orders:
            for o in sym_orders.values():
                opx = float(o["price"])
                if o["side"] == "BUY":
                    if opx > low_t:
                        low_t = opx
                else:
                    if opx < high_t:
                        high_t = opx

        st_l = side_states["LONG"]
        if st_l.lifecycle == PositionLifecycleState.ACTIVE and st_l.stop_loss_price is not None:
            if st_l.stop_loss_price > low_t:
                low_t = st_l.stop_loss_price
        st_s = side_states["SHORT"]
        if st_s.lifecycle == PositionLifecycleState.ACTIVE and st_s.stop_loss_price is not None:
            if st_s.stop_loss_price < high_t:
                high_t = st_s.stop_loss_price
        return low_t, high_t

    # -------------------- ExchangeBrokerPort --------------------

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
        sym = symbol.upper().strip()
        o_side: OrderSideType = side.upper()  # type: ignore[assignment]
        p_side: SideType = position_side.upper()  # type: ignore[assignment]
        ot = order_type.upper()
        now_ms = self.sim_now_ms
        cid = str(client_order_id or "")[:36]
        oid = self._next_oid
        self._next_oid += 1

        if ot == "MARKET":
            mkt_px = self.last_prices.get(sym)
            if mkt_px is None or mkt_px <= 0.0:
                return APIResponse(success=False, error_msg=f"SIM_NO_PRICE({sym})")
            slip = self.cfg.market_slippage_rate
            fill_px = mkt_px * (1.0 + slip) if o_side == "BUY" else mkt_px * (1.0 - slip)
            fill_px = self.spec_manager.round_price(sym, fill_px) or fill_px
            applied = self._apply_fill(
                order_id=oid,
                client_order_id=cid,
                symbol=sym,
                order_side=o_side,
                position_side=p_side,
                order_type="MARKET",
                order_price=fill_px,
                fill_price=fill_px,
                qty=abs(float(qty)),
                fee_rate=self.cfg.taker_fee_rate,
                now_ms=now_ms,
            )
            if applied is None:
                return APIResponse(success=False, error_code=-2022, error_msg="SIM_NOTHING_TO_EXEC")
            return APIResponse(
                success=True,
                data={"orderId": oid, "status": "FILLED", "executedQty": str(applied[0]), "avgPrice": str(fill_px)},
            )

        if price is None or price <= 0.0:
            return APIResponse(success=False, error_msg="LIMIT requires positive price")
        limit_px = self.spec_manager.round_price(sym, float(price)) or float(price)
        ord_qty = self.spec_manager.round_qty(sym, abs(float(qty)))
        if ord_qty <= self.cfg.qty_zero_epsilon:
            return APIResponse(success=False, error_msg="LIMIT qty <= 0")

        cur_px = self.last_prices.get(sym, 0.0)
        if cur_px > 0.0 and self._is_crossed(o_side, limit_px, cur_px):
            applied = self._apply_fill(
                order_id=oid,
                client_order_id=cid,
                symbol=sym,
                order_side=o_side,
                position_side=p_side,
                order_type="LIMIT",
                order_price=limit_px,
                fill_price=cur_px,
                qty=ord_qty,
                fee_rate=self.cfg.taker_fee_rate,
                now_ms=now_ms,
            )
            if applied is None:
                return APIResponse(success=False, error_code=-2022, error_msg="SIM_LIMIT_NO_POS")
            self._pending_events.append((applied[1], applied[2]))
            return APIResponse(
                success=True,
                data={"orderId": oid, "status": "FILLED", "executedQty": str(applied[0]), "avgPrice": str(cur_px)},
            )

        order = {
            "orderId": oid,
            "symbol": sym,
            "side": o_side,
            "positionSide": p_side,
            "type": "LIMIT",
            "status": "NEW",
            "price": str(limit_px),
            "origQty": str(ord_qty),
            "executedQty": "0.0",
            "clientOrderId": cid,
        }
        self._orders_by_sym.setdefault(sym, {})[oid] = order
        return APIResponse(success=True, data=dict(order))

    async def place_batch_limit_orders(self, order_specs: List[Dict[str, Any]]) -> List[APIResponse]:
        return [
            await self.make_order(
                symbol=str(s["symbol"]),
                qty=float(s["qty"]),
                side=s["side"],
                position_side=s["position_side"],
                order_type="LIMIT",
                price=float(s["price"]),
                client_order_id=s.get("client_order_id"),
            )
            for s in order_specs
        ]

    async def cancel_limit_orders(self, symbol: str, order_id_list: Sequence[int]) -> APIResponse:
        sym = symbol.upper().strip()
        book = self._orders_by_sym.get(sym)
        if book is not None:
            for oid in order_id_list:
                book.pop(int(oid), None)
        return APIResponse(success=True, data=[{"orderId": int(i), "status": "CANCELED"} for i in order_id_list])

    async def cancel_orders_for_side(self, symbol: str, position_side: SideType) -> APIResponse:
        sym = symbol.upper().strip()
        ps = position_side.upper()
        book = self._orders_by_sym.get(sym)
        if not book:
            return APIResponse(success=True, data=[])
        ids = [oid for oid, o in list(book.items()) if o["positionSide"] == ps]
        return await self.cancel_limit_orders(sym, ids)

    async def fetch_positions(self, symbol: Optional[str] = None) -> Optional[List[Dict[str, Any]]]:
        sym_f = symbol.upper().strip() if symbol else None
        out: List[Dict[str, Any]] = []
        for (sym, ps), info in self._positions.items():
            if sym_f and sym != sym_f:
                continue
            q = info["qty"]
            if q <= self.cfg.qty_zero_epsilon:
                continue
            out.append(
                {
                    "symbol": sym,
                    "positionSide": ps,
                    "positionAmt": str(q if ps == "LONG" else -q),
                    "entryPrice": str(info["entry_price"]),
                }
            )
        return out

    async def fetch_open_orders(self, symbol: Optional[str] = None) -> Optional[List[Dict[str, Any]]]:
        if symbol is not None:
            book = self._orders_by_sym.get(symbol.upper().strip())
            return [dict(o) for o in book.values()] if book else []
        return [dict(o) for book in self._orders_by_sym.values() for o in book.values()]

    async def process_tick_for_symbol(self, symbol: str, price: float, ts_ms: int) -> int:
        """Проверяет и исполняет пересечённые LIMIT-ордера каскадом с пересканированием книги и живой позицией."""
        self.sim_now_ms = int(ts_ms)
        px = float(price)
        self.last_prices[symbol] = px
        await self.flush_pending_events()

        fills = 0
        for _ in range(128):
            book = self._orders_by_sym.get(symbol)
            if not book:
                break
            buy_hits: List[Tuple[float, int]] = []
            sell_hits: List[Tuple[float, int]] = []
            for oid, o in book.items():
                opx = float(o["price"])
                oside: OrderSideType = o["side"]
                if self._is_crossed(oside, opx, px):
                    if oside == "BUY":
                        buy_hits.append((opx, oid))
                    else:
                        sell_hits.append((opx, oid))
            if not buy_hits and not sell_hits:
                break
            if buy_hits:
                buy_hits.sort(key=lambda x: x[0], reverse=True)
                oid = buy_hits[0][1]
            else:
                sell_hits.sort(key=lambda x: x[0])
                oid = sell_hits[0][1]
            o = book.pop(oid, None)
            if o is None:
                continue
            applied = self._apply_fill(
                order_id=oid, client_order_id=o["clientOrderId"], symbol=symbol,
                order_side=o["side"], position_side=o["positionSide"], order_type="LIMIT",
                order_price=float(o["price"]), fill_price=float(o["price"]), qty=float(o["origQty"]),
                fee_rate=self.cfg.maker_fee_rate, now_ms=ts_ms,
            )
            if applied is None:
                continue
            fills += 1
            _, ord_ev, pos_ev = applied
            live_pos_ev = self._live_pos_event(pos_ev)
            if self.on_position_update is not None:
                await self.on_position_update(live_pos_ev)
            if self.on_order_update is not None:
                await self.on_order_update(ord_ev)
            await self.flush_pending_events()
        return fills

    # -------------------- IncomeCollectorPort --------------------

    async def collect_cycle_pnl(
        self,
        client: Any,
        symbol: str,
        side: SideType,
        start_time_ms: Optional[int],
        end_time_ms: Optional[int],
    ) -> Optional[Dict[str, float]]:
        sym = symbol.upper().strip()
        gross = 0.0
        fees = 0.0
        matched = 0
        for t in self._trades_by_side.get((sym, side), []):
            ts = int(t["time"])
            if start_time_ms is not None and ts < start_time_ms:
                continue
            if end_time_ms is not None and ts > end_time_ms:
                continue
            matched += 1
            gross += float(t["realizedPnl"])
            fees += float(t["commission"])

        funding = 0.0
        for f_ts, cf in self._funding_by_side.get((sym, side), []):
            if start_time_ms is not None and f_ts < start_time_ms:
                continue
            if end_time_ms is not None and f_ts > end_time_ms:
                continue
            funding += cf

        if matched == 0 and funding == 0.0:
            return None
        return {
            "gross_pnl_usd": round(gross, 6),
            "fees_usd": round(fees, 6),
            "funding_usd": round(funding, 6),
            "net_pnl_usd": round(gross - fees + funding, 6),
        }
