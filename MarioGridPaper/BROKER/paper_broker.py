# Path: MarioGridPaper/BROKER/paper_broker.py
# Role: Виртуальный HEDGE-брокер PaperGridBroker поверх ExchangeBrokerPort и IncomeCollectorPort (симуляция LIMIT/MARKET на живых тиках)

from __future__ import annotations

import asyncio
import time
from collections import deque
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Deque, Dict, List, Optional, Sequence, Tuple

from MarioGridBot.API.BINANCE.order_validator import APIResponse
from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.events import OrderTradeUpdateEvent, PositionUpdateEvent
from MarioGridBot.CORE.models import OrderSideType, SideType
from MarioGridBot.CORE.spec_manager import SpecManager
from MarioGridPaper.BROKER.paper_broker_helpers import (
    build_live_pos_event,
    find_crossed_order_ids,
    has_crossed_limit,
    is_funding_slot_applied,
    is_limit_crossed,
    latest_completed_funding_ms,
    reconcile_historical_funding_events,
    sum_side_funding_events,
)
from MarioGridPaper.STORAGE.paper_broker_store import PaperBrokerStore


@dataclass(frozen=True)
class PaperBrokerConfig:
    """Строгая конфигурация симуляции бумажного брокера (явная конвертация _pct -> rate)."""

    market_slippage_rate: float
    maker_fee_rate: float
    taker_fee_rate: float
    fill_on_touch: bool

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> "PaperBrokerConfig":
        return cls(
            market_slippage_rate=float(d["market_slippage_pct"]) / 100.0,
            maker_fee_rate=float(d["maker_fee_pct"]) / 100.0,
            taker_fee_rate=float(d["taker_fee_pct"]) / 100.0,
            fill_on_touch=bool(d["fill_on_touch"]),
        )


class PaperGridBroker:
    """
    Полноценный виртуальный HEDGE-брокер USD-M Futures для бумажной торговли на живых тиках:
    - реализует ExchangeBrokerPort и IncomeCollectorPort (100% совместимость с PositionLifecycleFSM и ExchangeReconciler);
    - симулирует MARKET (с проскальзыванием и taker-комиссией), пассивные LIMIT (maker-комиссия) и немедленно-исполнимые LIMIT;
    - сохраняет открытые лимитки, позиции и сделки на диск через PaperBrokerStore (честное восстановление после рестарта).
    """

    def __init__(
        self,
        slot_id: str,
        cfg: PaperBrokerConfig,
        spec_manager: SpecManager,
        store: PaperBrokerStore,
        qty_zero_epsilon: float,
        on_position_update: Optional[Callable[[PositionUpdateEvent], Awaitable[None]]] = None,
        on_order_update: Optional[Callable[[OrderTradeUpdateEvent], Awaitable[None]]] = None,
    ):
        self.slot_id = str(slot_id)
        self.cfg = cfg
        self.spec_manager = spec_manager
        self.store = store
        self.qty_zero_epsilon = float(qty_zero_epsilon)
        self.on_position_update = on_position_update
        self.on_order_update = on_order_update
        self.logger = UnifiedLogger(f"PaperBroker[{self.slot_id}]")

        self.last_prices: Dict[str, float] = {}
        self._pending_events: Deque[Tuple[OrderTradeUpdateEvent, PositionUpdateEvent]] = deque()
        self._flush_task: Optional[asyncio.Task[None]] = None

        saved = self.store.load(self.slot_id)
        self._next_order_id: int = int(saved["next_order_id"])
        self._next_trade_id: int = int(saved["next_trade_id"])
        self._positions: Dict[Tuple[str, SideType], Dict[str, float]] = {}
        for key_str, pos_val in saved["positions"].items():
            if ":" in key_str and isinstance(pos_val, dict):
                sym, side = key_str.split(":", 1)
                q = abs(float(pos_val.get("qty", 0.0) or 0.0))
                ep = float(pos_val.get("entry_price", 0.0) or 0.0)
                if q > self.qty_zero_epsilon and side in ("LONG", "SHORT"):
                    self._positions[(sym.upper(), side)] = {"qty": q, "entry_price": ep}  # type: ignore[index]

        self._open_orders: Dict[int, Dict[str, Any]] = {}
        for oid_str, order_val in saved["open_orders"].items():
            if isinstance(order_val, dict):
                oid = int(order_val.get("orderId", oid_str))
                self._open_orders[oid] = dict(order_val)
        self._trades: List[Dict[str, Any]] = list(saved["trades"])
        self._funding_events: List[Dict[str, Any]] = list(saved["funding_events"])
        self._applied_funding_ts: Dict[str, int] = {
            str(k): int(v) for k, v in saved["applied_funding_ts"].items()
        }
        self._funding_snapshots: Dict[str, Tuple[float, float, int]] = {}

    def set_stream_callbacks(
        self,
        on_position_update: Optional[Callable[[PositionUpdateEvent], Awaitable[None]]],
        on_order_update: Optional[Callable[[OrderTradeUpdateEvent], Awaitable[None]]],
    ) -> None:
        self.on_position_update = on_position_update
        self.on_order_update = on_order_update

    def update_price(self, symbol: str, price: float) -> None:
        if price > 0.0:
            self.last_prices[symbol.upper().strip()] = float(price)

    def update_funding_snapshot(
        self,
        symbol: str,
        rate: float,
        mark_price: float,
        next_funding_time_ms: int,
        now_ms: Optional[int] = None,
    ) -> float:
        """Фиксирует 8h ставку и начисляет/списывает фандинг при наступлении окна next_funding_time_ms."""
        sym = symbol.upper().strip()
        ts_now = int(now_ms if now_ms is not None else time.time() * 1000)
        mark = float(mark_price) if mark_price > 0.0 else self.last_prices.get(sym, 0.0)
        prev = self._funding_snapshots.get(sym)
        total_cf = 0.0
        settled = False
        # Если с момента прошлого опроса окно nextFundingTime уже перешагнуло (ts_now >= prev_next)
        if prev is not None:
            p_rate, p_mark, p_next = prev
            if p_next > 0 and ts_now >= p_next and (mark > 0.0 or p_mark > 0.0):
                px_ref = mark if mark > 0.0 else p_mark
                for side in ("LONG", "SHORT"):
                    pos = self._positions.get((sym, side))  # type: ignore[arg-type]
                    key = f"{sym}:{side}"
                    if not pos or pos["qty"] <= self.qty_zero_epsilon or is_funding_slot_applied(self._applied_funding_ts.get(key, 0), p_next):
                        continue
                    notional = float(pos["qty"]) * px_ref
                    cf = (-notional * p_rate) if side == "LONG" else (notional * p_rate)
                    self._funding_events.append({"symbol": sym, "positionSide": side, "time": int(p_next), "funding": round(cf, 8)})
                    self._applied_funding_ts[key] = int(p_next)
                    total_cf += cf
                    settled = True
        if settled:
            self._persist()
        self._funding_snapshots[sym] = (float(rate), mark, int(next_funding_time_ms))
        return total_cf

    def needs_historical_funding_catchup(self, symbol: str, side: SideType, opened_ts_ms: int, now_ms: int) -> bool:
        """Возвращает True, если активная поза пересекла 8h-границу с последнего учтённого фандинга."""
        sym = symbol.upper().strip()
        pos = self._positions.get((sym, side))
        if not pos or pos["qty"] <= self.qty_zero_epsilon or opened_ts_ms <= 0:
            return False
        latest_ms = latest_completed_funding_ms(now_ms)
        return latest_ms > int(opened_ts_ms) and not is_funding_slot_applied(self._applied_funding_ts.get(f"{sym}:{side}", 0), latest_ms)

    def reconcile_historical_funding(self, symbol: str, funding_rows: Sequence[Dict[str, Any]], opened_ts_by_side: Dict[SideType, int], now_ms: int) -> float:
        """Доначисляет пропущенные из-за рестартов 8h-фандинги по истории /fapi/v1/fundingRate."""
        total_cf, dirty = reconcile_historical_funding_events(
            symbol=symbol, funding_rows=funding_rows, positions=self._positions, trades=self._trades,
            last_prices=self.last_prices, funding_events=self._funding_events,
            applied_funding_ts=self._applied_funding_ts, opened_ts_by_side=opened_ts_by_side,
            now_ms=now_ms, eps=self.qty_zero_epsilon,
        )
        if dirty:
            self._persist()
        return total_cf

    def get_side_funding_usd(self, symbol: str, side: SideType, start_time_ms: Optional[int] = None) -> float:
        return sum_side_funding_events(self._funding_events, symbol, side, start_time_ms=start_time_ms)

    def _persist(self) -> None:
        pos_dump = {
            f"{sym}:{side}": {"qty": info["qty"], "entry_price": info["entry_price"]}
            for (sym, side), info in self._positions.items()
            if info["qty"] > self.qty_zero_epsilon
        }
        self.store.save(
            slot_id=self.slot_id,
            next_order_id=self._next_order_id,
            next_trade_id=self._next_trade_id,
            positions=pos_dump,
            open_orders=self._open_orders,
            trades=self._trades,
            funding_events=self._funding_events,
            applied_funding_ts=self._applied_funding_ts,
        )

    def _next_oid(self) -> int:
        oid = self._next_order_id
        self._next_order_id += 1
        return oid

    def _round_qty(self, symbol: str, qty: float) -> float:
        return self.spec_manager.round_qty(symbol, abs(float(qty)))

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
    ) -> Optional[Tuple[float, float, float, OrderTradeUpdateEvent, PositionUpdateEvent]]:
        """Применяет исполнение к виртуальной HEDGE-позиции и возвращает (exec_qty, realized_pnl, fee, ord_ev, pos_ev)."""
        sym = symbol.upper().strip()
        is_open = (position_side == "LONG" and order_side == "BUY") or (
            position_side == "SHORT" and order_side == "SELL"
        )
        cur = self._positions.get((sym, position_side), {"qty": 0.0, "entry_price": fill_price})
        cur_qty = float(cur["qty"])
        cur_ep = float(cur["entry_price"]) if cur_qty > self.qty_zero_epsilon else fill_price

        if is_open:
            exec_qty = self._round_qty(sym, qty)
            if exec_qty <= self.qty_zero_epsilon:
                return None
            new_qty = self._round_qty(sym, cur_qty + exec_qty)
            new_ep = ((cur_qty * cur_ep) + (exec_qty * fill_price)) / new_qty if new_qty > 0.0 else fill_price
            realized_pnl = 0.0
            self._positions[(sym, position_side)] = {"qty": new_qty, "entry_price": new_ep}
        else:
            if cur_qty <= self.qty_zero_epsilon:
                return None
            exec_qty = min(cur_qty, abs(float(qty)))
            if exec_qty <= self.qty_zero_epsilon:
                return None
            realized_pnl = (
                (fill_price - cur_ep) * exec_qty if position_side == "LONG" else (cur_ep - fill_price) * exec_qty
            )
            rem_qty = max(0.0, cur_qty - exec_qty)
            if rem_qty <= self.qty_zero_epsilon:
                self._positions.pop((sym, position_side), None)
                new_qty = 0.0
                new_ep = 0.0
            else:
                new_qty = self._round_qty(sym, rem_qty)
                if new_qty <= self.qty_zero_epsilon:
                    self._positions.pop((sym, position_side), None)
                    new_qty = 0.0
                    new_ep = 0.0
                else:
                    new_ep = cur_ep
                    self._positions[(sym, position_side)] = {"qty": new_qty, "entry_price": new_ep}

        fee_usd = abs(fill_price * exec_qty * fee_rate)
        trade_id = self._next_trade_id
        self._next_trade_id += 1
        self._trades.append(
            {
                "id": trade_id,
                "orderId": order_id,
                "symbol": sym,
                "side": order_side,
                "positionSide": position_side,
                "price": str(fill_price),
                "qty": str(exec_qty),
                "realizedPnl": str(round(realized_pnl, 8)),
                "commission": str(round(fee_usd, 8)),
                "commissionAsset": "USDT",
                "time": now_ms,
            }
        )
        self._persist()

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
        signed_amt = new_qty if position_side == "LONG" else -new_qty
        pos_ev = PositionUpdateEvent(
            symbol=sym,
            side=position_side,
            position_amt=signed_amt,
            entry_price=new_ep,
            event_time_ms=now_ms,
        )
        return exec_qty, realized_pnl, fee_usd, ord_ev, pos_ev

    def _is_crossed(self, order_side: OrderSideType, limit_px: float, market_px: float) -> bool:
        return is_limit_crossed(order_side, limit_px, market_px, self.cfg.fill_on_touch)

    def has_crossed_order(self, symbol: str, price: float) -> bool:
        """Синхронно проверяет без блокировки WS, пересекла ли цена любую открытую лимитку символа."""
        return has_crossed_limit(self._open_orders, symbol, price, self.cfg.fill_on_touch)

    def _schedule_pending_flush(self) -> None:
        try:
            loop = asyncio.get_running_loop()
            if self._flush_task is None or self._flush_task.done():
                self._flush_task = loop.create_task(self.flush_pending_events())
        except RuntimeError:
            pass

    async def flush_pending_events(self) -> int:
        """Асинхронно доставляет события немедленных ордеров: сначала живую позицию, затем OrderTradeUpdateEvent."""
        delivered = 0
        while self._pending_events:
            ord_ev, pos_ev = self._pending_events.popleft()
            live_pos_ev = build_live_pos_event(self._positions, self.qty_zero_epsilon, pos_ev)
            if self.on_position_update is not None:
                await self.on_position_update(live_pos_ev)
            if self.on_order_update is not None:
                await self.on_order_update(ord_ev)
            delivered += 1
        return delivered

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
        now_ms = int(time.time() * 1000)
        cid = str(client_order_id or "")[:36]
        oid = self._next_oid()

        if ot == "MARKET":
            mkt_px = self.last_prices.get(sym)
            if mkt_px is None or mkt_px <= 0.0:
                return APIResponse(success=False, error_msg=f"PAPER_NO_MARKET_PRICE({sym})")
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
                return APIResponse(success=False, error_code=-2022, error_msg="PAPER_NOTHING_TO_EXECUTE")
            exec_qty = applied[0]
            return APIResponse(
                success=True,
                data={
                    "orderId": oid,
                    "symbol": sym,
                    "side": o_side,
                    "positionSide": p_side,
                    "type": "MARKET",
                    "status": "FILLED",
                    "executedQty": str(exec_qty),
                    "avgPrice": str(fill_px),
                    "clientOrderId": cid,
                },
            )

        if price is None or price <= 0.0:
            return APIResponse(success=False, error_msg="LIMIT order requires positive price")
        limit_px = self.spec_manager.round_price(sym, float(price)) or float(price)
        ord_qty = self._round_qty(sym, qty)
        if ord_qty <= self.qty_zero_epsilon:
            return APIResponse(success=False, error_msg="LIMIT order qty <= 0 after rounding")

        cur_px = self.last_prices.get(sym, 0.0)
        if cur_px > 0.0 and self._is_crossed(o_side, limit_px, cur_px):
            fill_px = cur_px
            applied = self._apply_fill(
                order_id=oid,
                client_order_id=cid,
                symbol=sym,
                order_side=o_side,
                position_side=p_side,
                order_type="LIMIT",
                order_price=limit_px,
                fill_price=fill_px,
                qty=ord_qty,
                fee_rate=self.cfg.taker_fee_rate,
                now_ms=now_ms,
            )
            if applied is None:
                return APIResponse(success=False, error_code=-2022, error_msg="PAPER_LIMIT_NO_POSITION")
            exec_qty, _, _, ord_ev, pos_ev = applied
            self._pending_events.append((ord_ev, pos_ev))
            self._schedule_pending_flush()
            return APIResponse(
                success=True,
                data={
                    "orderId": oid,
                    "symbol": sym,
                    "side": o_side,
                    "positionSide": p_side,
                    "type": "LIMIT",
                    "status": "FILLED",
                    "price": str(limit_px),
                    "origQty": str(ord_qty),
                    "executedQty": str(exec_qty),
                    "avgPrice": str(fill_px),
                    "clientOrderId": cid,
                },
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
            "time": now_ms,
        }
        self._open_orders[oid] = order
        self._persist()
        return APIResponse(success=True, data=dict(order))

    async def place_batch_limit_orders(self, order_specs: List[Dict[str, Any]]) -> List[APIResponse]:
        results: List[APIResponse] = []
        for spec in order_specs:
            results.append(
                await self.make_order(
                    symbol=str(spec["symbol"]),
                    qty=float(spec["qty"]),
                    side=spec["side"],
                    position_side=spec["position_side"],
                    order_type="LIMIT",
                    price=float(spec["price"]),
                    client_order_id=spec.get("client_order_id"),
                )
            )
        return results

    async def cancel_limit_orders(self, symbol: str, order_id_list: Sequence[int]) -> APIResponse:
        ids = [int(i) for i in order_id_list]
        changed = False
        canceled_rows: List[Dict[str, Any]] = []
        for oid in ids:
            if self._open_orders.pop(oid, None) is not None:
                changed = True
            canceled_rows.append({"orderId": oid, "symbol": symbol.upper(), "status": "CANCELED"})
        if changed:
            self._persist()
        return APIResponse(success=True, data=canceled_rows)

    async def cancel_orders_for_side(self, symbol: str, position_side: SideType) -> APIResponse:
        sym = symbol.upper().strip()
        ps = position_side.upper()
        ids = [
            oid
            for oid, o in list(self._open_orders.items())
            if str(o.get("symbol", "")).upper() == sym and str(o.get("positionSide", "")).upper() == ps
        ]
        return await self.cancel_limit_orders(sym, ids)

    async def fetch_positions(self, symbol: Optional[str] = None) -> Optional[List[Dict[str, Any]]]:
        sym_filter = symbol.upper().strip() if symbol else None
        out: List[Dict[str, Any]] = []
        for (sym, ps), info in self._positions.items():
            if sym_filter and sym != sym_filter:
                continue
            q = float(info["qty"])
            if q <= self.qty_zero_epsilon:
                continue
            amt = q if ps == "LONG" else -q
            out.append(
                {
                    "symbol": sym,
                    "positionSide": ps,
                    "positionAmt": str(amt),
                    "entryPrice": str(info["entry_price"]),
                }
            )
        return out

    async def fetch_open_orders(self, symbol: Optional[str] = None) -> Optional[List[Dict[str, Any]]]:
        sym_filter = symbol.upper().strip() if symbol else None
        return [
            dict(o)
            for o in self._open_orders.values()
            if (sym_filter is None or str(o.get("symbol", "")).upper() == sym_filter)
        ]

    # -------------------- Live Tick Matching Engine --------------------

    async def on_price_tick(self, symbol: str, price: float, event_time_ms: int) -> int:
        """Исполняет задетые виртуальные LIMIT-ордера на тике каскадом с пересканированием книги и доставкой в FSM."""
        sym = symbol.upper().strip()
        px = float(price)
        if px <= 0.0:
            return 0
        self.last_prices[sym] = px
        await self.flush_pending_events()

        fills = 0
        for _ in range(128):
            ordered_ids = find_crossed_order_ids(self._open_orders, sym, px, self.cfg.fill_on_touch)
            if not ordered_ids:
                break
            o = self._open_orders.pop(ordered_ids[0], None)
            if o is None:
                continue
            o_px, o_qty = float(o["price"]), float(o["origQty"])
            o_side: OrderSideType = str(o["side"]).upper()  # type: ignore[assignment]
            p_side: SideType = str(o["positionSide"]).upper()  # type: ignore[assignment]
            applied = self._apply_fill(
                order_id=ordered_ids[0], client_order_id=str(o.get("clientOrderId", "")), symbol=sym,
                order_side=o_side, position_side=p_side, order_type="LIMIT", order_price=o_px,
                fill_price=o_px, qty=o_qty, fee_rate=self.cfg.maker_fee_rate, now_ms=int(event_time_ms),
            )
            if applied is None:
                self._persist()
                continue
            fills += 1
            live_pos = build_live_pos_event(self._positions, self.qty_zero_epsilon, applied[4])
            if self.on_position_update is not None:
                await self.on_position_update(live_pos)
            if self.on_order_update is not None:
                await self.on_order_update(applied[3])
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
        gross_pnl = 0.0
        fees_usd = 0.0
        matched = 0
        for t in self._trades:
            if str(t.get("symbol", "")).upper() != sym or str(t.get("positionSide", "")).upper() != side:
                continue
            ts = int(t.get("time", 0) or 0)
            if start_time_ms is not None and ts < start_time_ms:
                continue
            if end_time_ms is not None and ts > end_time_ms:
                continue
            matched += 1
            gross_pnl += float(t.get("realizedPnl", 0.0) or 0.0)
            fees_usd += abs(float(t.get("commission", 0.0) or 0.0))

        funding_usd = sum_side_funding_events(self._funding_events, sym, side, start_time_ms=start_time_ms, end_time_ms=end_time_ms)

        if matched == 0 and funding_usd == 0.0:
            return None
        net_pnl = gross_pnl - fees_usd + funding_usd
        return {
            "gross_pnl_usd": round(gross_pnl, 6),
            "fees_usd": round(fees_usd, 6),
            "funding_usd": round(funding_usd, 6),
            "net_pnl_usd": round(net_pnl, 6),
        }

    async def shutdown(self) -> None:
        if self._flush_task is not None and not self._flush_task.done():
            self._flush_task.cancel()
        self._persist()
