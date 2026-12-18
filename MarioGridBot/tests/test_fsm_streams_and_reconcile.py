# Path: MarioGridBot/tests/test_fsm_streams_and_reconcile.py
# Role: Интеграционные async-тесты FSM, UserDataStream (ORDER_TRADE_UPDATE + ACCOUNT_UPDATE), hedge_mode, SL, края, деструкции и графика

from __future__ import annotations

import dataclasses
import os
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

os.environ["MARIOGRID_SILENT"] = "1"

from MarioGridBot.ANALYTICS.formatters import format_active_grids_html, format_analytics_dashboard_html
from MarioGridBot.ANALYTICS.grid_analytics import GridAnalyticsManager
from MarioGridBot.ANALYTICS.plotter import MATPLOTLIB_AVAILABLE, generate_equity_curve
from MarioGridBot.API.BINANCE.order_validator import APIResponse
from MarioGridBot.API.BINANCE.user_data_stream import BinanceUserDataStream
from MarioGridBot.CORE.config_loader import StrictConfigLoader, UserDataStreamConfig
from MarioGridBot.CORE.events import DomainEvent, GridClosedEvent, GridOpenedEvent, OrphanCleanedEvent
from MarioGridBot.CORE.FSM.lifecycle_fsm import PositionLifecycleFSM
from MarioGridBot.CORE.FSM.reconciler import ExchangeReconciler
from MarioGridBot.CORE.GRID.grid_builder import GridBuilderFactory, GridCapitalSizer
from MarioGridBot.CORE.GRID.grid_validator import GridValidator
from MarioGridBot.CORE.GRID.topology_healer import GridTopologyHealer
from MarioGridBot.CORE.models import Candle, MarkovSignalEvent, PositionLifecycleState, SideType
from MarioGridBot.CORE.spec_manager import SpecManager
from MarioGridBot.STORAGE.analytics_store import JsonCsvAnalyticsStore
from MarioGridBot.STORAGE.runtime_store import RuntimeStateStore
from MarioGridBot.TG.alert_formatter import format_domain_event_html


BOT_DIR = Path(__file__).resolve().parent.parent
APP_CFG_PATH = BOT_DIR / "CFG" / "app.json"
STRATEGIES_DIR = BOT_DIR / "CFG" / "strategies"


class MockBinanceExchange:
    """Мок-биржа Binance USD-M Futures HEDGE с книгой открытых лимиток и историей вызовов."""

    def __init__(self) -> None:
        self._next_oid = 1000
        self.prices: Dict[str, float] = {"SOLUSDT": 100.0, "ADAUSDT": 1.0}
        self.positions: Dict[Tuple[str, str], Dict[str, float]] = {}
        self.open_orders: Dict[int, Dict[str, Any]] = {}
        self.market_orders_log: List[Dict[str, Any]] = []
        self.cancel_calls: List[Tuple[str, List[int]]] = []

    def set_position(self, symbol: str, side: SideType, qty: float, entry_price: float) -> None:
        if abs(qty) <= 1e-8:
            self.positions.pop((symbol, side), None)
        else:
            self.positions[(symbol, side)] = {"qty": abs(qty), "entry": float(entry_price)}

    async def make_order(
        self,
        symbol: str,
        qty: float,
        side: str,
        position_side: SideType,
        order_type: str = "MARKET",
        price: Optional[float] = None,
        client_order_id: Optional[str] = None,
    ) -> APIResponse:
        oid = self._next_oid
        self._next_oid += 1
        sym = symbol.upper()
        if order_type == "MARKET":
            px = self.prices.get(sym, 100.0)
            self.market_orders_log.append(
                {"symbol": sym, "side": side, "positionSide": position_side, "qty": qty, "price": px}
            )
            cur = self.positions.get((sym, position_side), {"qty": 0.0, "entry": px})
            is_open = (position_side == "LONG" and side == "BUY") or (position_side == "SHORT" and side == "SELL")
            if is_open:
                new_q = cur["qty"] + qty
                new_ep = ((cur["qty"] * cur["entry"]) + (qty * px)) / new_q if new_q > 0 else px
                self.set_position(sym, position_side, new_q, new_ep)
            else:
                new_q = max(0.0, cur["qty"] - qty)
                self.set_position(sym, position_side, new_q, cur["entry"])
            return APIResponse(
                success=True,
                data={"orderId": oid, "status": "FILLED", "executedQty": str(qty), "avgPrice": str(px)},
            )

        assert price is not None
        order = {
            "orderId": oid,
            "symbol": sym,
            "side": side,
            "positionSide": position_side,
            "type": "LIMIT",
            "status": "NEW",
            "price": str(price),
            "origQty": str(qty),
            "executedQty": "0.0",
            "clientOrderId": client_order_id or "",
        }
        self.open_orders[oid] = order
        return APIResponse(success=True, data=dict(order))

    async def place_batch_limit_orders(self, order_specs: List[Dict[str, Any]]) -> List[APIResponse]:
        out: List[APIResponse] = []
        for s in order_specs:
            out.append(
                await self.make_order(
                    symbol=s["symbol"],
                    qty=s["qty"],
                    side=s["side"],
                    position_side=s["position_side"],
                    order_type="LIMIT",
                    price=s["price"],
                    client_order_id=s.get("client_order_id"),
                )
            )
        return out

    async def cancel_limit_orders(self, symbol: str, order_id_list: Sequence[int]) -> APIResponse:
        ids = [int(i) for i in order_id_list]
        self.cancel_calls.append((symbol, ids))
        for oid in ids:
            self.open_orders.pop(oid, None)
        return APIResponse(success=True, data=[{"orderId": i, "status": "CANCELED"} for i in ids])

    async def cancel_orders_for_side(self, symbol: str, position_side: SideType) -> APIResponse:
        ids = [
            oid
            for oid, o in list(self.open_orders.items())
            if o["symbol"] == symbol and o["positionSide"] == position_side
        ]
        return await self.cancel_limit_orders(symbol, ids)

    async def fetch_positions(self, symbol: Optional[str] = None) -> List[Dict[str, Any]]:
        out: List[Dict[str, Any]] = []
        for (sym, ps), info in self.positions.items():
            if symbol and sym != symbol:
                continue
            amt = info["qty"] if ps == "LONG" else -info["qty"]
            out.append({"symbol": sym, "positionSide": ps, "positionAmt": str(amt), "entryPrice": str(info["entry"])})
        return out

    async def fetch_open_orders(self, symbol: Optional[str] = None) -> List[Dict[str, Any]]:
        return [dict(o) for o in self.open_orders.values() if (symbol is None or o["symbol"] == symbol)]

    async def fetch_user_trades(self, *args: Any, **kwargs: Any) -> List[Dict[str, Any]]:
        return []

    async def fetch_income(self, *args: Any, **kwargs: Any) -> List[Dict[str, Any]]:
        return []

    async def get_prices_bulk(self, symbols: Sequence[str]) -> Dict[str, float]:
        return {s: self.prices.get(s, 100.0) for s in symbols}

    def simulate_limit_fill_payload(self, order_id: int, realized_pnl: float = 0.0) -> Dict[str, Any]:
        o = self.open_orders.pop(order_id)
        sym = o["symbol"]
        ps = o["positionSide"]
        oside = o["side"]
        px = float(o["price"])
        qty = float(o["origQty"])
        cur = self.positions.get((sym, ps), {"qty": 0.0, "entry": px})
        is_open = (ps == "LONG" and oside == "BUY") or (ps == "SHORT" and oside == "SELL")
        if is_open:
            new_q = cur["qty"] + qty
            new_ep = ((cur["qty"] * cur["entry"]) + (qty * px)) / new_q
            self.set_position(sym, ps, new_q, new_ep)
        else:
            self.set_position(sym, ps, max(0.0, cur["qty"] - qty), cur["entry"])
        return {
            "e": "ORDER_TRADE_UPDATE",
            "E": 1_700_000_010_000,
            "o": {
                "s": sym,
                "c": o["clientOrderId"],
                "S": oside,
                "o": "LIMIT",
                "q": str(qty),
                "p": str(px),
                "ap": str(px),
                "X": "FILLED",
                "i": order_id,
                "l": str(qty),
                "z": str(qty),
                "n": "0.02",
                "N": "USDT",
                "ps": ps,
                "rp": str(realized_pnl),
            },
        }


class TestLifecycleFSMAndReconciliation(unittest.IsolatedAsyncioTestCase):
    def _build_stack(
        self,
        tmp_dir: Path,
        hedge_mode: bool = False,
        max_open_grids: int = 10,
        exchange: Optional[MockBinanceExchange] = None,
        max_active_limit_orders_per_side: Optional[int] = 5,
    ) -> Tuple[PositionLifecycleFSM, ExchangeReconciler, MockBinanceExchange, GridAnalyticsManager, BinanceUserDataStream]:
        app_cfg = StrictConfigLoader.read_json(APP_CFG_PATH)
        slot_cfg = dict(app_cfg["active_strategies"]["markov_grid_main"])
        slot_cfg["symbols"] = ["SOLUSDT", "ADAUSDT"]
        slot_cfg["max_open_grids"] = max_open_grids
        passport = StrictConfigLoader.load_strategy_passport(
            STRATEGIES_DIR / "atr_grid_5x30_curpx_r3d.json", "test_slot", slot_cfg
        )
        grid_cfg = dataclasses.replace(passport.grid, max_active_limit_orders_per_side=max_active_limit_orders_per_side)
        passport = dataclasses.replace(passport, hedge_mode=hedge_mode, grid=grid_cfg)

        specs = SpecManager(
            specs_cfg={
                "SOLUSDT": {"tick_size": "0.01", "step_size": "0.01", "min_qty": "0.01", "min_notional_usd": 5.0},
                "ADAUSDT": {"tick_size": "0.0001", "step_size": "1", "min_qty": "1", "min_notional_usd": 5.0},
            }
        )
        ex = exchange or MockBinanceExchange()
        store = RuntimeStateStore(tmp_dir / "runtime")
        an_store = JsonCsvAnalyticsStore(
            slot_id=passport.slot_id,
            storage_dir=tmp_dir / "analytics",
            snapshot_interval_sec=300,
            snapshot_retention_days=30.0,
        )
        analytics = GridAnalyticsManager(
            slot_id=passport.slot_id,
            strategy_id=passport.strategy_id,
            start_balance_usd=1000.0,
            symbols=passport.symbols,
            store=an_store,
            extrema_flush_sec=0.0,
        )
        self.emitted_events: List[DomainEvent] = []
        fsm = PositionLifecycleFSM(
            passport=passport,
            broker=ex,
            spec_manager=specs,
            runtime_store=store,
            grid_builder=GridBuilderFactory.create(passport.grid, GridCapitalSizer(passport.sizing), specs, 0.05),
            grid_validator=GridValidator(specs, min_notional_safety_ratio=0.05),
            topology_healer=GridTopologyHealer(
                specs,
                True,
                0.05,
                1e-8,
                max_active_limit_orders_per_side=passport.grid.max_active_limit_orders_per_side,
            ),
            analytics=analytics,
            qty_zero_epsilon=1e-8,
            taker_fee_rate=0.0005,
            on_event=self.emitted_events.append,
        )
        fsm.set_trading_enabled(True)
        fsm.on_price_tick("SOLUSDT", 100.0)
        fsm.on_price_tick("ADAUSDT", 1.0)
        reconciler = ExchangeReconciler(fsm)
        uds = BinanceUserDataStream(
            api_key="test",
            rest_base_url="https://fapi.binance.com",
            ws_base_url="wss://fstream.binance.com",
            cfg=UserDataStreamConfig(1500.0, 15.0, 30.0, 2.0),
            target_symbols=passport.symbols,
            on_position_update=fsm.on_position_update,
            on_order_update=fsm.on_order_trade_update,
        )
        return fsm, reconciler, ex, analytics, uds

    @staticmethod
    def _signal(symbol: str, side: SideType, px: float = 100.0) -> MarkovSignalEvent:
        return MarkovSignalEvent(
            symbol=symbol,
            side=side,
            signal_ts_ms=1_700_000_000_000,
            ref_price=px,
            regime_state="BULL" if side == "LONG" else "BEAR",
            net_score_ratio=0.5 if side == "LONG" else -0.5,
            persistence_ratio=0.85,
            confidence_multiplier=1.0,
            entry_atr=2.0,
            efficiency_ratio=0.35,
        )

    async def test_idempotency_hedge_mode_and_max_open_grids_by_side(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            # hedge_mode=False: дубль LONG и встречный SHORT скипаются
            fsm, _, _, _, _ = self._build_stack(Path(td) / "no_hedge", hedge_mode=False)
            self.assertTrue(await fsm.handle_markov_signal(self._signal("SOLUSDT", "LONG"), []))
            self.assertFalse(await fsm.handle_markov_signal(self._signal("SOLUSDT", "LONG"), []))
            self.assertFalse(await fsm.handle_markov_signal(self._signal("SOLUSDT", "SHORT"), []))
            self.assertEqual(fsm.count_active_grids(), 1)

            # hedge_mode=True, max_open_grids=2: LONG+SHORT по SOLUSDT = 2 стороны -> 3-я на ADAUSDT блокируется
            fsm_h, _, _, _, _ = self._build_stack(Path(td) / "with_hedge", hedge_mode=True, max_open_grids=2)
            self.assertTrue(await fsm_h.handle_markov_signal(self._signal("SOLUSDT", "LONG"), []))
            self.assertTrue(await fsm_h.handle_markov_signal(self._signal("SOLUSDT", "SHORT"), []))
            self.assertEqual(fsm_h.count_active_grids(), 2)
            self.assertFalse(await fsm_h.handle_markov_signal(self._signal("ADAUSDT", "LONG", 1.0), []))

    async def test_stream_ping_pong_fill_edge_liquidation_and_matplotlib_chart(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fsm, _, ex, analytics, uds = self._build_stack(
                Path(td), hedge_mode=False, max_active_limit_orders_per_side=None
            )
            self.assertTrue(await fsm.handle_markov_signal(self._signal("SOLUSDT", "LONG"), []))
            st = fsm.states["SOLUSDT"]["LONG"]
            self.assertEqual(st.lifecycle, PositionLifecycleState.ACTIVE)
            anchor_idx = st.cur_grid_index
            assert anchor_idx is not None

            # 1. Имитируем исполнение закупочного лимита ниже ползунка через UserDataStream (ORDER_TRADE_UPDATE)
            buy_lvl = st.levels[anchor_idx - 1]
            assert buy_lvl.order_id is not None
            ev_buy = ex.simulate_limit_fill_payload(buy_lvl.order_id, realized_pnl=0.0)
            ex.prices["SOLUSDT"] = buy_lvl.price + 0.1
            fsm.on_price_tick("SOLUSDT", buy_lvl.price + 0.1)
            await uds.dispatch_raw_event(ev_buy)

            # Ползунок сдвинулся на anchor_idx - 1, а на старом anchor_idx выставился новый SELL!
            self.assertEqual(st.cur_grid_index, anchor_idx - 1)
            self.assertEqual(st.levels[anchor_idx].order_side, "SELL")
            self.assertEqual(st.levels[anchor_idx].status, "OPEN")
            self.assertIsNotNone(st.levels[anchor_idx].order_id)

            # 2. Край разгрузки с остатком >= 1 уровня -> обязан ликвидировать весь остаток MARKET!
            edge_idx = st.final_unload_edge_index()
            assert edge_idx is not None
            edge_lvl = st.levels[edge_idx]
            assert edge_lvl.order_id is not None
            # Симулируем что крайний ордер исполнился, но остаток на бирже всё ещё >= 1 уровня
            ev_edge = ex.simulate_limit_fill_payload(edge_lvl.order_id, realized_pnl=5.0)
            ex.prices["SOLUSDT"] = edge_lvl.price
            fsm.on_price_tick("SOLUSDT", edge_lvl.price)
            await uds.dispatch_raw_event(ev_edge)

            # Позиция полностью ликвидирована, все лимитки сняты, стейт сброшен в IDLE, аналитика записана
            self.assertEqual(st.lifecycle, PositionLifecycleState.IDLE)
            self.assertEqual(len(ex.open_orders), 0)
            self.assertEqual(len(ex.positions), 0)
            self.assertEqual(analytics.state["cycles_total"], 1)
            self.assertEqual(analytics.state["exit_reasons"].get("EDGE_REMAINDER_LIQ"), 1)

            # 3. Проверяем доменные события, рендер алертов в TG/alert_formatter, дашборд и matplotlib-график
            self.assertTrue(any(isinstance(e, GridOpenedEvent) for e in self.emitted_events))
            self.assertTrue(any(isinstance(e, GridClosedEvent) for e in self.emitted_events))
            for ev in self.emitted_events:
                rendered = format_domain_event_html(ev)
                self.assertIsNotNone(rendered)
                assert rendered is not None
                self.assertIn("SOLUSDT", rendered)
            html_dash = format_analytics_dashboard_html(analytics.state)
            self.assertIn("MarioGrid Analytics", html_dash)
            self.assertIn("EDGE_REMAINDER_LIQ", html_dash)
            html_grids = format_active_grids_html(analytics.state)
            self.assertIn("SOLUSDT", html_grids)
            if MATPLOTLIB_AVAILABLE:
                png_path = generate_equity_curve(analytics)
                self.assertIsNotNone(png_path)
                assert png_path is not None
                self.assertTrue(png_path.exists())
                self.assertGreater(png_path.stat().st_size, 5000)

    async def test_edge_dust_less_than_one_level_and_stop_loss(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            # Тест пыли < 1 уровня на краю разгрузки (полная лестница для прямого триггера края)
            fsm, _, ex, analytics, uds = self._build_stack(
                Path(td) / "dust", max_active_limit_orders_per_side=None
            )
            await fsm.handle_markov_signal(self._signal("SOLUSDT", "LONG"), [])
            st = fsm.states["SOLUSDT"]["LONG"]
            edge_idx = st.final_unload_edge_index()
            assert edge_idx is not None
            edge_lvl = st.levels[edge_idx]
            assert edge_lvl.order_id is not None
            # Подгоняем биржевой объём так, чтобы после исполнения edge_lvl осталось 0.3 * single_level_qty (пыль)
            dust_qty = round((st.single_level_qty or 0.5) * 0.3, 2)
            ex.set_position("SOLUSDT", "LONG", edge_lvl.order_qty + dust_qty, 100.0)
            ev_edge = ex.simulate_limit_fill_payload(edge_lvl.order_id, realized_pnl=3.0)
            await uds.dispatch_raw_event(ev_edge)
            self.assertEqual(st.lifecycle, PositionLifecycleState.IDLE)
            self.assertEqual(len(ex.positions), 0)
            self.assertEqual(analytics.state["exit_reasons"].get("EDGE_DUST_LIQ"), 1)

            # Тест виртуального SL в 0.1s лупе
            fsm2, _, ex2, an2, _ = self._build_stack(Path(td) / "sl")
            await fsm2.handle_markov_signal(self._signal("SOLUSDT", "LONG"), [])
            st2 = fsm2.states["SOLUSDT"]["LONG"]
            assert st2.stop_loss_price is not None
            ex2.prices["SOLUSDT"] = st2.stop_loss_price - 0.1
            fsm2.on_price_tick("SOLUSDT", st2.stop_loss_price - 0.1)
            triggered = await fsm2.check_stop_losses()
            self.assertEqual(triggered, 1)
            self.assertEqual(st2.lifecycle, PositionLifecycleState.IDLE)
            self.assertEqual(len(ex2.open_orders), 0)
            self.assertEqual(len(ex2.positions), 0)
            self.assertEqual(an2.state["exit_reasons"].get("STOP_LOSS"), 1)

    async def test_restart_gap_healing_and_destructive_orphan_cleanup(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            # 1. Запускаем бот #1, открываем сетку, затем имитируем офлайн-сработку закупки (дыра на anchor!)
            fsm1, _, ex, _, _ = self._build_stack(root)
            await fsm1.handle_markov_signal(self._signal("SOLUSDT", "LONG"), [])
            st1 = fsm1.states["SOLUSDT"]["LONG"]
            anchor_idx = st1.cur_grid_index
            assert anchor_idx is not None
            buy_lvl = st1.levels[anchor_idx - 1]
            assert buy_lvl.order_id is not None
            # Ордер исполнился пока бот был выключен (FSM об этом не узнал)
            ex.simulate_limit_fill_payload(buy_lvl.order_id)
            ex.prices["SOLUSDT"] = buy_lvl.price + 0.5  # цена отскочила к старому anchor

            # 2. Рестарт: поднимаем новый экземпляр FSM + Reconciler с того же диска и той же биржей
            fsm2, recon2, _, _, _ = self._build_stack(root, exchange=ex)
            fsm2.on_price_tick("SOLUSDT", buy_lvl.price + 0.5)
            # Заодно подкладываем деструктивную позу без сетки на ADAUSDT SHORT!
            ex.set_position("ADAUSDT", "SHORT", 50.0, 1.0)

            stats = await recon2.reconcile_all()
            # Деструктивная поза ADAUSDT SHORT ликвидирована по MARKET (никаких усыновлений!)
            self.assertEqual(stats["orphans_cleaned"], 1)
            self.assertNotIn(("ADAUSDT", "SHORT"), ex.positions)
            self.assertEqual(fsm2.states["ADAUSDT"]["SHORT"].lifecycle, PositionLifecycleState.IDLE)

            # Дыра на SOLUSDT LONG (anchor_idx) вылечена строго на сохранённой цене без пересборки сетки!
            st2 = fsm2.states["SOLUSDT"]["LONG"]
            self.assertEqual(st2.cur_grid_index, anchor_idx - 1)
            # 1 контр-ордер SELL на anchor_idx + сдвиг нижнего края 5-ордерного окна BUY (если L0 был вне окна)
            expected_placed = 2 if anchor_idx > 5 else 1
            self.assertEqual(stats["healed_orders_placed"], expected_placed)
            self.assertEqual(st2.levels[anchor_idx].order_side, "SELL")
            self.assertEqual(st2.levels[anchor_idx].status, "OPEN")
            if anchor_idx > 5:
                self.assertEqual(st2.levels[0].order_side, "BUY")
                self.assertEqual(st2.levels[0].status, "OPEN")
            self.assertAlmostEqual(st2.levels[anchor_idx].price, st1.levels[anchor_idx].price, places=6)

    async def test_external_close_idempotent_analytics(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fsm, _, ex, analytics, uds = self._build_stack(Path(td))
            await fsm.handle_markov_signal(self._signal("SOLUSDT", "LONG"), [])
            ex.set_position("SOLUSDT", "LONG", 0.0, 0.0)
            acct_ev = {
                "e": "ACCOUNT_UPDATE",
                "E": 1_700_000_020_000,
                "a": {"P": [{"s": "SOLUSDT", "ps": "LONG", "pa": "0", "ep": "0"}]},
            }
            # Отправляем событие дважды -> аналитика обязана записать ровно 1 цикл!
            await uds.dispatch_raw_event(acct_ev)
            await uds.dispatch_raw_event(acct_ev)
            self.assertEqual(fsm.states["SOLUSDT"]["LONG"].lifecycle, PositionLifecycleState.IDLE)
            self.assertEqual(len(ex.open_orders), 0)
            self.assertEqual(analytics.state["cycles_total"], 1)
            self.assertEqual(analytics.state["exit_reasons"].get("EXTERNAL_CLOSE"), 1)

    async def test_periodic_3day_atr_rebuild_replaces_limits_and_updates_sl(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fsm, _, ex, _, _ = self._build_stack(Path(td))
            self.assertTrue(await fsm.handle_markov_signal(self._signal("SOLUSDT", "LONG", 100.0), []))
            st = fsm.states["SOLUSDT"]["LONG"]
            old_ids = {l.order_id for l in st.levels if l.order_id is not None}
            old_sl = st.stop_loss_price or 0.0
            assert st.opened_ts_ms is not None

            # Через 3 дня при цене 105.0 и ATR=2.0 -> отменяет старые лимитки, ставит новые и подтягивает SL вверх
            ex.prices["SOLUSDT"] = 105.0
            fsm.on_price_tick("SOLUSDT", 105.0)
            actions = await fsm.maybe_rebuild_grids("SOLUSDT", 2.0, 105.0, st.opened_ts_ms + 3 * 86_400_000)
            self.assertEqual(actions, 1)
            self.assertEqual(st.rebuilds_count, 1)
            self.assertGreater(st.stop_loss_price or 0.0, old_sl)
            new_ids = {l.order_id for l in st.levels if l.order_id is not None}
            self.assertTrue(old_ids.isdisjoint(new_ids))
            self.assertEqual(set(ex.open_orders.keys()), new_ids)

    async def test_partial_unload_external_cancel_heal_and_all_log_output(self) -> None:
        """Проверяет аудит-логи в logs/all.log (OPEN, PARTIAL/FULL ДОБОР/ПИЛЛИНГ, CANCEL_HEAL), учёт пиллинга и ноль дыр."""
        import logging
        from unittest.mock import patch
        from MarioGridBot import c_log

        with tempfile.TemporaryDirectory() as td:
            logs_dir = Path(td) / "logs"
            slot_id = "audit_log_slot"
            logger_name = f"mariogrid.LifecycleFSM[{slot_id}]"
            file_hdlr = c_log.LineRotatingFileHandler(logs_dir / "all.log", max_lines=5000, backup_count=1)
            file_hdlr.setFormatter(logging.Formatter("%(asctime)s | %(levelname)-7s | %(name)s | %(message)s"))
            target_logger = logging.getLogger(logger_name)
            try:
                with patch.dict(os.environ, {"MARIOGRID_SILENT": "0"}):
                    target_logger.setLevel(logging.INFO)
                    target_logger.addHandler(file_hdlr)
                    ex = MockBinanceExchange()
                    ex.prices["SOLUSDT"] = 100.0
                    app_cfg = StrictConfigLoader.read_json(APP_CFG_PATH)
                    slot_cfg = dict(app_cfg["active_strategies"]["markov_grid_main"])
                    slot_cfg["symbols"] = ["SOLUSDT"]
                    passport = StrictConfigLoader.load_strategy_passport(STRATEGIES_DIR / "atr_grid_5x30_curpx_r3d.json", slot_id, slot_cfg)
                    specs = SpecManager({"SOLUSDT": {"tick_size": "0.01", "step_size": "0.01", "min_qty": "0.01", "min_notional_usd": 5.0}})
                    fsm = PositionLifecycleFSM(
                        passport, ex, specs, RuntimeStateStore(Path(td) / "rt"),
                        GridBuilderFactory.create(passport.grid, GridCapitalSizer(passport.sizing), specs, 0.05),
                        GridValidator(specs, 0.05), GridTopologyHealer(specs, True, 0.05, 1e-8, 5),
                        GridAnalyticsManager(slot_id, passport.strategy_id, 1000.0, ("SOLUSDT",), JsonCsvAnalyticsStore(slot_id, Path(td) / "an", 300, 30.0), 0.0),
                        1e-8, 0.0005, liquidation_retry_delay_sec=0.0,
                    )
                    uds = BinanceUserDataStream("t", "https://fapi.binance.com", "wss://fstream.binance.com", UserDataStreamConfig(1500.0, 15.0, 30.0, 2.0), ["SOLUSDT"], fsm.on_position_update, fsm.on_order_trade_update)
                    fsm.set_trading_enabled(True)
                    fsm.on_price_tick("SOLUSDT", 100.0)
                    await fsm.handle_markov_signal(self._signal("SOLUSDT", "SHORT", 100.0), [])
                    st = fsm.states["SOLUSDT"]["SHORT"]
                    anchor = st.anchor_index
                    assert anchor is not None

                    # 1. Исполняется добор L[anchor+1] -> ставится контр-UNLOAD на anchor
                    acc_lvl = st.levels[anchor + 1]
                    assert acc_lvl.order_id is not None
                    ex.prices["SOLUSDT"] = acc_lvl.price
                    fsm.on_price_tick("SOLUSDT", acc_lvl.price)
                    await uds.dispatch_raw_event(ex.simulate_limit_fill_payload(acc_lvl.order_id, realized_pnl=0.0))
                    self.assertEqual(st.cur_grid_index, anchor + 1)
                    self.assertEqual(st.levels[anchor].status, "OPEN")

                    # 2. Частичное, затем полное исполнение контр-UNLOAD на anchor (ПИЛЛИНГ)
                    unl_lvl = st.levels[anchor]
                    assert unl_lvl.order_id is not None
                    q_unl = float(unl_lvl.order_qty)
                    part_ev = {
                        "e": "ORDER_TRADE_UPDATE", "E": 1_700_000_015_000,
                        "o": {
                            "s": "SOLUSDT", "ps": "SHORT", "S": "BUY", "i": unl_lvl.order_id,
                            "c": unl_lvl.client_order_id or "", "X": "PARTIALLY_FILLED", "o": "LIMIT",
                            "p": str(unl_lvl.price), "ap": str(unl_lvl.price), "q": str(q_unl),
                            "z": str(round(q_unl * 0.5, 2)), "l": str(round(q_unl * 0.5, 2)),
                            "rp": "1.20", "n": "0.0005", "N": "USDT",
                        },
                    }
                    ex.prices["SOLUSDT"] = unl_lvl.price
                    fsm.on_price_tick("SOLUSDT", unl_lvl.price)
                    await uds.dispatch_raw_event(part_ev)
                    full_ev = ex.simulate_limit_fill_payload(unl_lvl.order_id, realized_pnl=1.30)
                    full_ev["o"]["n"] = "0.0007"
                    await uds.dispatch_raw_event(full_ev)
                    self.assertEqual(st.peels_count, 1)
                    # Биржевой Realized: +1.20 + 1.30 - fees(0.02 + 0.0005 + 0.0007) = +2.4788
                    self.assertAlmostEqual(st.realized_grid_net_pnl_usd(), 2.4788, places=6)
                    # Чистый Ping-Pong спред (acc_lvl -> unl_lvl) * qty - парная комиссия > 0
                    expected_step = st.step_ping_pong_net_usd(acc_lvl.price, unl_lvl.price, q_unl, 0.0012)
                    self.assertAlmostEqual(st.peel_realized_net_usd, expected_step, places=6)
                    self.assertGreater(st.peel_realized_net_usd, 0.0)
                    self.assertEqual(st.levels[anchor + 1].status, "OPEN")

                    # 3. Внешняя отмена CANCELED на живом ордере -> немедленное авто-лечение без дыр
                    victim = st.levels[anchor + 1]
                    victim_oid = victim.order_id
                    assert victim_oid is not None
                    ex.open_orders.pop(victim_oid, None)
                    await uds.dispatch_raw_event({
                        "e": "ORDER_TRADE_UPDATE", "E": 1_700_000_020_000,
                        "o": {"s": "SOLUSDT", "ps": "SHORT", "S": "SELL", "i": victim_oid, "c": victim.client_order_id or "", "X": "CANCELED", "o": "LIMIT", "p": str(victim.price), "ap": "0", "q": str(victim.order_qty), "z": "0", "l": "0", "rp": "0", "n": "0", "N": "USDT"},
                    })
                    self.assertEqual(victim.status, "OPEN")
                    self.assertIsNotNone(victim.order_id)
                    self.assertNotEqual(victim.order_id, victim_oid)
            finally:
                target_logger.removeHandler(file_hdlr)
                logging.getLogger(logger_name).handlers.clear()

            log_text = (logs_dir / "all.log").read_text(encoding="utf-8")
            for marker in ("GRID OPEN", "ДОБОР/ACC", "FILL PARTIAL (ПИЛЛИНГ/UNLOAD)", "FILL FULL (ПИЛЛИНГ/UNLOAD)", "PING-PONG REPAIR", "CANCEL_HEAL REPAIR", "externally"):
                self.assertIn(marker, log_text)


if __name__ == "__main__":
    unittest.main()
