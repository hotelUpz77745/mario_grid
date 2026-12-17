# Path: MarioGridBot/tests/test_prod_hardening.py
# Role: Регрессионные unit/async-тесты всех 7 прод-исправлений (REST None, retry ликвидации, batch-сдвиг, гонки UDS, kline OHLCV, чанкинг 7д)

from __future__ import annotations

import dataclasses
import os
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

os.environ["MARIOGRID_SILENT"] = "1"

from MarioGridBot.ANALYTICS.grid_analytics import GridAnalyticsManager
from MarioGridBot.API.BINANCE.income_collector import IncomeCollector
from MarioGridBot.API.BINANCE.order_validator import APIResponse, OrderValidator
from MarioGridBot.API.BINANCE.user_data_stream import BinanceUserDataStream
from MarioGridBot.API.BINANCE.ws_price_stream import BinanceHotPriceStream
from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.candle_aggregator import CandleAggregator
from MarioGridBot.CORE.config_loader import StrictConfigLoader, UserDataStreamConfig, WsPriceStreamConfig
from MarioGridBot.CORE.FSM.grid_order_executor import GridOrderExecutor
from MarioGridBot.CORE.FSM.lifecycle_fsm import PositionLifecycleFSM
from MarioGridBot.CORE.FSM.reconciler import ExchangeReconciler
from MarioGridBot.CORE.GRID.grid_builder import GridBuilderFactory, GridCapitalSizer
from MarioGridBot.CORE.GRID.grid_validator import GridValidator
from MarioGridBot.CORE.GRID.topology_healer import GridTopologyHealer
from MarioGridBot.CORE.models import (
    GridLevelState,
    GridPositionState,
    MarkovSignalEvent,
    PositionLifecycleState,
    SideType,
)
from MarioGridBot.CORE.spec_manager import SpecManager
from MarioGridBot.STORAGE.analytics_store import JsonCsvAnalyticsStore
from MarioGridBot.STORAGE.runtime_store import RuntimeStateStore
from MarioGridBot.tests.test_fsm_streams_and_reconcile import APP_CFG_PATH, STRATEGIES_DIR, MockBinanceExchange


class FaultyMockExchange(MockBinanceExchange):
    """Расширенный мок с инъекцией сбоев сети/API для проверки отказоустойчивости."""

    def __init__(self) -> None:
        super().__init__()
        self.fail_fetch_open_orders: bool = False
        self.fail_fetch_positions: bool = False
        self.market_close_failures_left: int = 0
        self.market_close_attempts: int = 0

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
        is_close = (position_side == "LONG" and side == "SELL") or (position_side == "SHORT" and side == "BUY")
        if order_type == "MARKET" and is_close:
            self.market_close_attempts += 1
            if self.market_close_failures_left > 0:
                self.market_close_failures_left -= 1
                return APIResponse(success=False, error_code=-1, error_msg="TIMEOUT")
        return await super().make_order(symbol, qty, side, position_side, order_type, price, client_order_id)

    async def fetch_positions(self, symbol: Optional[str] = None) -> Optional[List[Dict[str, Any]]]:
        if self.fail_fetch_positions:
            return None
        return await super().fetch_positions(symbol)

    async def fetch_open_orders(self, symbol: Optional[str] = None) -> Optional[List[Dict[str, Any]]]:
        if self.fail_fetch_open_orders:
            return None
        return await super().fetch_open_orders(symbol)


class TestProductionHardening(unittest.IsolatedAsyncioTestCase):
    def _build_stack(
        self, tmp_dir: Path, max_active_limit_orders_per_side: Optional[int] = 5
    ) -> Tuple[PositionLifecycleFSM, ExchangeReconciler, FaultyMockExchange, GridAnalyticsManager, BinanceUserDataStream]:
        app_cfg = StrictConfigLoader.read_json(APP_CFG_PATH)
        slot_cfg = dict(app_cfg["active_strategies"]["markov_grid_main"])
        slot_cfg["symbols"] = ["SOLUSDT"]
        passport = StrictConfigLoader.load_strategy_passport(
            STRATEGIES_DIR / "atr_grid_5x30_curpx_r3d.json", "hardening_slot", slot_cfg
        )
        passport = dataclasses.replace(
            passport,
            grid=dataclasses.replace(passport.grid, max_active_limit_orders_per_side=max_active_limit_orders_per_side),
        )
        specs = SpecManager(
            specs_cfg={"SOLUSDT": {"tick_size": "0.01", "step_size": "0.01", "min_qty": "0.01", "min_notional_usd": 5.0}}
        )
        ex = FaultyMockExchange()
        store = RuntimeStateStore(tmp_dir / "runtime")
        an_store = JsonCsvAnalyticsStore("hardening_slot", tmp_dir / "analytics", 300, 30.0)
        analytics = GridAnalyticsManager("hardening_slot", passport.strategy_id, 1000.0, passport.symbols, an_store, 0.0)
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
            liquidation_retry_delay_sec=0.0,
        )
        fsm.set_trading_enabled(True)
        fsm.on_price_tick("SOLUSDT", 100.0)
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
    def _sig(px: float = 100.0) -> MarkovSignalEvent:
        return MarkovSignalEvent("SOLUSDT", "LONG", 1_700_000_000_000, px, "BULL", 0.5, 0.85, 1.0, 2.0, 0.35)

    async def test_fetch_open_orders_none_aborts_reconcile_and_fill_repair_safely(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fsm, recon, ex, _, uds = self._build_stack(Path(td))
            self.assertTrue(await fsm.handle_markov_signal(self._sig(), []))
            initial_orders = dict(ex.open_orders)
            st = fsm.states["SOLUSDT"]["LONG"]
            anchor = st.cur_grid_index
            assert anchor is not None

            # 1. Таймаут fetch_open_orders в реконсайле не должен дублировать ордера или закрывать сетку
            ex.fail_fetch_open_orders = True
            stats = await recon.reconcile_all()
            self.assertEqual(stats["checked_sides"], 0)
            self.assertEqual(stats["healed_orders_placed"], 0)
            self.assertEqual(set(ex.open_orders.keys()), set(initial_orders.keys()))

            # 2. Таймаут fetch_open_orders при сработке лимитки откладывает ремонт, а не плодит дубли
            buy_lvl = st.levels[anchor - 1]
            assert buy_lvl.order_id is not None
            ev_buy = ex.simulate_limit_fill_payload(buy_lvl.order_id)
            ex.prices["SOLUSDT"] = buy_lvl.price + 0.2
            fsm.on_price_tick("SOLUSDT", buy_lvl.price + 0.2)
            orders_after_fill = set(ex.open_orders.keys())
            await uds.dispatch_raw_event(ev_buy)
            self.assertEqual(set(ex.open_orders.keys()), orders_after_fill)
            self.assertEqual(st.cur_grid_index, anchor - 1)

            # 3. После восстановления REST следующий реконсайл аккуратно долечивает контр-ордер (и L0 при сдвиге окна N=5)
            ex.fail_fetch_open_orders = False
            stats2 = await recon.reconcile_all()
            expected_placed = 2 if anchor > 5 else 1
            self.assertEqual(stats2["healed_orders_placed"], expected_placed)
            self.assertEqual(st.levels[anchor].order_side, "SELL")
            self.assertEqual(st.levels[anchor].status, "OPEN")
            if anchor > 5:
                self.assertEqual(st.levels[0].order_side, "BUY")
                self.assertEqual(st.levels[0].status, "OPEN")

    async def test_failed_liquidation_retries_and_keeps_state_active_until_closed(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fsm, _, ex, analytics, _ = self._build_stack(Path(td))
            self.assertTrue(await fsm.handle_markov_signal(self._sig(), []))
            st = fsm.states["SOLUSDT"]["LONG"]
            assert st.stop_loss_price is not None

            # Все 3 попытки MARKET-ликвидации падают -> бот обязан оставить ACTIVE и не обнулять диск!
            ex.market_close_failures_left = 3
            ex.prices["SOLUSDT"] = st.stop_loss_price - 0.5
            fsm.on_price_tick("SOLUSDT", st.stop_loss_price - 0.5)
            triggered = await fsm.check_stop_losses()
            self.assertEqual(triggered, 0)
            self.assertEqual(ex.market_close_attempts, 3)
            self.assertEqual(st.lifecycle, PositionLifecycleState.ACTIVE)
            self.assertFalse(st.is_closing)
            self.assertIn(("SOLUSDT", "LONG"), ex.positions)
            self.assertEqual(analytics.state["cycles_total"], 0)

            # Следующий тик SL-лупы: 1 сбой + успех со 2-й попытки -> закрывается и финализируется
            ex.market_close_failures_left = 1
            triggered2 = await fsm.check_stop_losses()
            self.assertEqual(triggered2, 1)
            self.assertEqual(ex.market_close_attempts, 5)
            self.assertEqual(st.lifecycle, PositionLifecycleState.IDLE)
            self.assertNotIn(("SOLUSDT", "LONG"), ex.positions)
            self.assertEqual(analytics.state["cycles_total"], 1)
            self.assertEqual(analytics.state["exit_reasons"].get("STOP_LOSS"), 1)

    async def test_batch_create_error_preserves_chunk_length_without_order_id_shift(self) -> None:
        val = OrderValidator(UnifiedLogger("TestValidator"))
        failed_chunk = val.validate_batch_create(APIResponse(success=False, error_code=-1, error_msg="TIMEOUT"), expected_count=5)
        self.assertEqual(len(failed_chunk), 5)
        self.assertTrue(all(not r.success for r in failed_chunk))

        class _ChunkFailBroker(MockBinanceExchange):
            async def place_batch_limit_orders(self, order_specs: List[Dict[str, Any]]) -> List[APIResponse]:
                out: List[APIResponse] = []
                # Чанк 1 (5 ордеров) падает по таймауту, чанк 2 (3 ордера) успешен
                out.extend(val.validate_batch_create(APIResponse(success=False, error_msg="TIMEOUT"), expected_count=5))
                for idx, s in enumerate(order_specs[5:], start=500):
                    out.append(APIResponse(success=True, data={"orderId": idx, "status": "NEW"}))
                return out

        broker = _ChunkFailBroker()
        executor = GridOrderExecutor(broker)
        levels = [
            GridLevelState(index=i, price=90.0 + i, role="ACCUMULATE", order_side="BUY", base_qty=1.0, order_qty=1.0)
            for i in range(8)
        ]
        state = GridPositionState(symbol="SOLUSDT", side="LONG", levels=levels)
        placed = await executor.place_initial_grid(state)
        self.assertEqual(placed, 3)
        for i in range(5):
            self.assertIsNone(state.levels[i].order_id)
            self.assertEqual(state.levels[i].status, "FAILED")
        for offset, i in enumerate(range(5, 8)):
            self.assertEqual(state.levels[i].order_id, 500 + offset)
            self.assertEqual(state.levels[i].status, "OPEN")

    async def test_account_update_before_order_trade_update_prevents_double_qty_and_preserves_edge_tp(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            # Кейс 1: ACCOUNT_UPDATE пришёл РАНЬШЕ ORDER_TRADE_UPDATE на закупке (проверяем и с REST, и без REST)
            fsm, _, ex, analytics, uds = self._build_stack(
                Path(td) / "race_buy", max_active_limit_orders_per_side=None
            )
            await fsm.handle_markov_signal(self._sig(), [])
            st = fsm.states["SOLUSDT"]["LONG"]
            anchor = st.cur_grid_index
            assert anchor is not None
            buy_lvl = st.levels[anchor - 1]
            assert buy_lvl.order_id is not None

            ev_buy = ex.simulate_limit_fill_payload(buy_lvl.order_id)
            true_qty = ex.positions[("SOLUSDT", "LONG")]["qty"]
            true_ep = ex.positions[("SOLUSDT", "LONG")]["entry"]
            acct_ev = {
                "e": "ACCOUNT_UPDATE",
                "E": 1_700_000_009_995,  # на 5ms раньше ORDER_TRADE_UPDATE (1_700_000_010_000)
                "a": {"P": [{"s": "SOLUSDT", "ps": "LONG", "pa": str(true_qty), "ep": str(true_ep)}]},
            }
            ex.fail_fetch_positions = True  # проверяем даже фоллбек-ветку без REST!
            await uds.dispatch_raw_event(acct_ev)
            await uds.dispatch_raw_event(ev_buy)
            self.assertAlmostEqual(st.position_qty, true_qty, places=6)

            # Кейс 2: ACCOUNT_UPDATE (pa=0) пришёл РАНЬШЕ ORDER_TRADE_UPDATE на крайнем разгрузочном уровне -> EDGE_TP!
            ex.fail_fetch_positions = False
            edge_idx = st.final_unload_edge_index()
            assert edge_idx is not None
            edge_lvl = st.levels[edge_idx]
            assert edge_lvl.order_id is not None
            ex.set_position("SOLUSDT", "LONG", edge_lvl.order_qty, 100.0)
            ev_edge = ex.simulate_limit_fill_payload(edge_lvl.order_id, realized_pnl=4.0)
            acct_zero = {
                "e": "ACCOUNT_UPDATE",
                "E": 1_700_000_019_995,
                "a": {"P": [{"s": "SOLUSDT", "ps": "LONG", "pa": "0", "ep": "0"}]},
            }
            await uds.dispatch_raw_event(acct_zero)
            await uds.dispatch_raw_event(ev_edge)  # запоздавший ORDER_TRADE_UPDATE обязан быть идемпотентным no-op
            self.assertEqual(st.lifecycle, PositionLifecycleState.IDLE)
            self.assertEqual(analytics.state["cycles_total"], 1)
            self.assertEqual(analytics.state["exit_reasons"].get("EDGE_TP"), 1)

    async def test_ws_kline_stream_official_ohlcv_parsing_and_dedup(self) -> None:
        ws = BinanceHotPriceStream(
            symbols=["ETHUSDT", "SOLUSDT"],
            ws_base_url="wss://fstream.binance.com",
            cfg=WsPriceStreamConfig(chunk_size=80, ping_sec=15.0, reconnect_min_sec=1.0, reconnect_max_sec=25.0, throttle_ms=100),
            kline_intervals=["4h"],
        )
        pub_url = ws.make_public_url(["ETHUSDT", "SOLUSDT"])
        mkt_url = ws.make_market_url(["ETHUSDT", "SOLUSDT"])
        self.assertIn("/public/stream?streams=", pub_url)
        self.assertIn("ethusdt@trade", pub_url)
        self.assertNotIn("kline", pub_url)
        self.assertIn("/market/stream?streams=", mkt_url)
        self.assertIn("ethusdt@kline_4h", mkt_url)
        self.assertIn("solusdt@kline_4h", mkt_url)

        open_kline = {
            "stream": "ethusdt@kline_4h",
            "data": {
                "e": "kline",
                "s": "ETHUSDT",
                "k": {"t": 1700000000000, "T": 1700014399999, "s": "ETHUSDT", "i": "4h", "o": "2000", "h": "2050", "l": "1990", "c": "2030", "v": "54321.5", "x": False},
            },
        }
        self.assertIsNone(ws.parse_closed_kline(open_kline))
        self.assertIsNone(ws.parse_tick(open_kline))

        closed_kline = {
            "stream": "ethusdt@kline_4h",
            "data": {
                "e": "kline",
                "s": "ETHUSDT",
                "k": {"t": 1700000000000, "T": 1700014399999, "s": "ETHUSDT", "i": "4h", "o": "2000", "h": "2050", "l": "1990", "c": "2030", "v": "54321.5", "x": True},
            },
        }
        parsed = ws.parse_closed_kline(closed_kline)
        self.assertIsNotNone(parsed)
        assert parsed is not None
        iv, candle = parsed
        self.assertEqual(iv, "4h")
        self.assertEqual(candle.close_ts_ms, 1700014400000)
        self.assertAlmostEqual(candle.volume, 54321.5)

        agg = CandleAggregator("4h")
        self.assertTrue(agg.record_closed_candle(candle))
        self.assertFalse(agg.record_closed_candle(candle))  # дубль при реконнекте не должен повторно триггерить Маркова
        self.assertEqual(agg.get_last_close_ts_ms("ETHUSDT"), 1700014400000)

    async def test_income_collector_chunks_over_7_days_and_deduplicates(self) -> None:
        day_ms = 86_400_000
        start_ms = 1_700_000_000_000
        end_ms = start_ms + 15 * day_ms  # 15 дней -> 3 окна (6д + 6д + 3д)

        class _LongCycleClient:
            def __init__(self) -> None:
                self.trade_windows: List[Tuple[int, int]] = []
                self.income_windows: List[Tuple[int, int]] = []

            async def fetch_user_trades(self, symbol: str, start_time_ms: int, end_time_ms: int, limit: int = 1000) -> List[Dict[str, Any]]:
                self.trade_windows.append((start_time_ms, end_time_ms))
                # Возвращаем 1 общую сделку на стыке окон (проверка дедупликации) + уникальную сделку с BNB-комиссией
                return [
                    {"id": 101, "positionSide": "LONG", "time": start_time_ms + 1000, "realizedPnl": "10.0", "commission": "0.5", "commissionAsset": "USDT"},
                    {"id": 200 + len(self.trade_windows), "positionSide": "LONG", "time": start_time_ms + 2000, "realizedPnl": "5.0", "commission": "0.001", "commissionAsset": "BNB"},
                ]

            async def fetch_income(self, symbol: str, income_type: str, start_time_ms: int, end_time_ms: int, limit: int = 1000) -> List[Dict[str, Any]]:
                self.income_windows.append((start_time_ms, end_time_ms))
                return [
                    {"tranId": "F_DUP", "time": start_time_ms + 500, "incomeType": "FUNDING_FEE", "income": "-0.25"},
                    {"tranId": f"F_{len(self.income_windows)}", "time": start_time_ms + 600, "incomeType": "FUNDING_FEE", "income": "-0.10"},
                ]

            async def get_prices_bulk(self, symbols: Sequence[str]) -> Dict[str, float]:
                return {"BNBUSDT": 600.0}

        client = _LongCycleClient()
        collector = IncomeCollector(settle_delay_sec=0.0)
        res = await collector.collect_cycle_pnl(client, "SOLUSDT", "LONG", start_ms, end_ms)
        self.assertIsNotNone(res)
        assert res is not None

        # Строго 3 окна и каждое окно строго <= 6 дней (< 7-дневного лимита Binance)
        self.assertEqual(len(client.trade_windows), 3)
        self.assertEqual(len(client.income_windows), 3)
        for s_w, e_w in client.trade_windows + client.income_windows:
            self.assertLessEqual(e_w - s_w, 6 * day_ms)

        # Дедупликация: id=101 учтён 1 раз (+10.0, fee 0.5), 3 уникальных сделки (+15.0, fee 3 * 0.001 * 600 = 1.8)
        self.assertAlmostEqual(res["gross_pnl_usd"], 25.0, places=5)
        self.assertAlmostEqual(res["fees_usd"], 2.3, places=5)
        # Фандинг: F_DUP (-0.25) учтён 1 раз + F_1, F_2, F_3 (-0.30) = -0.55
        self.assertAlmostEqual(res["funding_usd"], -0.55, places=5)
        self.assertAlmostEqual(res["net_pnl_usd"], 25.0 - 2.3 - 0.55, places=5)

    def test_uds_uses_native_ws_receive_timeout(self) -> None:
        uds_path = Path(__file__).resolve().parent.parent / "API" / "BINANCE" / "user_data_stream.py"
        src = uds_path.read_text(encoding="utf-8")
        self.assertIn("ws.receive(timeout=", src)
        self.assertNotIn("wait_for(ws.receive()", src)


if __name__ == "__main__":
    unittest.main()
