# Path: MarioGridBot/tests/test_prod_gaps_closure.py
# Role: Регрессионные тесты закрытия 5 боевых пробелов (funding feed, listenKey recovery, async klines, PERCENT_PRICE, time_sync/HEDGE guard)

from __future__ import annotations

import asyncio
import copy
import dataclasses
import os
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

os.environ["MARIOGRID_SILENT"] = "1"

from MarioGridBot.ANALYTICS.formatters import format_analytics_dashboard_html
from MarioGridBot.ANALYTICS.grid_analytics import GridAnalyticsManager
from MarioGridBot.API.BINANCE.rest_client import BinanceFuturesAsyncClient
from MarioGridBot.API.BINANCE.runtime_sync import refresh_funding_rates, run_exchange_preflight
from MarioGridBot.API.BINANCE.user_data_stream import BinanceListenKeyManager
from MarioGridBot.API.BINANCE.ws_price_stream import BinanceHotPriceStream
from MarioGridBot.CORE.config_loader import (
    BinanceFuturesConfig,
    OrderPlacementConfig,
    PortfolioRiskConfig,
    StrictConfigLoader,
    WsPriceStreamConfig,
)
from MarioGridBot.CORE.FSM.lifecycle_fsm import PositionLifecycleFSM
from MarioGridBot.CORE.GRID.grid_builder import GridBuilderFactory, GridCapitalSizer
from MarioGridBot.CORE.GRID.grid_validator import GridValidator
from MarioGridBot.CORE.GRID.topology_healer import GridTopologyHealer
from MarioGridBot.CORE.MARKOV.portfolio_risk_guard import PortfolioRiskGuard
from MarioGridBot.CORE.models import Candle, GridPositionState, MarkovSignalEvent, PositionLifecycleState
from MarioGridBot.CORE.spec_manager import SpecManager
from MarioGridBot.STORAGE.analytics_store import JsonCsvAnalyticsStore
from MarioGridBot.STORAGE.runtime_store import RuntimeStateStore
from MarioGridPaper.BROKER.paper_broker import PaperBrokerConfig, PaperGridBroker
from MarioGridPaper.STORAGE.paper_broker_store import PaperBrokerStore


BOT_DIR = Path(__file__).resolve().parent.parent
APP_CFG_PATH = BOT_DIR / "CFG" / "app.json"
PAPER_CFG_PATH = BOT_DIR.parent / "MarioGridPaper" / "CFG" / "app_paper.json"
STRATEGIES_DIR = BOT_DIR / "CFG" / "strategies"


class _FakePutResp:
    def __init__(self, status: int, payload: Dict[str, Any]) -> None:
        self.status = status
        self._payload = payload

    async def json(self, content_type: Any = None) -> Dict[str, Any]:
        _ = content_type
        return self._payload

    async def __aenter__(self) -> "_FakePutResp":
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        return None


class _FakeHttpSession:
    def __init__(self, responses: List[Any]) -> None:
        self._responses = list(responses)
        self.closed = False

    def put(self, url: str, headers: Optional[Dict[str, str]] = None) -> Any:
        _ = url, headers
        nxt = self._responses.pop(0)
        if isinstance(nxt, Exception):
            raise nxt
        return nxt


class _StubSlot:
    def __init__(
        self,
        slot_id: str,
        symbols: Tuple[str, ...],
        guard: PortfolioRiskGuard,
        broker: Any = None,
        client: Any = None,
    ) -> None:
        self.passport = dataclasses.make_dataclass("P", [("slot_id", str), ("symbols", Tuple[str, ...])])(slot_id, symbols)
        self.portfolio_risk_guard = guard
        self.broker = broker
        self.client = client


class _FakePublicClient:
    def __init__(self, cfg: BinanceFuturesConfig) -> None:
        self.cfg = cfg
        self.time_sync_calls = 0
        self.api_key = ""
        self.offset_ms = 0

    async def sync_server_time(self) -> Optional[int]:
        self.time_sync_calls += 1
        self.offset_ms = 2500
        return self.offset_ms

    async def get_premium_index_bulk(self, symbols: Any) -> Dict[str, Dict[str, float]]:
        return {
            s: {"mark_price": 100.0, "funding_rate": 0.001, "next_funding_time_ms": 2_000_000}
            for s in symbols
        }


class _FakePrivClient:
    def __init__(self, key_name: str, dual_side: Optional[bool]) -> None:
        self.api_key_name = key_name
        self.api_key = "REAL_KEY"
        self.dual_side = dual_side
        self.offset_ms = 0

    def set_time_offset_ms(self, offset_ms: int) -> None:
        self.offset_ms = int(offset_ms)

    async def fetch_hedge_mode(self) -> Optional[bool]:
        return self.dual_side


class TestProdGapsClosure(unittest.IsolatedAsyncioTestCase):
    def test_app_controls_for_time_sync_hedge_and_funding_poll(self) -> None:
        prod_raw = StrictConfigLoader.read_json(APP_CFG_PATH)
        paper_raw = StrictConfigLoader.read_json(PAPER_CFG_PATH)
        bf_prod = BinanceFuturesConfig.from_dict(prod_raw["binance_futures"])
        bf_paper = BinanceFuturesConfig.from_dict(paper_raw["binance_futures"])

        self.assertFalse(bf_prod.time_sync_enabled)
        self.assertFalse(bf_paper.time_sync_enabled)
        self.assertTrue(bf_prod.verify_hedge_mode_on_start)
        self.assertFalse(bf_paper.verify_hedge_mode_on_start)
        self.assertAlmostEqual(bf_prod.funding_poll_interval_sec, 300.0)
        self.assertAlmostEqual(bf_paper.time_sync_interval_sec, 300.0)

        broken = copy.deepcopy(prod_raw["binance_futures"])
        broken.pop("time_sync_enabled")
        with self.assertRaises(KeyError):
            BinanceFuturesConfig.from_dict(broken)

    async def test_funding_feed_activates_guard_and_settles_paper_8h_funding(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            specs = SpecManager(
                specs_cfg={"SOLUSDT": {"tick_size": "0.01", "step_size": "0.01", "min_qty": "0.01", "min_notional_usd": 5.0}}
            )
            store = PaperBrokerStore(Path(td) / "paper_broker")
            broker = PaperGridBroker(
                "paper_f",
                PaperBrokerConfig(0.0, 0.0002, 0.0005, True),
                specs,
                store,
                qty_zero_epsilon=1e-8,
            )
            broker.update_price("SOLUSDT", 100.0)
            await broker.make_order("SOLUSDT", 2.0, "BUY", "LONG", "MARKET")

            pr_cfg = PortfolioRiskConfig(True, None, None, False, 0.15, 0.6, 0.25, 0.35, True, 0.0005, 0.5)
            guard = PortfolioRiskGuard(pr_cfg, 1000.0)
            slot = _StubSlot("paper_f", ("SOLUSDT",), guard, broker=broker)
            bf_cfg = BinanceFuturesConfig.from_dict(StrictConfigLoader.read_json(PAPER_CFG_PATH)["binance_futures"])
            pub = _FakePublicClient(bf_cfg)

            # 1) Первый опрос до next_funding_time_ms=2_000_000 -> активирует funding_guard (rate=+0.001 >= +0.0005 -> x0.5)
            await refresh_funding_rates(pub, [slot], now_ms=1_500_000)
            dec = guard.evaluate("SOLUSDT", "LONG", 1000.0, [])
            self.assertAlmostEqual(dec.size_multiplier, 0.5, places=6)

            # 2) Опрос после 2_000_000 -> начисляет/списывает 8h funding (-2.0 * 100 * 0.001 = -0.20 USDT)
            await refresh_funding_rates(pub, [slot], now_ms=2_005_000)
            # Повторный опрос за то же окно не дублирует фандинг
            await refresh_funding_rates(pub, [slot], now_ms=2_010_000)

            pnl = await broker.collect_cycle_pnl(None, "SOLUSDT", "LONG", 0, 3_000_000)
            self.assertIsNotNone(pnl)
            assert pnl is not None
            self.assertAlmostEqual(pnl["funding_usd"], -0.20, places=6)

            # Перезагрузка PaperBrokerStore сохраняет funding_events
            broker_reloaded = PaperGridBroker("paper_f", PaperBrokerConfig(0.0, 0.0002, 0.0005, True), specs, store, 1e-8)
            pnl2 = await broker_reloaded.collect_cycle_pnl(None, "SOLUSDT", "LONG", 0, 3_000_000)
            assert pnl2 is not None
            self.assertAlmostEqual(pnl2["funding_usd"], -0.20, places=6)

    async def test_listen_key_keepalive_recovers_on_invalid_or_double_failure(self) -> None:
        triggered = [0]
        sess1 = _FakeHttpSession([_FakePutResp(400, {"code": -1125, "msg": "This listenKey does not exist."})])
        mgr1 = BinanceListenKeyManager("k", "https://fapi.binance.com", 1500.0, sess1, on_invalid_key=lambda: triggered.__setitem__(0, triggered[0] + 1))  # type: ignore[arg-type]
        ok, fatal = await mgr1.keepalive_once()
        self.assertFalse(ok)
        self.assertTrue(fatal)
        self.assertEqual(triggered[0], 1)

        sess2 = _FakeHttpSession([RuntimeError("net1"), RuntimeError("net2")])
        mgr2 = BinanceListenKeyManager("k", "https://fapi.binance.com", 1500.0, sess2, on_invalid_key=lambda: triggered.__setitem__(0, triggered[0] + 1), retry_delay_sec=0.01)  # type: ignore[arg-type]
        ok1, fatal1 = await mgr2.keepalive_once()
        self.assertFalse(ok1)
        self.assertFalse(fatal1)
        ok2, fatal2 = await mgr2.keepalive_once()
        self.assertFalse(ok2)
        self.assertTrue(fatal2)
        self.assertEqual(triggered[0], 2)

    async def test_ws_closed_candle_queue_does_not_block_loop_and_preserves_order(self) -> None:
        stream = BinanceHotPriceStream(["SOLUSDT"], "wss://fstream.binance.com", WsPriceStreamConfig(80, 15.0, 1.0, 25.0, 100), ["4h"])
        processed: List[int] = []

        async def _slow_cb(iv: str, c: Candle) -> None:
            _ = iv
            await asyncio.sleep(0.03)
            processed.append(c.open_ts_ms)

        c1 = Candle("SOLUSDT", 1, 2, 10, 11, 9, 10.5, 100)
        c2 = Candle("SOLUSDT", 2, 3, 10, 11, 9, 10.6, 100)
        stream._enqueue_closed_candle(("4h", c1), _slow_cb)
        stream._enqueue_closed_candle(("4h", c2), _slow_cb)
        # Немедленный возврат из _enqueue без ожидания 60мс
        self.assertEqual(processed, [])
        await asyncio.sleep(0.09)
        self.assertEqual(processed, [1, 2])
        await stream.aclose()

    def test_percent_price_filter_skips_extreme_out_of_band_levels(self) -> None:
        payload = {
            "symbols": [
                {
                    "symbol": "SOLUSDT",
                    "filters": [
                        {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                        {"filterType": "LOT_SIZE", "stepSize": "0.01", "minQty": "0.01"},
                        {"filterType": "MIN_NOTIONAL", "notional": "5.0"},
                        {"filterType": "PERCENT_PRICE", "multiplierUp": "1.05", "multiplierDown": "0.95"},
                    ],
                }
            ]
        }
        specs = SpecManager()
        specs.load_exchange_info_payload(payload)
        # Биржевое правило Binance USD-M Futures PERCENT_PRICE:
        # BUY ограничен сверху (multiplierUp), снизу не ограничен; SELL ограничен снизу (multiplierDown), сверху не ограничен.
        self.assertFalse(specs.check_percent_price("SOLUSDT", 120.0, 100.0, order_side="BUY"))
        self.assertTrue(specs.check_percent_price("SOLUSDT", 90.0, 100.0, order_side="BUY"))
        self.assertTrue(specs.check_percent_price("SOLUSDT", 120.0, 100.0, order_side="SELL"))
        self.assertFalse(specs.check_percent_price("SOLUSDT", 90.0, 100.0, order_side="SELL"))
        self.assertTrue(specs.check_percent_price("SOLUSDT", 104.0, 100.0, order_side="BUY"))
        self.assertFalse(specs.check_percent_price("SOLUSDT", 120.0, 100.0))
        self.assertTrue(specs.check_percent_price("SOLUSDT", 104.0, 100.0))

        app_cfg = StrictConfigLoader.read_json(APP_CFG_PATH)
        slot_cfg = dict(app_cfg["active_strategies"]["markov_grid_main"])
        slot_cfg["symbols"] = ["SOLUSDT"]
        passport = StrictConfigLoader.load_strategy_passport(STRATEGIES_DIR / "atr_grid_5x30_curpx_r3d.json", "pp", slot_cfg)
        builder = GridBuilderFactory.create(passport.grid, GridCapitalSizer(passport.sizing), specs, 0.05)
        bp = builder.build("SOLUSDT", "LONG", 100.0, 2.0, 1000.0, 1.0)
        assert bp is not None

        st = GridPositionState("SOLUSDT", "LONG")
        st.lifecycle = PositionLifecycleState.ACTIVE
        st.apply_opened_grid(
            fill_px=bp.entry_price, fill_qty=bp.initial_entry_qty, allocated_notional_usd=bp.allocated_notional_usd,
            grid_mode=bp.grid_mode, atr_cap_mode=bp.atr_cap_mode, entry_atr=bp.entry_atr, initial_sl_risk_usd=bp.initial_sl_risk_usd,
            lower_price=bp.lower_price, upper_price=bp.upper_price, stop_loss_price=bp.stop_loss_price, anchor_index=bp.anchor_index,
            single_level_qty=bp.single_level_qty, levels=bp.levels, entry_fee_usd=0.0, opened_ts_ms=1000,
        )
        healer = GridTopologyHealer(specs, True, 0.05, 1e-8, max_active_limit_orders_per_side=5)
        plan = healer.plan_repair(st, [], current_price=100.0, live_position_qty=bp.initial_entry_qty)
        self.assertTrue(plan.orders_to_place)
        self.assertEqual(plan.skipped_levels, [])
        for p in plan.orders_to_place:
            self.assertTrue(specs.check_percent_price("SOLUSDT", p.price, 100.0, order_side=p.order_side))

    async def test_preflight_respects_disabled_time_sync_and_enforces_hedge_mode(self) -> None:
        raw_bf = copy.deepcopy(StrictConfigLoader.read_json(APP_CFG_PATH)["binance_futures"])
        bf_off = BinanceFuturesConfig.from_dict(raw_bf)
        pub = _FakePublicClient(bf_off)
        priv_bad = _FakePrivClient("API_KEY", dual_side=False)
        slot_bad = _StubSlot("s1", ("SOLUSDT",), PortfolioRiskGuard(PortfolioRiskConfig(False, None, None, False, 0.1, 0.5, 0.2, 0.3, False, 0.001, 0.5), 1000.0), client=priv_bad)

        alerts: List[str] = []

        async def _alert(msg: str) -> None:
            alerts.append(msg)

        # time_sync_enabled=false -> sync_server_time НЕ вызывается; ONE-WAY аккаунт падает fail-fast
        with self.assertRaises(RuntimeError):
            await run_exchange_preflight(bf_off, pub, [slot_bad], on_critical_alert=_alert)
        self.assertEqual(pub.time_sync_calls, 0)
        self.assertEqual(priv_bad.offset_ms, 0)
        self.assertEqual(len(alerts), 1)

        # При включении time_sync_enabled=true в конфиге и HEDGE=True -> время синхронизируется и прокидывается в клиент
        raw_bf["time_sync_enabled"] = True
        bf_on = BinanceFuturesConfig.from_dict(raw_bf)
        priv_ok = _FakePrivClient("API_KEY", dual_side=True)
        slot_ok = _StubSlot("s1", ("SOLUSDT",), slot_bad.portfolio_risk_guard, client=priv_ok)
        await run_exchange_preflight(bf_on, pub, [slot_ok], on_critical_alert=_alert)
        self.assertEqual(pub.time_sync_calls, 1)
        self.assertEqual(priv_ok.offset_ms, 2500)

        # Проверка что BinanceFuturesAsyncClient хранит offset
        async_cl = BinanceFuturesAsyncClient(bf_on, "K", "S", api_key="a", api_secret="b")
        async_cl.set_time_offset_ms(1234)
        self.assertEqual(async_cl._time_offset_ms, 1234)
        await async_cl.shutdown()

    async def test_periodic_sync_loop_catches_up_missed_closed_4h_candle(self) -> None:
        import time
        from MarioGridBot.API.BINANCE.runtime_sync import run_periodic_sync_loop
        from MarioGridBot.CORE.candle_aggregator import CandleAggregator

        raw_bf = copy.deepcopy(StrictConfigLoader.read_json(APP_CFG_PATH)["binance_futures"])
        raw_bf["funding_poll_interval_sec"] = 9999.0
        bf = BinanceFuturesConfig.from_dict(raw_bf)

        tf_ms = 14_400_000
        now_ms = int(time.time() * 1000)
        closed_end_ms = (now_ms // tf_ms) * tf_ms
        missed_open = closed_end_ms - tf_ms

        agg = CandleAggregator("4h")
        prev_bar = Candle("SOLUSDT", missed_open - tf_ms, missed_open, 100.0, 101.0, 99.0, 100.5, 10.0)
        agg.record_closed_candle(prev_bar)

        class _KlineClient(_FakePublicClient):
            async def get_klines(self, symbol: str, interval: str, start_time_ms: Any = None, end_time_ms: Any = None, limit: int = 1500) -> list:
                _ = symbol, interval, start_time_ms, end_time_ms, limit
                return [[missed_open, "100.5", "102.0", "100.0", "101.5", "50.0", closed_end_ms - 1]]

        slot = dataclasses.make_dataclass("S", [("passport", Any), ("aggregator", Any), ("portfolio_risk_guard", Any)])(
            dataclasses.make_dataclass("P", [("slot_id", str), ("symbols", Tuple[str, ...]), ("markov", Any), ("market_sentinel", Any)])(
                "s1",
                ("SOLUSDT",),
                dataclasses.make_dataclass("M", [("candle_timeframe", str)])("4h"),
                dataclasses.make_dataclass("MS", [("enabled", bool), ("btc_sentiment_enabled", bool), ("benchmark_symbol", str)])(
                    False, False, "BTCUSDT"
                ),
            ),
            agg,
            PortfolioRiskGuard(PortfolioRiskConfig(False, None, None, False, 0.1, 0.5, 0.2, 0.3, False, 0.001, 0.5), 1000.0),
        )

        received: List[Candle] = []
        running = True

        async def _on_closed(iv: str, bar: Candle) -> None:
            nonlocal running
            _ = iv
            if agg.record_closed_candle(bar):
                received.append(bar)
                running = False

        await asyncio.wait_for(
            run_periodic_sync_loop(
                lambda: running, bf, _KlineClient(bf), [slot], on_closed_candle=_on_closed, candle_catchup_interval_sec=0.01
            ),
            timeout=2.0,
        )
        self.assertEqual(len(received), 1)
        self.assertEqual(received[0].close_ts_ms, closed_end_ms)

    async def test_paper_historical_funding_catchup_after_restart_and_prod_open_funding_sync(self) -> None:
        """Доначисляет пропущенные 8h-фандинги при рестарте Paper (с точным qty_at) и синхронизирует открытый FUNDING_FEE в Prod."""
        # Реальные epoch-границы 8h UTC: 08:00 и 16:00 UTC (2026-12-17)
        t_open = 1_797_480_000_000       # 04:00 UTC (кратность не 8h; 08:00 = t_open + 4h, 16:00 = t_open + 12h)
        t_08 = (t_open // 28_800_000 + 1) * 28_800_000
        t_add = t_08 + 4 * 3_600_000
        t_16 = t_08 + 8 * 3_600_000
        t_now = t_16 + 300_000

        with tempfile.TemporaryDirectory() as td:
            specs = SpecManager(specs_cfg={"SOLUSDT": {"tick_size": "0.01", "step_size": "0.01", "min_qty": "0.01", "min_notional_usd": 5.0}})
            p_store = PaperBrokerStore(Path(td) / "pb")
            broker = PaperGridBroker("p_hist", PaperBrokerConfig(0.0, 0.0002, 0.0005, True), specs, p_store, 1e-8)
            broker.update_price("SOLUSDT", 100.0)
            # Открыли 2.0 SHORT до 08:00, затем докупили ещё 1.0 SHORT в 12:00 (итого 3.0 к 16:00)
            broker._apply_fill(
                order_id=1, client_order_id="c1", symbol="SOLUSDT", order_side="SELL", position_side="SHORT",
                order_type="MARKET", order_price=100.0, fill_price=100.0, qty=2.0, fee_rate=0.0005, now_ms=t_open,
            )
            broker._apply_fill(
                order_id=2, client_order_id="c2", symbol="SOLUSDT", order_side="SELL", position_side="SHORT",
                order_type="LIMIT", order_price=100.0, fill_price=100.0, qty=1.0, fee_rate=0.0002, now_ms=t_add,
            )

            paper_raw = StrictConfigLoader.read_json(PAPER_CFG_PATH)
            passport = StrictConfigLoader.load_strategy_passport(
                STRATEGIES_DIR / "atr_grid_5x30_curpx_r3d.json",
                "p_hist",
                {**paper_raw["active_strategies"]["markov_grid_paper"], "symbols": ["SOLUSDT"]},
            )
            rt_store = RuntimeStateStore(Path(td) / "rt")
            an = GridAnalyticsManager("p_hist", passport.strategy_id, 1000.0, ["SOLUSDT"], JsonCsvAnalyticsStore("p_hist", Path(td) / "an", 300, 30.0), 0.0)
            fsm = PositionLifecycleFSM(
                passport, broker, specs, rt_store,
                GridBuilderFactory.create(passport.grid, GridCapitalSizer(passport.sizing), specs, 0.05),
                GridValidator(specs, 0.05),
                GridTopologyHealer(specs, True, 0.05, 1e-8, max_active_limit_orders_per_side=5),
                an, 1e-8, 0.0005, income_collector=broker, liquidation_retry_delay_sec=0.0,
                order_placement_cfg=OrderPlacementConfig.instant(),
            )
            st = fsm.states["SOLUSDT"]["SHORT"]
            st.lifecycle = PositionLifecycleState.ACTIVE
            st.in_position = True
            st.opened_ts_ms = t_open
            st.entry_price = 100.0
            st.avg_entry_price = 100.0
            st.position_qty = 3.0
            st.entry_fee_usd = 0.10
            st.accrued_fees_usd = 0.02
            fsm.last_prices["SOLUSDT"] = 100.0

            class _HistPub(_FakePublicClient):
                async def get_premium_index_bulk(self, symbols: Any) -> Dict[str, Dict[str, float]]:
                    return {s: {"mark_price": 100.0, "funding_rate": 0.001, "next_funding_time_ms": t_16 + 28_800_000} for s in symbols}

                async def get_funding_rate_history(self, symbol: str, start_time_ms: Any = None, end_time_ms: Any = None, limit: int = 1000) -> List[Dict[str, Any]]:
                    _ = symbol, start_time_ms, end_time_ms, limit
                    return [
                        {"symbol": "SOLUSDT", "fundingTime": t_08, "fundingRate": "0.001", "markPrice": "100.0"},
                        {"symbol": "SOLUSDT", "fundingTime": t_16 + 15, "fundingRate": "0.002", "markPrice": "100.0"},
                    ]

            guard = PortfolioRiskGuard(passport.portfolio_risk, 1000.0)
            slot = dataclasses.make_dataclass("PaperSlot", [("passport", Any), ("portfolio_risk_guard", Any), ("broker", Any), ("fsm", Any), ("analytics", Any)])(
                passport, guard, broker, fsm, an
            )
            pub = _HistPub(BinanceFuturesConfig.from_dict(paper_raw["binance_futures"]))
            await refresh_funding_rates(pub, [slot], now_ms=t_now)

            # 08:00: +2.0 * 100 * 0.001 = +0.20; 16:00: +3.0 * 100 * 0.002 = +0.60 -> итого +0.80
            self.assertAlmostEqual(st.accrued_funding_usd, 0.80, places=6)
            self.assertAlmostEqual(an.state["open_funding_usd_total"], 0.80, places=6)
            dash = format_analytics_dashboard_html(an.state)
            self.assertIn("Комиссии: <code>-$0.12</code>", dash)
            self.assertIn("Funding: <code>$+0.80</code>", dash)

            # Повторный вызов и живой тик в том же 8h-слоте (с ms-джиттером) не дублируют фандинг
            broker._funding_snapshots["SOLUSDT"] = (0.002, 100.0, t_16)
            await refresh_funding_rates(pub, [slot], now_ms=t_now + 60_000)
            self.assertAlmostEqual(st.accrued_funding_usd, 0.80, places=6)

            # Проверка PROD-ветки (signed fetch_income FUNDING_FEE синхронизирует открытый стейт и аналитику)
            class _ProdClient:
                api_key = "LIVE"
                def __init__(self) -> None:
                    self.calls = 0
                async def fetch_income(self, **kw: Any) -> List[Dict[str, Any]]:
                    _ = kw
                    self.calls += 1
                    return [{"tranId": "1", "time": t_08, "incomeType": "FUNDING_FEE", "income": "0.25"}]

            prod_cl = _ProdClient()
            prod_fsm = PositionLifecycleFSM(
                passport, prod_cl, specs, RuntimeStateStore(Path(td) / "rt_prod"),
                GridBuilderFactory.create(passport.grid, GridCapitalSizer(passport.sizing), specs, 0.05),
                GridValidator(specs, 0.05),
                GridTopologyHealer(specs, True, 0.05, 1e-8, max_active_limit_orders_per_side=5),
                an, 1e-8, 0.0005, order_placement_cfg=OrderPlacementConfig.instant(),
            )
            pst = prod_fsm.states["SOLUSDT"]["SHORT"]
            pst.lifecycle, pst.in_position, pst.opened_ts_ms, pst.position_qty = PositionLifecycleState.ACTIVE, True, t_open, 2.0
            prod_slot = dataclasses.make_dataclass("ProdSlot", [("passport", Any), ("portfolio_risk_guard", Any), ("client", Any), ("fsm", Any), ("analytics", Any)])(
                passport, guard, prod_cl, prod_fsm, an
            )
            await refresh_funding_rates(pub, [prod_slot], now_ms=t_now)
            await refresh_funding_rates(pub, [prod_slot], now_ms=t_now + 300_000)
            self.assertEqual(prod_cl.calls, 1)  # водяной знак 8h-окна исключает лишние REST-запросы
            self.assertAlmostEqual(pst.accrued_funding_usd, 0.25, places=6)
