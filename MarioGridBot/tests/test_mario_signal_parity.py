# Path: MarioGridBot/tests/test_mario_signal_parity.py
# Role: Юнит-тесты полного паритета входного контура Mario (ATR% vol-скейлинг, BTCUSDT MarketSentinel, PortfolioRiskGuard и FSM)

from __future__ import annotations

import dataclasses
import os
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict, List, Optional

os.environ["MARIOGRID_SILENT"] = "1"

from MarioGridBot.CORE.config_loader import (
    MarketSentinelConfig,
    PortfolioRiskConfig,
    StrictConfigLoader,
)
from MarioGridBot.CORE.FSM.lifecycle_fsm import PositionLifecycleFSM
from MarioGridBot.CORE.GRID.grid_builder import GridBuilderFactory, GridCapitalSizer
from MarioGridBot.CORE.GRID.grid_validator import GridValidator
from MarioGridBot.CORE.GRID.topology_healer import GridTopologyHealer
from MarioGridBot.CORE.MARKOV.indicators import (
    IncrementalADX,
    IncrementalEMA,
    calc_atr_volatility_multiplier,
)
from MarioGridBot.CORE.MARKOV.market_sentinel import MarketSentinel
from MarioGridBot.CORE.MARKOV.portfolio_risk_guard import PortfolioRiskGuard
from MarioGridBot.CORE.MARKOV.signal_engine import MarkovSignalEngine
from MarioGridBot.API.BINANCE.order_validator import APIResponse
from MarioGridBot.CORE.models import (
    Candle,
    GridLevelState,
    GridPositionState,
    MarkovSignalEvent,
    PositionLifecycleState,
)
from MarioGridBot.CORE.spec_manager import SpecManager
from MarioGridBot.STORAGE.runtime_store import RuntimeStateStore


BOT_DIR = Path(__file__).resolve().parent.parent
APP_CFG_PATH = BOT_DIR / "CFG" / "app.json"
STRATEGIES_DIR = BOT_DIR / "CFG" / "strategies"
FOUR_H_MS = 4 * 3_600_000


class _DummyBroker:
    def __init__(self) -> None:
        self.market_orders: List[Dict[str, Any]] = []
        self.limit_orders: List[Dict[str, Any]] = []
        self._oid = 100

    async def make_order(
        self,
        symbol: str,
        qty: float,
        side: str,
        position_side: str,
        order_type: str = "MARKET",
        price: Optional[float] = None,
        client_order_id: Optional[str] = None,
    ) -> APIResponse:
        self._oid += 1
        rec = {
            "orderId": self._oid,
            "symbol": symbol,
            "side": side,
            "positionSide": position_side,
            "type": order_type,
            "status": "FILLED" if order_type == "MARKET" else "NEW",
            "origQty": str(qty),
            "executedQty": str(qty) if order_type == "MARKET" else "0.0",
            "avgPrice": str(price or 100.0),
            "price": str(price or 100.0),
            "clientOrderId": client_order_id or "",
        }
        if order_type == "MARKET":
            self.market_orders.append(rec)
        else:
            self.limit_orders.append(rec)
        return APIResponse(success=True, data=rec)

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

    async def cancel_limit_orders(self, symbol: str, order_id_list: List[int]) -> APIResponse:
        return APIResponse(success=True, data=[])

    async def cancel_orders_for_side(self, symbol: str, position_side: str) -> APIResponse:
        return APIResponse(success=True, data=[])

    async def fetch_open_orders(self, symbol: str) -> Optional[List[Dict[str, Any]]]:
        return []

    async def fetch_positions(self, symbol: Optional[str] = None) -> Optional[List[Dict[str, Any]]]:
        return []


def _feed_btc_series(sentinel: MarketSentinel, daily_mult: float, days: int = 35, start_px: float = 50_000.0) -> None:
    ts = 1_700_000_000_000 - (1_700_000_000_000 % 86_400_000)
    px = start_px
    step_mult = daily_mult ** (1.0 / 6.0)
    for d in range(days):
        for _ in range(6):
            nxt = px * step_mult
            hi = max(px, nxt) * 1.003
            lo = min(px, nxt) * 0.997
            sentinel.update_benchmark(Candle("BTCUSDT", ts, ts + FOUR_H_MS, px, hi, lo, nxt, 1000.0))
            px = nxt
            ts += FOUR_H_MS


class TestMarioSignalParity(unittest.IsolatedAsyncioTestCase):
    def test_ema_adx_and_atr_volatility_multiplier(self) -> None:
        ema = IncrementalEMA(3)
        self.assertIsNone(ema.update(10.0))
        self.assertIsNone(ema.update(20.0))
        self.assertAlmostEqual(ema.update(30.0) or 0.0, 20.0, places=8)
        self.assertAlmostEqual(ema.update(40.0) or 0.0, 30.0, places=8)

        adx = IncrementalADX(5)
        ts = 0
        px = 100.0
        last_adx: Optional[float] = None
        for _ in range(30):
            nxt = px * 1.01
            last_adx = adx.update(Candle("BTCUSDT", ts, ts + FOUR_H_MS, px, nxt * 1.002, px * 0.999, nxt, 100.0))
            px = nxt
            ts += FOUR_H_MS
        self.assertIsNotNone(last_adx)
        self.assertGreater(last_adx or 0.0, 40.0)

        # ATR% = 2% при target = 2% -> 1.0
        self.assertAlmostEqual(calc_atr_volatility_multiplier(2.0, 100.0, 0.02, 0.35, 1.25), 1.0, places=8)
        # Высокая волатильность ATR% = 10% -> кламп снизу 0.35
        self.assertAlmostEqual(calc_atr_volatility_multiplier(10.0, 100.0, 0.02, 0.35, 1.25), 0.35, places=8)
        # Низкая волатильность ATR% = 0.5% -> кламп сверху 1.25
        self.assertAlmostEqual(calc_atr_volatility_multiplier(0.5, 100.0, 0.02, 0.35, 1.25), 1.25, places=8)
        # Отключён (None) -> 1.0
        self.assertAlmostEqual(calc_atr_volatility_multiplier(10.0, 100.0, None, 0.35, 1.25), 1.0, places=8)

    def test_market_sentinel_regimes_and_multipliers(self) -> None:
        cfg = MarketSentinelConfig(
            enabled=True,
            benchmark_symbol="BTCUSDT",
            btc_sentiment_enabled=True,
            btc_ema_period=20,
            btc_adx_period=14,
            btc_chop_adx_threshold=18.0,
            btc_ret_lookback_days=20,
            btc_chop_size_multiplier=0.5,
            btc_counter_long_multiplier=0.4,
            btc_counter_short_multiplier=0.5,
            block_long_in_btc_bear=False,
            breadth_enabled=False,
            breadth_adx_period=14,
            breadth_min_adx=18.0,
            breadth_min_trending_coins=3,
            breadth_defensive_multiplier=0.5,
        )
        # 1. BTC BULL -> LONG=1.0, SHORT=0.50
        s_bull = MarketSentinel(cfg, ["SOLUSDT"])
        self.assertEqual(s_bull.btc_regime, "WARMING")
        _feed_btc_series(s_bull, daily_mult=1.01, days=35)
        self.assertEqual(s_bull.btc_regime, "BULL")
        self.assertAlmostEqual(s_bull.evaluate("LONG").size_multiplier, 1.0, places=8)
        self.assertAlmostEqual(s_bull.evaluate("SHORT").size_multiplier, 0.5, places=8)

        # 2. BTC BEAR -> LONG=0.40, SHORT=1.0
        s_bear = MarketSentinel(cfg, ["SOLUSDT"])
        _feed_btc_series(s_bear, daily_mult=0.99, days=35)
        self.assertEqual(s_bear.btc_regime, "BEAR")
        self.assertTrue(s_bear.evaluate("LONG").allowed)
        self.assertAlmostEqual(s_bear.evaluate("LONG").size_multiplier, 0.4, places=8)
        self.assertAlmostEqual(s_bear.evaluate("SHORT").size_multiplier, 1.0, places=8)

        # 3. Hard block LONG in BTC BEAR
        s_block = MarketSentinel(dataclasses.replace(cfg, block_long_in_btc_bear=True), ["SOLUSDT"])
        _feed_btc_series(s_block, daily_mult=0.99, days=35)
        self.assertFalse(s_block.evaluate("LONG").allowed)
        self.assertTrue(s_block.evaluate("SHORT").allowed)

        # 4. BTC CHOP (пила около флэта -> низкий ADX) -> LONG=0.50, SHORT=0.50
        s_chop = MarketSentinel(cfg, ["SOLUSDT"])
        ts = 1_700_000_000_000 - (1_700_000_000_000 % 86_400_000)
        for i in range(35 * 6):
            px = 50_000.0 * (1.0 + (0.002 if i % 2 == 0 else -0.002))
            s_chop.update_benchmark(Candle("BTCUSDT", ts, ts + FOUR_H_MS, px, px * 1.003, px * 0.997, px, 500.0))
            ts += FOUR_H_MS
        self.assertEqual(s_chop.btc_regime, "CHOP")
        self.assertAlmostEqual(s_chop.evaluate("LONG").size_multiplier, 0.5, places=8)
        self.assertAlmostEqual(s_chop.evaluate("SHORT").size_multiplier, 0.5, places=8)

    def test_portfolio_risk_guard_same_side_open_risk_dd_and_funding(self) -> None:
        cfg = PortfolioRiskConfig(
            enabled=True,
            max_same_side_grids=2,
            max_portfolio_risk_ratio=0.10,
            dd_throttle_enabled=True,
            dd_tier1_ratio=0.15,
            dd_tier1_multiplier=0.60,
            dd_tier2_ratio=0.25,
            dd_tier2_multiplier=0.35,
            funding_guard_enabled=True,
            max_adverse_funding_rate=0.0005,
            adverse_funding_multiplier=0.50,
        )
        guard = PortfolioRiskGuard(cfg, start_equity_usd=1000.0)

        def _make_active(sym: str, side: str, sl_risk_usd: float) -> GridPositionState:
            st = GridPositionState(symbol=sym, side=side)  # type: ignore[arg-type]
            st.lifecycle = PositionLifecycleState.ACTIVE
            st.in_position = True
            st.entry_price = 100.0
            st.avg_entry_price = 100.0
            st.stop_loss_price = 90.0 if side == "LONG" else 110.0
            st.position_qty = sl_risk_usd / 10.0  # dist=10 -> risk = sl_risk_usd
            st.cur_grid_index = 1
            st.levels = [
                GridLevelState(0, 95.0, 0.0, "ACCUMULATE"),
                GridLevelState(1, 100.0, 0.0, "ANCHOR"),
                GridLevelState(2, 105.0, 0.0, "UNLOAD"),
            ]
            return st

        s1 = _make_active("SOLUSDT", "LONG", 30.0)
        s2 = _make_active("AVAXUSDT", "LONG", 30.0)
        self.assertAlmostEqual(s1.worst_case_sl_risk_usd(), 30.0, places=6)

        # 2 активных LONG == max_same_side_grids -> 3-й LONG заблокирован, но SHORT разрешён
        dec_l = guard.evaluate("ADAUSDT", "LONG", 1000.0, [s1, s2])
        self.assertFalse(dec_l.allowed)
        self.assertEqual(dec_l.block_reason, "MAX_SAME_SIDE_GRIDS")
        dec_s = guard.evaluate("ADAUSDT", "SHORT", 1000.0, [s1, s2])
        self.assertTrue(dec_s.allowed)
        self.assertAlmostEqual(dec_s.size_multiplier, 1.0, places=6)

        # Кап открытого риска: 110$ / 1000$ = 11% >= 10% -> блокирует любую сторону
        big = _make_active("ETHUSDT", "LONG", 110.0)
        dec_cap = guard.evaluate("ADAUSDT", "SHORT", 1000.0, [big])
        self.assertFalse(dec_cap.allowed)
        self.assertEqual(dec_cap.block_reason, "MAX_PORTFOLIO_RISK")

        # Drawdown Throttle + Adverse Funding
        guard.update_equity(1200.0)  # HWM = 1200
        guard.update_funding_rate("SOLUSDT", 0.0008)  # >= 0.05% неблагоприятно для LONG, благоприятно для SHORT
        # Equity 960 -> DD = 20% (Tier 1 -> 0.60x) * adverse funding (0.50x) = 0.30x
        dec_dd_l = guard.evaluate("SOLUSDT", "LONG", 960.0, [])
        self.assertTrue(dec_dd_l.allowed)
        self.assertAlmostEqual(dec_dd_l.size_multiplier, 0.30, places=6)
        # Для SHORT тот же положительный фандинг НЕ режет сайз -> только Tier 1 = 0.60x
        dec_dd_s = guard.evaluate("SOLUSDT", "SHORT", 960.0, [])
        self.assertTrue(dec_dd_s.allowed)
        self.assertAlmostEqual(dec_dd_s.size_multiplier, 0.60, places=6)
        # Equity 880 -> DD = 26.67% (Tier 2 -> 0.35x)
        dec_t2 = guard.evaluate("ADAUSDT", "LONG", 880.0, [])
        self.assertAlmostEqual(dec_t2.size_multiplier, 0.35, places=6)

    async def test_fsm_applies_vol_sentinel_and_risk_guard_multipliers(self) -> None:
        app_cfg = StrictConfigLoader.read_json(APP_CFG_PATH)
        slot_cfg = app_cfg["active_strategies"]["markov_grid_main"]
        passport = StrictConfigLoader.load_strategy_passport(
            STRATEGIES_DIR / "atr_grid_5x30_curpx_r3d.json", "test_slot", slot_cfg
        )
        # Используем фиксированный бюджет без обрезки min_notional, чтобы точно проверить произведение множителей
        sizing_fixed = dataclasses.replace(passport.sizing, mode="fixed", fixed_notional_usd=400.0, fixed_apply_multipliers=True)
        ms_cfg = dataclasses.replace(passport.market_sentinel, enabled=True, btc_sentiment_enabled=True, btc_ema_period=20)
        pr_cfg = dataclasses.replace(
            passport.portfolio_risk,
            enabled=True,
            max_same_side_grids=1,
            funding_guard_enabled=True,
            max_adverse_funding_rate=0.0005,
            adverse_funding_multiplier=0.5,
        )
        p_test = dataclasses.replace(passport, symbols=["SOLUSDT", "AVAXUSDT"], sizing=sizing_fixed, market_sentinel=ms_cfg, portfolio_risk=pr_cfg)
        specs = SpecManager(
            specs_cfg={
                "SOLUSDT": {"tick_size": "0.01", "step_size": "0.01", "min_qty": "0.01", "min_notional_usd": 5.0},
                "AVAXUSDT": {"tick_size": "0.01", "step_size": "0.01", "min_qty": "0.01", "min_notional_usd": 5.0},
            }
        )
        sentinel = MarketSentinel(ms_cfg, p_test.symbols)
        _feed_btc_series(sentinel, daily_mult=0.99, days=35)  # BTC BEAR -> LONG mult = 0.40
        self.assertEqual(sentinel.btc_regime, "BEAR")

        guard = PortfolioRiskGuard(pr_cfg, 1000.0)
        guard.update_funding_rate("SOLUSDT", 0.0010)  # adverse LONG -> 0.50

        broker = _DummyBroker()
        with tempfile.TemporaryDirectory() as td:
            fsm = PositionLifecycleFSM(
                passport=p_test,
                broker=broker,
                spec_manager=specs,
                runtime_store=RuntimeStateStore(Path(td)),
                grid_builder=GridBuilderFactory.create(p_test.grid, GridCapitalSizer(p_test.sizing), specs, 0.05),
                grid_validator=GridValidator(specs, 0.05),
                topology_healer=GridTopologyHealer(
                    specs,
                    True,
                    0.05,
                    1e-8,
                    max_active_limit_orders_per_side=p_test.grid.max_active_limit_orders_per_side,
                ),
                analytics=None,
                qty_zero_epsilon=1e-8,
                taker_fee_rate=0.0005,
                market_sentinel=sentinel,
                portfolio_risk_guard=guard,
            )
            fsm.set_trading_enabled(True)
            fsm.on_price_tick("SOLUSDT", 100.0)
            fsm.on_price_tick("AVAXUSDT", 100.0)

            # base=400 * conf(1.5) * vol(0.8) * sentinel(0.4) * funding(0.5) = 400 * 0.24 = 96.0 USDT
            sig1 = MarkovSignalEvent("SOLUSDT", "LONG", 1_700_000_000_000, 100.0, "BULL", 0.5, 0.8, 1.5, 2.5, 0.3, volatility_multiplier=0.8)
            ok1 = await fsm.handle_markov_signal(sig1, [])
            self.assertTrue(ok1)
            self.assertAlmostEqual(fsm.states["SOLUSDT"]["LONG"].allocated_notional_usd or 0.0, 96.0, places=4)

            # 2-й LONG должен быть заблокирован PortfolioRiskGuard (max_same_side_grids=1)
            sig2 = MarkovSignalEvent("AVAXUSDT", "LONG", 1_700_000_000_000, 100.0, "BULL", 0.5, 0.8, 1.0, 2.0, 0.3, volatility_multiplier=1.0)
            ok2 = await fsm.handle_markov_signal(sig2, [])
            self.assertFalse(ok2)

    def test_markov_engine_populates_volatility_multiplier(self) -> None:
        app_cfg = StrictConfigLoader.read_json(APP_CFG_PATH)
        slot_cfg = app_cfg["active_strategies"]["markov_grid_main"]
        passport = StrictConfigLoader.load_strategy_passport(
            STRATEGIES_DIR / "atr_grid_5x30_curpx_r3d.json", "s1", slot_cfg
        )
        mk_with_vol = dataclasses.replace(passport.markov, target_atr_pct_ratio=0.02, vol_min_multiplier=0.35, vol_max_multiplier=1.25)
        engine = MarkovSignalEngine(mk_with_vol, ["SOLUSDT"])
        ts = 1_700_000_000_000 - (1_700_000_000_000 % 86_400_000)
        px = 100.0
        vols: List[float] = []
        for _ in range(55 * 6):
            nxt = px * 1.004
            c = Candle("SOLUSDT", ts, ts + FOUR_H_MS, px, nxt * 1.003, px * 0.997, nxt, 1000.0)
            sig = engine.update_and_evaluate("SOLUSDT", c)
            if sig is not None:
                vols.append(sig.volatility_multiplier)
            px = nxt
            ts += FOUR_H_MS
        self.assertGreater(len(vols), 0)
        # При спокойных ~0.8% барах и target=2.0% vol_mult упирается в верхний кламп 1.25
        self.assertTrue(all(0.35 <= v <= 1.25 for v in vols))
        self.assertTrue(any(v > 1.05 for v in vols))


if __name__ == "__main__":
    unittest.main()
