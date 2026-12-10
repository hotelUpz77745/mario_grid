# Path: MarioGridBot/API/BINANCE/income_collector.py
# Role: Сборщик фактического реализованного PnL, комиссий (вкл. BNB) и Funding Fee с чанкингом окон <= 7 дней и дедупликацией

from __future__ import annotations

import asyncio
from typing import Any, Dict, List, Optional, Set, Tuple

from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.models import SideType


_DEFAULT_MAX_WINDOW_MS = 6 * 86_400_000  # 6 дней (< жёсткого 7-дневного лимита Binance -1127)


class IncomeCollector:
    """
    Собирает фактическую прибыль, комиссии и фандинг закрытого цикла из userTrades и income:
    - режет длинные циклы (> 7 дней) на безопасные чанки <= 6 дней (защита от Binance -1127);
    - дедуплицирует сделки по trade id и записи фандинга по tranId;
    - выдерживает короткую паузу settle_delay_sec перед запросом, чтобы свежая MARKET-сделка успела проиндексироваться.
    """

    def __init__(self, settle_delay_sec: float = 0.35, max_window_ms: int = _DEFAULT_MAX_WINDOW_MS) -> None:
        self.logger = UnifiedLogger("IncomeCollector")
        self.settle_delay_sec = max(0.0, float(settle_delay_sec))
        self.max_window_ms = max(60_000, int(max_window_ms))

    @staticmethod
    def build_time_windows(
        start_time_ms: Optional[int],
        end_time_ms: Optional[int],
        max_window_ms: int = _DEFAULT_MAX_WINDOW_MS,
    ) -> List[Tuple[Optional[int], Optional[int]]]:
        """Разбивает интервал [start_time_ms, end_time_ms] на чанки длиной <= max_window_ms."""
        if start_time_ms is None or end_time_ms is None:
            return [(start_time_ms, end_time_ms)]
        s = int(start_time_ms)
        e = int(end_time_ms)
        if e <= s:
            return [(s, s + 1)]
        step = max(60_000, int(max_window_ms))
        windows: List[Tuple[Optional[int], Optional[int]]] = []
        cursor = s
        while cursor < e:
            nxt = min(e, cursor + step)
            windows.append((cursor, nxt))
            cursor = nxt
        return windows

    async def collect_cycle_pnl(
        self,
        client: Any,
        symbol: str,
        side: SideType,
        start_time_ms: Optional[int],
        end_time_ms: Optional[int],
    ) -> Optional[Dict[str, float]]:
        sym = symbol.upper().strip()
        if self.settle_delay_sec > 0.0:
            await asyncio.sleep(self.settle_delay_sec)

        windows = self.build_time_windows(start_time_ms, end_time_ms, self.max_window_ms)

        gross_pnl = 0.0
        fees_usd = 0.0
        bnb_price: Optional[float] = None
        matched_trades = 0
        seen_trade_keys: Set[Any] = set()

        for w_start, w_end in windows:
            cursor = w_start
            while True:
                trades = await client.fetch_user_trades(
                    symbol=sym,
                    start_time_ms=cursor,
                    end_time_ms=w_end,
                    limit=1000,
                )
                if not trades:
                    break
                max_ts = cursor or 0
                for t in trades:
                    ts = int(t.get("time", 0) or 0)
                    if ts > max_ts:
                        max_ts = ts
                    if str(t.get("positionSide", "")).upper() != side:
                        continue
                    if start_time_ms is not None and ts < start_time_ms:
                        continue
                    t_key = t.get("id") if t.get("id") is not None else (
                        ts, t.get("orderId"), t.get("qty"), t.get("price"), t.get("realizedPnl")
                    )
                    if t_key in seen_trade_keys:
                        continue
                    seen_trade_keys.add(t_key)

                    matched_trades += 1
                    gross_pnl += float(t.get("realizedPnl", 0.0) or 0.0)
                    comm_val = abs(float(t.get("commission", 0.0) or 0.0))
                    asset = str(t.get("commissionAsset", "")).upper()
                    if asset == "BNB" and comm_val > 0.0:
                        if bnb_price is None:
                            try:
                                px_map = await client.get_prices_bulk(["BNBUSDT"])
                                bnb_price = float(px_map.get("BNBUSDT", 0.0)) or None
                            except Exception:
                                bnb_price = None
                        fees_usd += (comm_val * bnb_price) if (bnb_price and bnb_price > 0.0) else comm_val
                    else:
                        fees_usd += comm_val

                if len(trades) < 1000 or w_end is None or max_ts + 1 >= w_end:
                    break
                cursor = max_ts + 1

        funding_usd = 0.0
        seen_income_keys: Set[Any] = set()
        for w_start, w_end in windows:
            incomes = await client.fetch_income(
                symbol=sym,
                income_type="FUNDING_FEE",
                start_time_ms=w_start,
                end_time_ms=w_end,
                limit=1000,
            )
            for row in incomes:
                ts = int(row.get("time", 0) or 0)
                if start_time_ms is not None and ts < start_time_ms:
                    continue
                inc_key = row.get("tranId") if row.get("tranId") is not None else (
                    ts, row.get("incomeType"), row.get("income")
                )
                if inc_key in seen_income_keys:
                    continue
                seen_income_keys.add(inc_key)
                funding_usd += float(row.get("income", 0.0) or 0.0)

        if matched_trades == 0 and funding_usd == 0.0:
            return None

        net_pnl = gross_pnl - fees_usd + funding_usd
        return {
            "gross_pnl_usd": round(gross_pnl, 6),
            "fees_usd": round(fees_usd, 6),
            "funding_usd": round(funding_usd, 6),
            "net_pnl_usd": round(net_pnl, 6),
        }
