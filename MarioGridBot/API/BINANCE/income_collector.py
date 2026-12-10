# Path: MarioGridBot/API/BINANCE/income_collector.py
# Role: Сборщик фактического реализованного PnL, комиссий (вкл. BNB-конвертацию) и Funding Fee за цикл сетки

from __future__ import annotations

from typing import Any, Dict, Optional

from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.models import SideType


class IncomeCollector:
    """Собирает фактическую прибыль, комиссии и фандинг закрытого цикла из userTrades и income (как в HRON_3)."""

    def __init__(self) -> None:
        self.logger = UnifiedLogger("IncomeCollector")

    async def collect_cycle_pnl(
        self,
        client: Any,
        symbol: str,
        side: SideType,
        start_time_ms: Optional[int],
        end_time_ms: Optional[int],
    ) -> Optional[Dict[str, float]]:
        sym = symbol.upper().strip()
        trades = await client.fetch_user_trades(
            symbol=sym,
            start_time_ms=start_time_ms,
            end_time_ms=end_time_ms,
            limit=1000,
        )

        gross_pnl = 0.0
        fees_usd = 0.0
        bnb_price: Optional[float] = None
        matched_trades = 0

        for t in trades:
            if str(t.get("positionSide", "")).upper() != side:
                continue
            ts = int(t.get("time", 0) or 0)
            if start_time_ms is not None and ts < start_time_ms:
                continue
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

        incomes = await client.fetch_income(
            symbol=sym,
            income_type="FUNDING_FEE",
            start_time_ms=start_time_ms,
            end_time_ms=end_time_ms,
            limit=1000,
        )
        funding_usd = 0.0
        for row in incomes:
            ts = int(row.get("time", 0) or 0)
            if start_time_ms is not None and ts < start_time_ms:
                continue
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
