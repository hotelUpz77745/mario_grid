# Path: MarioGridBot/CORE/MARKOV/portfolio_risk_guard.py
# Role: Портфельный риск-контроллер сеток (лимит однонаправленных сеток, кап открытого риска до SL, DD-throttle, funding-guard — порт из Mario)

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Optional, Sequence

from MarioGridBot.CORE.config_loader import PortfolioRiskConfig
from MarioGridBot.CORE.models import GridPositionState, PositionLifecycleState, SideType


@dataclass(frozen=True, slots=True)
class PortfolioRiskDecision:
    """Результат проверки портфельных ограничений перед открытием новой сетки."""

    allowed: bool
    size_multiplier: float
    drawdown_ratio: float
    open_risk_ratio: float
    same_side_count: int
    block_reason: Optional[str] = None


class PortfolioRiskGuard:
    """
    Слой портфельного управления риском поверх одиночных сигналов (точный порт из Mario под сетки):
    1. Лимит активных сеток в одном направлении (max_same_side_grids) — защита от синхронных проливов альтов.
    2. Кап суммарного открытого стоп-риска всех сеток (max_portfolio_risk_ratio) — ограничение хвоста потерь.
    3. Опциональный ступенчатый Drawdown Throttle от High-Water Mark (HWM) капитала.
    4. Фильтр перегретого 8h фандинга (funding_guard_enabled) — сжатие объёма против экстремального funding rate.
    """

    def __init__(self, cfg: PortfolioRiskConfig, start_equity_usd: float):
        self.cfg = cfg
        self.hwm_equity_usd: float = max(0.0, float(start_equity_usd))
        self._latest_funding_rate: Dict[str, float] = {}

    def update_funding_rate(self, symbol: str, funding_rate: float) -> None:
        self._latest_funding_rate[symbol.upper().strip()] = float(funding_rate)

    def update_equity(self, equity_usd: float) -> float:
        eq = float(equity_usd)
        if eq > self.hwm_equity_usd:
            self.hwm_equity_usd = eq
        if self.hwm_equity_usd <= 0.0:
            return 0.0
        return max(0.0, (self.hwm_equity_usd - eq) / self.hwm_equity_usd)

    def evaluate(
        self,
        symbol: str,
        side: SideType,
        equity_usd: float,
        active_states: Sequence[GridPositionState],
    ) -> PortfolioRiskDecision:
        dd_ratio = self.update_equity(equity_usd)
        if not self.cfg.enabled:
            return PortfolioRiskDecision(True, 1.0, dd_ratio, 0.0, 0, None)

        same_side = 0
        open_risk_usd = 0.0
        for st in active_states:
            if st.lifecycle == PositionLifecycleState.IDLE:
                continue
            if st.side == side:
                same_side += 1
            open_risk_usd += st.worst_case_sl_risk_usd()

        open_risk_ratio = (open_risk_usd / equity_usd) if equity_usd > 0.0 else 0.0

        if self.cfg.max_same_side_grids is not None and same_side >= self.cfg.max_same_side_grids:
            return PortfolioRiskDecision(
                False, 0.0, dd_ratio, open_risk_ratio, same_side, "MAX_SAME_SIDE_GRIDS"
            )

        if self.cfg.max_portfolio_risk_ratio is not None and open_risk_ratio >= self.cfg.max_portfolio_risk_ratio:
            return PortfolioRiskDecision(
                False, 0.0, dd_ratio, open_risk_ratio, same_side, "MAX_PORTFOLIO_RISK"
            )

        mult = 1.0
        if self.cfg.dd_throttle_enabled:
            if dd_ratio >= self.cfg.dd_tier2_ratio:
                mult *= self.cfg.dd_tier2_multiplier
            elif dd_ratio >= self.cfg.dd_tier1_ratio:
                mult *= self.cfg.dd_tier1_multiplier

        if self.cfg.funding_guard_enabled:
            fr = self._latest_funding_rate.get(symbol.upper().strip())
            if fr is not None:
                adverse = (side == "LONG" and fr >= self.cfg.max_adverse_funding_rate) or (
                    side == "SHORT" and fr <= -self.cfg.max_adverse_funding_rate
                )
                if adverse:
                    mult *= self.cfg.adverse_funding_multiplier

        return PortfolioRiskDecision(True, mult, dd_ratio, open_risk_ratio, same_side, None)
