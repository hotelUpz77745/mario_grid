# Path: MarioGridBot/CORE/FSM/reconciler.py
# Role: Тонкий координатор пакетного REST-аудита позиций и лимиток (делегирует лечение в PositionLifecycleFSM)

from __future__ import annotations

import asyncio
from typing import Any, Dict, List, Tuple

from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.FSM.lifecycle_fsm import PositionLifecycleFSM


class ExchangeReconciler:
    """
    Запрашивает живые позиции и открытые ордера за 2 пакетных REST-вызова
    и прогоняет каждую (symbol, side) пула через PositionLifecycleFSM.reconcile_side_from_exchange().
    """

    def __init__(self, fsm: PositionLifecycleFSM):
        self.fsm = fsm
        self.logger = UnifiedLogger(f"Reconciler[{fsm.passport.slot_id}]")
        self._reconcile_lock = asyncio.Lock()

    async def reconcile_all(self) -> Dict[str, int]:
        stats = {
            "checked_sides": 0,
            "healed_orders_placed": 0,
            "healed_orders_canceled": 0,
            "orphans_cleaned": 0,
            "closed_finalized": 0,
            "sl_triggered": 0,
            "edge_completed": 0,
        }

        async with self._reconcile_lock:
            positions = await self.fsm.broker.fetch_positions()
            if positions is None:
                self.logger.warning("Reconcile skipped: fetch_positions returned None")
                return stats
            open_orders = await self.fsm.broker.fetch_open_orders()
            if open_orders is None:
                self.logger.warning("Reconcile skipped: fetch_open_orders returned None")
                return stats

            pos_map: Dict[Tuple[str, str], Tuple[float, float]] = {}
            for p in positions:
                sym = str(p.get("symbol", "")).upper().strip()
                ps = str(p.get("positionSide", "")).upper().strip()
                if ps in ("LONG", "SHORT"):
                    pos_map[(sym, ps)] = (
                        abs(float(p.get("positionAmt", 0.0) or 0.0)),
                        float(p.get("entryPrice", 0.0) or 0.0),
                    )

            orders_by_sym_side: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
            for o in open_orders:
                sym = str(o.get("symbol", "")).upper().strip()
                ps = str(o.get("positionSide", "")).upper().strip()
                if ps in ("LONG", "SHORT"):
                    orders_by_sym_side.setdefault((sym, ps), []).append(o)

            for sym in self.fsm.passport.symbols:
                for side in ("LONG", "SHORT"):
                    stats["checked_sides"] += 1
                    live_qty, live_ep = pos_map.get((sym, side), (0.0, 0.0))
                    side_orders = orders_by_sym_side.get((sym, side), [])
                    r = await self.fsm.reconcile_side_from_exchange(sym, side, live_qty, live_ep, side_orders)  # type: ignore[arg-type]
                    stats["healed_orders_placed"] += r["healed_placed"]
                    stats["healed_orders_canceled"] += r["healed_canceled"]
                    stats["orphans_cleaned"] += r["orphans_cleaned"]
                    stats["closed_finalized"] += r["closed_finalized"]
                    stats["sl_triggered"] += r["sl"]
                    stats["edge_completed"] += r["edge"]

        return stats
