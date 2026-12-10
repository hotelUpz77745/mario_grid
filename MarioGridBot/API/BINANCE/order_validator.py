# Path: MarioGridBot/API/BINANCE/order_validator.py
# Role: Унифицированная обёртка APIResponse и валидатор ответов Binance Futures (по образцу HRON_3, с обработкой -2011)

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from MarioGridBot.c_log import UnifiedLogger


@dataclass
class APIResponse:
    """Унифицированный контейнер ответа REST API Binance Futures."""

    success: bool
    data: Any = None
    error_code: Optional[int] = None
    error_msg: Optional[str] = None
    meta: Dict[str, Any] = field(default_factory=dict)


class OrderValidator:
    """Валидатор ответов создания и отмены одиночных и пакетных ордеров Binance USD-M Futures."""

    def __init__(self, logger: UnifiedLogger):
        self.logger = logger

    def validate_order_create(self, res: APIResponse, *, order_type: str) -> APIResponse:
        if not res.success:
            if res.error_code is not None:
                self.logger.error(f"Binance order error code={res.error_code} msg={res.error_msg}")
            return res

        data = res.data
        if not isinstance(data, dict):
            res.success = False
            res.error_msg = "INVALID_RESPONSE_FORMAT"
            return res

        status = str(data.get("status", "")).upper()
        executed = float(data.get("executedQty", 0.0) or 0.0)

        if order_type == "MARKET":
            if status != "FILLED" or executed <= 0.0:
                res.success = False
                res.error_msg = f"MARKET_NOT_FILLED(status={status}, executed={executed})"
            return res

        if status in ("NEW", "PARTIALLY_FILLED", "FILLED"):
            return res

        res.success = False
        res.error_msg = f"ORDER_STATUS={status}"
        return res

    def validate_batch_create(
        self, res: APIResponse, expected_count: Optional[int] = None
    ) -> List[APIResponse]:
        """Разбирает ответ POST /fapi/v1/batchOrders строго с сохранением числа элементов чанка."""
        exp_n = max(1, int(expected_count)) if expected_count is not None else 1
        if not res.success or not isinstance(res.data, list):
            return [
                APIResponse(
                    success=False,
                    data=res.data,
                    error_code=res.error_code,
                    error_msg=res.error_msg,
                    meta=dict(res.meta),
                )
                for _ in range(exp_n)
            ]

        results: List[APIResponse] = []
        for item in res.data:
            if isinstance(item, dict) and "orderId" in item:
                item_res = APIResponse(success=True, data=item)
                results.append(self.validate_order_create(item_res, order_type=str(item.get("type", "LIMIT")).upper()))
            elif isinstance(item, dict):
                code = item.get("code")
                msg = item.get("msg", "BATCH_ITEM_FAILED")
                self.logger.error(f"Binance batch order item failed: code={code} msg={msg}")
                results.append(APIResponse(success=False, data=item, error_code=code, error_msg=str(msg)))
            else:
                results.append(APIResponse(success=False, data=item, error_msg="INVALID_BATCH_ITEM"))

        if expected_count is not None:
            while len(results) < expected_count:
                results.append(APIResponse(success=False, error_msg="MISSING_BATCH_ITEM"))
        return results

    def validate_order_cancel(self, res: APIResponse) -> APIResponse:
        """
        Валидирует отмену одного ордера или batchOrders:
        ошибка -2011 (Unknown order / already canceled/filled) трактуется как идемпотентный успех.
        """
        if not res.success:
            if res.error_code == -2011:
                self.logger.debug("Order already canceled or filled (-2011)")
                res.success = True
                res.error_code = None
                res.error_msg = None
            elif res.error_code is not None:
                self.logger.error(f"Binance cancel error code={res.error_code} msg={res.error_msg}")
            return res

        data = res.data
        if isinstance(data, list):
            failed_items: List[str] = []
            for item in data:
                if not isinstance(item, dict):
                    failed_items.append(f"unexpected={item}")
                    continue
                code = item.get("code")
                if code is not None and code != 200:
                    if code == -2011:
                        continue
                    failed_items.append(f"code={code}:{item.get('msg')}")
                    continue
                status = str(item.get("status", "")).upper()
                if status and status != "CANCELED":
                    failed_items.append(f"status={status}")
            if failed_items:
                res.success = False
                res.error_msg = f"CANCEL_BATCH_PARTIAL_FAILED: {'; '.join(failed_items)}"
                self.logger.error(res.error_msg)
            return res

        if isinstance(data, dict):
            code = data.get("code")
            if code is not None and code != 200:
                if code == -2011:
                    return res
                res.success = False
                res.error_code = int(code)
                res.error_msg = str(data.get("msg", "CANCEL_FAILED"))
                return res
            if str(data.get("status", "")).upper() == "CANCELED":
                return res
            res.success = False
            res.error_msg = f"CANCEL_FAILED: status={data.get('status')}"
            return res

        res.success = False
        res.error_msg = "INVALID_RESPONSE_FORMAT"
        return res
