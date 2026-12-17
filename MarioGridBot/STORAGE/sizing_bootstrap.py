# Path: MarioGridBot/STORAGE/sizing_bootstrap.py
# Role: Одноразовый bootstrap и загрузчик пер-монетных блоков sizing (CFG/sizing/template.json + symbols/*.json)

from __future__ import annotations

import copy
from pathlib import Path
from typing import Any, Dict, List, Sequence

from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.config_loader import (
    PerSymbolSizingConfig,
    SizingConfig,
    StrategyPassport,
    StrictConfigLoader,
)
from MarioGridBot.STORAGE.json_io import atomic_write_json


class PerSymbolSizingBootstrap:
    """
    Управляет субдоменом пер-символьного сайзинга по образцу HRON_3 (CFG/universes + RUNTIME_FSM):
    - читает шаблон `template.json` (если в изолированном каталоге ещё отсутствует — создаёт из `slot_cfg["sizing"]`);
    - для каждой монеты из слота однократно создаёт `symbols/{SYMBOL}.json` (только если файла нет);
    - существующие `symbols/{SYMBOL}.json` НИКОГДА не перезаписываются — ручные правки сохраняются навсегда.
    """

    @staticmethod
    def _build_symbol_payload(template_raw: Dict[str, Any], symbol: str) -> Dict[str, Any]:
        payload = copy.deepcopy(template_raw)
        out: Dict[str, Any] = {
            "_symbol": symbol,
            "_role": f"Индивидуальный блок sizing для {symbol} (LONG и SHORT); правится вручную, повторно не перезаписывается",
        }
        for k, v in payload.items():
            if k not in ("_file", "_role", "_symbol"):
                out[k] = v
        return out

    @classmethod
    def bootstrap_and_load_for_slot(
        cls,
        sizing_dir: Path,
        slot_cfg: Dict[str, Any],
        symbols: Sequence[str],
        create_missing: bool = True,
    ) -> Dict[str, SizingConfig]:
        per_cfg = PerSymbolSizingConfig.from_dict(slot_cfg["per_symbol_sizing"])
        if not per_cfg.enabled:
            return {}

        base_dir = Path(sizing_dir).resolve()
        template_path = base_dir / per_cfg.template_file
        sym_folder = base_dir / per_cfg.symbols_dir
        logger = UnifiedLogger("PerSymbolSizingBootstrap")

        if create_missing:
            base_dir.mkdir(parents=True, exist_ok=True)
            sym_folder.mkdir(parents=True, exist_ok=True)
            if not template_path.exists():
                tpl = copy.deepcopy(slot_cfg["sizing"])
                atomic_write_json(template_path, tpl)
                logger.info(f"Created sizing template -> {template_path}")

        if not template_path.exists():
            raise FileNotFoundError(f"Sizing template not found: {template_path}")
        template_raw = StrictConfigLoader.read_json(template_path)

        sb = float(slot_cfg["start_balance_usd"])
        out: Dict[str, SizingConfig] = {}
        created_syms: List[str] = []

        for raw_sym in symbols:
            sym = str(raw_sym).upper().strip()
            if not sym:
                continue
            sym_file = sym_folder / f"{sym}.json"
            if not sym_file.exists():
                if not create_missing:
                    raise FileNotFoundError(f"Missing per-symbol sizing config: {sym_file}")
                atomic_write_json(sym_file, cls._build_symbol_payload(template_raw, sym))
                created_syms.append(sym)
            raw_sym_cfg = StrictConfigLoader.read_json(sym_file)
            out[sym] = SizingConfig.from_dict(raw_sym_cfg, start_balance_usd=sb)

        if created_syms:
            logger.info(f"Bootstrapped {len(created_syms)} per-symbol sizing configs: {created_syms}")
        return out

    @classmethod
    def load_enabled_slots_with_sizing(
        cls,
        base_dir: Path,
        app_cfg: Dict[str, Any],
        create_missing: bool = True,
    ) -> List[StrategyPassport]:
        b_dir = Path(base_dir).resolve()
        paths_cfg = app_cfg["paths"]
        strategies_dir = (b_dir / str(paths_cfg["strategies_dir"])).resolve()
        sizing_dir = (b_dir / str(paths_cfg["sizing_dir"])).resolve()
        active_map: Dict[str, Any] = app_cfg["active_strategies"]

        passports: List[StrategyPassport] = []
        for slot_id, s_cfg in active_map.items():
            if not isinstance(s_cfg, dict) or not bool(s_cfg["enabled"]):
                continue
            syms = [str(s).upper().strip() for s in s_cfg["symbols"] if str(s).strip()]
            sym_sizing = cls.bootstrap_and_load_for_slot(
                sizing_dir=sizing_dir,
                slot_cfg=s_cfg,
                symbols=syms,
                create_missing=create_missing,
            )
            passport_path = strategies_dir / str(s_cfg["passport"])
            passports.append(
                StrictConfigLoader.load_strategy_passport(
                    passport_path,
                    slot_id=str(slot_id),
                    slot_cfg=s_cfg,
                    symbol_sizing=sym_sizing,
                )
            )
        if not passports:
            raise ValueError("No enabled slots found in app.json['active_strategies']")
        return passports
