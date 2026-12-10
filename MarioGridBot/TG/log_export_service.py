# Path: MarioGridBot/TG/log_export_service.py
# Role: Сервис выгрузки хвоста логов, ZIP-архивов ротаций и Runtime Backup через BackupExportPort

from __future__ import annotations

import asyncio
import glob
import zipfile
from collections import deque
from pathlib import Path
from typing import List, Optional

from aiogram.exceptions import TelegramNetworkError
from aiogram.types import CallbackQuery, FSInputFile

from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.ports import BackupExportPort


class LogExportService:
    """Инкапсулирует чтение хвоста логов, ZIP-упаковку и выгрузку Runtime Backup через порт BackupExportPort."""

    def __init__(self, logs_dir: Path, backup_exporter: Optional[BackupExportPort] = None):
        self.logs_dir = Path(logs_dir)
        self.backup_exporter = backup_exporter
        self.logger = UnifiedLogger("TGLogExportService")

    @staticmethod
    def create_zip(files: List[Path], target_zip_path: Path) -> bool:
        try:
            target_zip_path.parent.mkdir(parents=True, exist_ok=True)
            with zipfile.ZipFile(target_zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
                for fpath in files:
                    if fpath.exists():
                        zf.write(fpath, arcname=fpath.name)
            return True
        except Exception:
            return False

    @staticmethod
    def extract_log_tail(source_path: Path, target_path: Path, max_lines: int = 1000) -> bool:
        try:
            target_path.parent.mkdir(parents=True, exist_ok=True)
            with source_path.open("r", encoding="utf-8", errors="replace") as fh:
                lines = deque(fh, maxlen=max_lines)
            with target_path.open("w", encoding="utf-8") as fh:
                fh.writelines(lines)
            return True
        except Exception:
            return False

    @staticmethod
    async def send_document_with_retry(
        callback: CallbackQuery,
        file_path: Path,
        filename: str,
        caption: str,
        retries: int = 2,
    ) -> None:
        if callback.message is None:
            return
        last_err: Optional[Exception] = None
        for attempt in range(retries):
            try:
                await callback.message.answer_document(
                    FSInputFile(str(file_path), filename=filename),
                    caption=caption,
                    parse_mode="HTML",
                    request_timeout=60,
                )
                return
            except Exception as exc:
                last_err = exc
                if isinstance(exc, (TelegramNetworkError, asyncio.TimeoutError)) and attempt + 1 < retries:
                    await asyncio.sleep(1.0)
                    continue
                raise
        if last_err is not None:
            raise last_err

    async def send_part_tail(self, callback: CallbackQuery, max_lines: int = 1000) -> None:
        if callback.message is None:
            return
        log_path = self.logs_dir / "all.log"
        if not log_path.exists():
            await callback.message.answer("⚠️ Файл logs/all.log ещё не создан.")
            return
        tail_path = self.logs_dir / f"recent_tail_{max_lines}.log"
        if not self.extract_log_tail(log_path, tail_path, max_lines=max_lines):
            await callback.message.answer("❌ Не удалось извлечь срез лога.")
            return
        kb_sz = tail_path.stat().st_size / 1024.0
        await self.send_document_with_retry(
            callback,
            tail_path,
            filename=tail_path.name,
            caption=f"📄 <b>Срез лога ({max_lines} строк)</b> | <code>{kb_sz:.1f} KB</code>",
        )

    async def send_current_zip(self, callback: CallbackQuery) -> None:
        if callback.message is None:
            return
        log_path = self.logs_dir / "all.log"
        if not log_path.exists():
            await callback.message.answer("⚠️ Файл logs/all.log не найден.")
            return
        zip_path = self.logs_dir / "current_all_log.zip"
        if self.create_zip([log_path], zip_path):
            await self.send_document_with_retry(
                callback,
                zip_path,
                filename=zip_path.name,
                caption=f"📦 <b>Текущий лог в ZIP</b> (<code>{zip_path.stat().st_size / 1024.0:.1f} KB</code>)",
            )

    async def send_all_archives(self, callback: CallbackQuery) -> None:
        if callback.message is None:
            return
        log_files = [Path(p) for p in sorted(glob.glob(str(self.logs_dir / "all.log*")))]
        if not log_files:
            await callback.message.answer("⚠️ Файлы logs/all.log* не найдены.")
            return
        zip_path = self.logs_dir / "all_rotations_history.zip"
        if self.create_zip(log_files, zip_path):
            await self.send_document_with_retry(
                callback,
                zip_path,
                filename=zip_path.name,
                caption=f"📚 <b>Все ротации логов</b> ({len(log_files)} файлов)",
            )

    async def send_runtime_backup(self, callback: CallbackQuery) -> None:
        if callback.message is None:
            return
        if self.backup_exporter is None:
            await callback.message.answer("⚠️ BackupExportPort не подключён.")
            return
        backup_file = self.backup_exporter.export_backup()
        kb_sz = backup_file.stat().st_size / 1024.0
        await self.send_document_with_retry(
            callback,
            backup_file,
            filename=backup_file.name,
            caption=f"💾 <b>Runtime Backup (.json)</b>\n<code>{backup_file.name}</code> ({kb_sz:.1f} KB)",
        )
