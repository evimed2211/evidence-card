from __future__ import annotations

import logging
import os
import stat
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo


@dataclass(frozen=True, slots=True)
class StyleConversionSettings:
    enabled: bool
    markdown_root: Path
    convert_result_root: Path
    poll_interval_seconds: float
    lease_seconds: int
    heartbeat_interval_seconds: float
    recovery_interval_seconds: float
    mongo_wtimeout_ms: int
    shutdown_timeout_seconds: float
    status_start_time: datetime
    timezone: ZoneInfo
    # Stage 6:单次 run_full_pipeline 的执行上限(冻结方案十节)。
    # 与 lease 相互独立:lease 是任务所有权,这是执行时长。
    v2_execution_timeout_seconds: float = 600.0


@dataclass(slots=True)
class EcacRuntime:
    worker: EcacWorker
    status_service: StyleConversionStatusService
    # Stage 6:长期 V2 execution process 的 supervisor;scheduler
    # shutdown 时必须 close 它(冻结方案十八节)。
    v2_runner: PersistentV2ProcessRunner | None = None


from ecac.task_queue.async_adapter import AsyncMongoTaskStoreAdapter
from ecac.task_queue.file_locator import MarkdownFileLocator
from ecac.task_queue.heartbeat import LeaseHeartbeat
from ecac.task_queue.models import MongoTaskClaim
from ecac.task_queue.mongo_store import MongoTaskStore
from ecac.task_queue.service import ConversionTaskService
from ecac.task_queue.v2_process_runner import PersistentV2ProcessRunner
from ecac.task_queue.status_service import StyleConversionStatusService
from ecac.task_queue.worker import EcacWorker
from ecac.v2_child_entry import buildV2ExecutionTask


_PATH_TYPE = type(Path())

_logger = logging.getLogger("ecac.runtime")


def _isJunction(path: Path) -> bool:
    checker = getattr(os.path, "isjunction", None)
    return bool(checker(path)) if checker is not None else False


def _isReparsePoint(path: Path) -> bool:
    try:
        attributes = path.lstat().st_file_attributes
    except AttributeError:
        return False
    except OSError:
        return False
    return bool(
        attributes
        & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    )


def _isLinkLike(path: Path) -> bool:
    return path.is_symlink() or _isJunction(path) or _isReparsePoint(path)


def _requireSafeDirectory(
    path: Path,
    *,
    label: str,
    create: bool = False,
) -> Path:
    """
    校验目录安全可用；create=True 时目录不存在就自动补建。

    为什么要自动建：
      markdown_root / convert_result_root 是服务自己产出文件的目录
      （如 outputs、outputs/conversion），换机器部署、清过 outputs、
      或改了 STYLE_CONVERSION_RESULT_ROOT 之后目录都可能不存在，
      原来会在启动期直接抛
        ValueError: convert_result_root must be an existing safe directory
      导致 M4 style_conversion 模块起不来，只能人工 mkdir。
      这类「本来就该由程序创建」的输出目录没有理由要求人工预建。

    安全约束不变：
      1. 建之前先做 link-like 检查，不会顺着符号链接/junction 建到别处；
      2. 建完仍走 resolve(strict=True) + is_dir + 再次 link-like 检查。
    """
    if type(path) is not _PATH_TYPE:
        raise TypeError(f"{label} must be Path")
    try:
        if _isLinkLike(path):
            raise ValueError(f"{label} must not be a link-like path")
        if create and not path.exists():
            # 自动建目录会把「路径配错」从启动报错变成静默建出一个空目录，
            # 比报错难查得多（M4 扫不到任何 markdown，看起来像没干活）。
            # 所以这里必须打日志，把解析后的绝对路径亮出来让人核对。
            # 典型配错：STYLE_CONVERSION_RESULT_ROOT 写成 "evidence_card/outputs"
            # （相对路径是相对项目根目录，会多套一层项目名），
            # 或写成 "/evidence_card/outputs"（开头的 / 让它变成文件系统根目录）。
            try:
                path.mkdir(parents=True, exist_ok=True)
                _logger.warning(
                    "[ecac] %s 目录不存在，已自动创建: %s —— "
                    "如果这个路径不是你预期的，检查 .env 里对应的配置",
                    label, path,
                )
            except OSError as error:
                # 单独兜一层，报错里带上真实路径和原因，
                # 免得又变成一句看不出问题在哪的 "must be an existing safe directory"
                raise ValueError(
                    f"{label} 目录不存在且自动创建失败: {path} ({error})"
                ) from error
        resolved = path.resolve(strict=True)
        if not resolved.is_dir() or _isLinkLike(resolved):
            raise ValueError(f"{label} must be a safe directory")
    except (OSError, RuntimeError) as error:
        raise ValueError(
            f"{label} must be an existing safe directory: {path}"
        ) from error
    return resolved


def buildRuntime(
    *,
    collection: object,
    markdown_root: Path,
    convert_result_root: Path,
    settings: StyleConversionSettings,
) -> EcacRuntime:
    if type(settings) is not StyleConversionSettings:
        raise TypeError("settings must be StyleConversionSettings")
    # 这四个都是服务自己的产出目录，缺失时自动创建，不再要求人工预建
    resolved_markdown_root = _requireSafeDirectory(
        markdown_root,
        label="markdown_root",
        create=True,
    )
    resolved_result_root = _requireSafeDirectory(
        convert_result_root,
        label="convert_result_root",
        create=True,
    )
    settings_markdown_root = _requireSafeDirectory(
        settings.markdown_root,
        label="settings.markdown_root",
        create=True,
    )
    settings_result_root = _requireSafeDirectory(
        settings.convert_result_root,
        label="settings.convert_result_root",
        create=True,
    )
    _logger.info(
        "[ecac] M4 目录就绪: markdown_root=%s, convert_result_root=%s",
        resolved_markdown_root, resolved_result_root,
    )

    if resolved_markdown_root != settings_markdown_root:
        raise ValueError(
            "markdown_root must match settings.markdown_root"
        )
    if resolved_result_root != settings_result_root:
        raise ValueError(
            "convert_result_root must match settings.convert_result_root"
        )

    sync_store = MongoTaskStore(
        collection,
        wtimeout_ms=settings.mongo_wtimeout_ms,
    )
    async_store = AsyncMongoTaskStoreAdapter(sync_store)
    file_locator = MarkdownFileLocator(resolved_markdown_root)
    status_service = StyleConversionStatusService(
        store=sync_store,
        status_start_time=settings.status_start_time,
        timezone=settings.timezone,
    )
    # Stage 6:active path 切到长期 V2 execution process(冻结方案一节)。
    v2_runner = PersistentV2ProcessRunner(
        build_task=buildV2ExecutionTask,
        execution_timeout_seconds=(
            settings.v2_execution_timeout_seconds
        ),
    )
    service = ConversionTaskService(
        store=async_store,
        file_locator=file_locator,
        convert_result_root=resolved_result_root,
        v2_runner=v2_runner,
    )

    def heartbeat_factory(
        claim: MongoTaskClaim,
    ) -> LeaseHeartbeat:
        return LeaseHeartbeat(
            store=sync_store,
            claim=claim,
            lease_seconds=settings.lease_seconds,
            interval_seconds=(
                settings.heartbeat_interval_seconds
            ),
            join_timeout_seconds=(
                settings.shutdown_timeout_seconds
            ),
        )

    worker = EcacWorker(
        store=async_store,
        service=service,
        heartbeat_factory=heartbeat_factory,
        poll_interval_seconds=settings.poll_interval_seconds,
        lease_seconds=settings.lease_seconds,
        recovery_interval_seconds=(
            settings.recovery_interval_seconds
        ),
    )
    return EcacRuntime(
        worker=worker,
        status_service=status_service,
        v2_runner=v2_runner,
    )
