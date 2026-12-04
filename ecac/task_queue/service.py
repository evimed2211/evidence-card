from __future__ import annotations

import asyncio
from pathlib import Path
import re
import shutil
import stat
from typing import Protocol

from bson import ObjectId

from ecac.errors import EcacError
from ecac.task_queue.async_adapter import AsyncMongoTaskStoreAdapter
from ecac.task_queue.file_locator import (
    InvalidMarkdownSourceTitleError,
    MarkdownFileLocator,
    MarkdownFileNotFoundError,
)
from ecac.task_queue.heartbeat import (
    LeaseHeartbeat,
    LeaseRenewalFailed,
)
from ecac.task_queue.models import (
    MongoTaskClaim,
    StrategyRef,
    TaskError,
    ValidationOutcome,
)
from ecac.task_queue.mongo_store import (
    MAX_AUTOMATIC_RETRIES,
    ClaimFenceLost,
)
from ecac.task_queue.v2_process_runner import V2ExecutionError
_FIXED_PLATFORMS = (
    "xiaohongshu",
    "wechat",
    "zhihu",
    "baijiahao",
    "zsxq",
    "toutiao",
)
_PATH_TYPE = type(Path())

# Stage 6:V2 whole-pipeline 的固定兼容 StrategyRef(冻结方案二十二节)。
# 不承担路由功能,只为保持现有 Mongo Schema 的 StrategyRef 合同完整。
_V2_STRATEGY_ID = "ecac_v2_full_pipeline"
_V2_STRATEGY_VERSION = "stage5c"


def _v2StrategyRefs() -> dict[str, StrategyRef]:
    return {
        platform: StrategyRef(
            strategy_id=_V2_STRATEGY_ID,
            version=_V2_STRATEGY_VERSION,
        )
        for platform in _FIXED_PLATFORMS
    }


class _V2WholePipelineRunner(Protocol):
    async def run(
        self,
        request_id: str,
        payload: dict[str, object],
        *,
        alive_check: object | None = None,
        on_progress: object | None = None,
    ) -> dict[str, object]: ...


def _displayCardTitle(title: str) -> str:
    """去掉 markdown_name 末尾的 __{card_id} 后缀，展示给前端更自然。"""
    return re.sub(r"__\d+$", "", title or "").strip() or (title or "")


def _resolveTraceTaskId(claim: MongoTaskClaim) -> str | None:
    """解析 M4 轨迹日志归属的 task_id（方向任务优先读旁路索引中的执行单元 ID）。"""
    try:
        from services.mongodb import evidence_conversion_index_collection

        if evidence_conversion_index_collection is not None:
            idx_doc = evidence_conversion_index_collection.find_one(
                {"markdown_name": claim.title},
                {"trace_task_id": 1},
            )
            if idx_doc and idx_doc.get("trace_task_id"):
                return str(idx_doc["trace_task_id"]).strip()
    except Exception:
        pass
    return (claim.task_id or "").strip() or None


def _emitConversionTrace(trace_task_id: str | None, message: str) -> None:
    """向 evidence_log 追加 M4 风格转换轨迹（不传 status，绝不覆盖任务外层状态）。"""
    if not trace_task_id or not message:
        return
    try:
        from services.trace_logger import SYSTEM_CONVERSION, log_trace

        log_trace(trace_task_id, SYSTEM_CONVERSION, message)
    except Exception:
        pass


class _V2Workspace:
    """一次 claim 的短命 scratch(冻结方案六/七节)。"""

    __slots__ = ("candidate", "root", "work")

    def __init__(self, root: Path, work: Path, candidate: Path) -> None:
        self.root = root
        self.work = work
        self.candidate = candidate


def _v2TaskError(error: V2ExecutionError) -> TaskError:
    return TaskError(
        stage="composition",
        code=error.error_code,
        message=error.message,
    )


# candidate/release 结构合同(与 ecac_v2/release.py 的 assemble 输出对应;
# 目录名用 V2 release 平台名,与 Mongo 平台名集合不同:无 xiaohongshu,另有 xhs)。
_V2_RELEASE_ARTICLE_PLATFORMS = (
    "baijiahao",
    "toutiao",
    "wechat",
    "zhihu",
    "zsxq",
)
_V2_RELEASE_REQUIRED_FILES = tuple(
    f"{platform}/{name}"
    for platform in _V2_RELEASE_ARTICLE_PLATFORMS
    for name in ("article.md", "cover.png")
) + (
    "xhs/caption.txt",
    "xhs/tags.txt",
)


def _requireV2RegularFile(path: Path, label: str) -> None:
    """lstat 级验证:普通文件、非链接(目录伪装与 symlink 一律拒绝)。"""
    try:
        metadata = path.lstat()
    except OSError as error:
        raise EcacError(
            "platform_package_invalid",
            f"candidate release is incomplete: missing {label}",
        ) from error
    if _isLinkLike(path) or not stat.S_ISREG(metadata.st_mode):
        raise EcacError(
            "platform_package_invalid",
            f"candidate release entry is not a regular file: {label}",
        )


def _verifyV2CandidateRelease(
    candidate_root: Path,
    title: str,
) -> Path:
    """只读 candidate 结构验证(冻结方案八节"candidate 完整存在")。

    防止 child 协议错导致不完整目录被发布为正式 release 并被置为
    success。验证链自上而下逐级非链接:candidate 根必须是 claim
    workspace 的直接子目录且非链接(否则 junction 可让本 claim 发布
    其它 claim 甚至外部目录的内容);<title> 必须是 candidate 根的
    非链接直接子目录;平台目录与 xhs/ 必须是 <title> 的非链接直接
    子目录;页图数量依任务而变,只要求至少一页且每页都是普通文件。
    安全目录检查的 ValueError 统一转为 platform_package_invalid。
    返回已验证的 <title> 目录(resolved 路径)。
    """
    try:
        resolved_candidate = _requireSafeDirectory(candidate_root)
        candidate_directory = _requireSafeDirectory(
            candidate_root / title,
            parent=resolved_candidate,
        )
        for name in (*_V2_RELEASE_ARTICLE_PLATFORMS, "xhs"):
            _requireSafeDirectory(
                candidate_directory / name,
                parent=candidate_directory,
            )
    except (OSError, ValueError) as error:
        raise EcacError(
            "platform_package_invalid",
            "candidate release directory structure is unsafe",
        ) from error
    for relative in _V2_RELEASE_REQUIRED_FILES:
        _requireV2RegularFile(
            candidate_directory / relative, relative
        )
    xhs_directory = candidate_directory / "xhs"
    pages = sorted(xhs_directory.glob("page_*.png"))
    if not pages:
        raise EcacError(
            "platform_package_invalid",
            "candidate release is incomplete: no xhs pages",
        )
    for page in pages:
        # 目录伪装成 page_*.png 也必须拒绝
        _requireV2RegularFile(page, f"xhs/{page.name}")
    return candidate_directory


class _ClaimExecutionFailure(Exception):
    def __init__(
        self,
        *,
        error: TaskError,
        validation_outcome: ValidationOutcome | None,
    ) -> None:
        if type(error) is not TaskError:
            raise TypeError("error must be TaskError")
        if validation_outcome is not None and (
            type(validation_outcome) is not str
            or validation_outcome not in {"passed", "failed"}
        ):
            raise ValueError("validation_outcome is invalid")
        self.error = error
        self.validation_outcome = validation_outcome
        super().__init__(error.code)


def _stopHeartbeatAndAssertAlive(
    heartbeat: LeaseHeartbeat,
) -> None:
    heartbeat.stopAndJoin()
    heartbeat.assertAlive()


def _publishingTaskError(error: EcacError) -> TaskError | None:
    if error.code in {
        "platform_package_invalid",
        "platform_package_inspection_failed",
    }:
        return _platformPackageTaskError(error)
    if error.code == "publish_stage_failed":
        return TaskError(
            stage="staging",
            code="temporary_filesystem_error",
            message="Platform package staging failed",
        )
    if error.code == "publish_input_invalid":
        return TaskError(
            stage="staging",
            code="publish_input_invalid",
            message="Platform package staging input is invalid",
        )
    return None


def _pipelineTaskError(error: BaseException) -> TaskError:
    if isinstance(error, EcacError):
        if error.code.startswith("composer_"):
            return TaskError(
                stage="composition",
                code=error.code,
                message="Content composition failed",
            )
        if error.code in {
            "render_timeout",
            "render_runtime_unavailable",
            "render_failed",
            "render_output_invalid",
            "render_input_integrity_mismatch",
        }:
            return TaskError(
                stage="rendering",
                code=error.code,
                message="Platform rendering failed",
            )
        if error.code in {
            "template_asset_invalid",
            "template_decision_manifest_mismatch",
        }:
            return TaskError(
                stage="layout",
                code=error.code,
                message="Content layout conversion failed",
            )
        if error.code in {
            "definition_integrity_invalid",
            "persisted_profile_definition_unavailable",
            "default_strategy_unavailable",
            "invalid_generation_targets",
            "source_pack_integrity_error",
            "unsupported_explicit_visual_template_override",
            "v1_template_cardinality_invalid",
        }:
            return TaskError(
                stage="planning",
                code=error.code,
                message="Conversion planning failed",
            )
        return TaskError(
            stage="composition",
            code=error.code,
            message="Conversion pipeline execution failed",
        )
    return TaskError(
        stage="composition",
        code="pipeline_execution_failed",
        message="Conversion pipeline execution failed",
    )


def _planningTaskError(error: BaseException) -> TaskError:
    code = error.code if isinstance(error, EcacError) else "planning_failed"
    return TaskError(
        stage="planning",
        code=code,
        message="Conversion planning failed",
    )


def _platformPackageTaskError(error: BaseException) -> TaskError:
    code = (
        error.code
        if isinstance(error, EcacError)
        and error.code
        in {
            "platform_package_invalid",
            "platform_package_inspection_failed",
        }
        else "platform_package_inspection_failed"
    )
    message = (
        "Platform package validation failed"
        if code == "platform_package_invalid"
        else "Platform package inspection failed"
    )
    return TaskError(
        stage="publishing",
        code=code,
        message=message,
    )


def _isControlError(error: BaseException) -> bool:
    return isinstance(error, (ClaimFenceLost, LeaseRenewalFailed)) or (
        isinstance(error, EcacError)
        and error.code == "mongo_write_outcome_unknown"
    )


def _isJunction(path: Path) -> bool:
    method = getattr(path, "is_junction", None)
    return bool(method()) if callable(method) else False


def _isReparsePoint(path: Path) -> bool:
    try:
        attributes = getattr(path.lstat(), "st_file_attributes", 0)
    except OSError:
        return False
    reparse_flag = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    return bool(reparse_flag and attributes & reparse_flag)


def _isLinkLike(path: Path) -> bool:
    return path.is_symlink() or _isJunction(path) or _isReparsePoint(path)


def _requireSafeDirectory(
    path: Path,
    *,
    parent: Path | None = None,
) -> Path:
    if type(path) is not _PATH_TYPE:
        raise TypeError("directory must be Path")
    metadata = path.lstat()
    if _isLinkLike(path) or not stat.S_ISDIR(metadata.st_mode):
        raise ValueError("directory must be safe and non-linking")
    resolved = path.resolve(strict=True)
    if not resolved.is_dir() or _isLinkLike(resolved):
        raise ValueError("directory must be safe and non-linking")
    if parent is not None and resolved.parent != parent:
        raise ValueError("directory must be a direct child")
    return resolved


def _safeChildDirectory(parent: Path, name: str) -> Path:
    child = parent / name
    try:
        child.mkdir()
    except FileExistsError:
        pass
    return _requireSafeDirectory(child, parent=parent)


def _requireSafeReleaseTitle(title: str) -> None:
    if (
        type(title) is not str
        or title in {"", ".", ".."}
        or "/" in title
        or "\\" in title
        or ":" in title
        or "\x00" in title
    ):
        raise ValueError("title is not a safe release directory name")


def _platformDirectoryExists(platform_directory: Path) -> bool:
    try:
        platform_directory.lstat()
        return True
    except FileNotFoundError:
        return False
    except OSError as error:
        raise EcacError(
            "platform_package_inspection_failed",
            "Platform package inspection failed",
        ) from error


def _isSafePlatformDirectory(
    release_directory: Path,
    platform_directory: Path,
) -> bool:
    try:
        resolved_release = _requireSafeDirectory(release_directory)
        resolved_platform = _requireSafeDirectory(
            platform_directory,
            parent=resolved_release,
        )
        pending = [resolved_platform]
        while pending:
            current = pending.pop()
            for entry in current.iterdir():
                metadata = entry.lstat()
                if _isLinkLike(entry):
                    return False
                if stat.S_ISDIR(metadata.st_mode):
                    pending.append(entry)
                elif not stat.S_ISREG(metadata.st_mode):
                    return False
        return True
    except (OSError, RuntimeError, TypeError, ValueError):
        return False


def _deleteSafePlatformDirectory(
    release_directory: Path,
    platform_directory: Path,
) -> bool:
    if not _isSafePlatformDirectory(
        release_directory,
        platform_directory,
    ):
        return False
    try:
        shutil.rmtree(platform_directory)
        return not _platformDirectoryExists(platform_directory)
    except (EcacError, OSError, RuntimeError):
        return False


def _strategyRefsFromClaim(
    claim: MongoTaskClaim,
) -> dict[str, StrategyRef] | None:
    if set(claim.platforms) != set(_FIXED_PLATFORMS):
        raise _ClaimExecutionFailure(
            error=TaskError(
                stage="planning",
                code="invalid_task_contract",
                message="Task StrategyRefs are invalid",
            ),
            validation_outcome=None,
        )
    refs = {
        platform: claim.platforms[platform].strategy_ref
        for platform in _FIXED_PLATFORMS
    }
    empty_count = sum(ref is None for ref in refs.values())
    if empty_count == len(_FIXED_PLATFORMS):
        return None
    if empty_count != 0:
        raise _ClaimExecutionFailure(
            error=TaskError(
                stage="planning",
                code="invalid_task_contract",
                message="Task StrategyRefs are invalid",
            ),
            validation_outcome=None,
        )
    parsed: dict[str, StrategyRef] = {}
    for platform in _FIXED_PLATFORMS:
        ref = refs[platform]
        if (
            type(ref) is not StrategyRef
            or ref.strategy_id == ""
            or ref.version == ""
        ):
            raise _ClaimExecutionFailure(
                error=TaskError(
                    stage="planning",
                    code="invalid_task_contract",
                    message="Task StrategyRefs are invalid",
                ),
                validation_outcome=None,
            )
        parsed[platform] = ref
    return parsed


async def _writeFailureTerminal(
    *,
    store: AsyncMongoTaskStoreAdapter,
    heartbeat: LeaseHeartbeat,
    claim: MongoTaskClaim,
    failure: _ClaimExecutionFailure,
) -> None:
    _stopHeartbeatAndAssertAlive(heartbeat)
    await store.markFailed(
        claim,
        error=failure.error,
        validation_outcome=failure.validation_outcome,
    )


class ConversionTaskService:
    def __init__(
        self,
        *,
        store: AsyncMongoTaskStoreAdapter,
        file_locator: MarkdownFileLocator,
        convert_result_root: Path,
        v2_runner: _V2WholePipelineRunner,
    ) -> None:
        if not callable(getattr(v2_runner, "run", None)):
            raise TypeError("v2_runner must provide a run coroutine")
        if type(convert_result_root) is not _PATH_TYPE:
            raise TypeError("convert_result_root must be Path")
        self._store = store
        self._file_locator = file_locator
        self._convert_result_root = convert_result_root
        self._v2_runner = v2_runner

    async def executeClaim(
        self,
        claim: MongoTaskClaim,
        heartbeat: LeaseHeartbeat,
    ) -> None:
        await self._executeV2Claim(claim, heartbeat)

    def _createV2Workspace(self, claim: MongoTaskClaim) -> _V2Workspace:
        runtime_work = self._convert_result_root / "runtime_work"
        runtime_work.mkdir(parents=True, exist_ok=True)
        if _isLinkLike(runtime_work):
            # runtime_work 本身被替换为链接:后续所有路径都会
            # 穿透到目标位置,拒绝执行
            raise EcacError(
                "temporary_filesystem_error",
                "runtime_work is a link",
            )
        resolved_root = self._convert_result_root.resolve(strict=True)
        resolved_runtime_work = runtime_work.resolve(strict=True)
        try:
            resolved_runtime_work.relative_to(resolved_root)
        except ValueError:
            raise EcacError(
                "temporary_filesystem_error",
                "runtime_work escaped convert_result_root",
            ) from None
        # object_id 目录:已存在时必须是非链接直接子目录——植入
        # junction/symlink 会让 rmtree 删除其它 claim 甚至 root 外部
        # 内容,一律拒绝;不存在时全新创建。
        object_path = resolved_runtime_work / str(claim.object_id)
        if object_path.exists() or object_path.is_symlink():
            object_directory = _requireSafeDirectory(
                object_path,
                parent=resolved_runtime_work,
            )
        else:
            object_directory = object_path
            object_directory.mkdir()
        claim_directory = object_directory / f"claim-{claim.claim_version}"
        # 只管理本 claim 自己的目录:绝不删除其它 claim-*(否则恢复的
        # 旧 owner 会破坏新 owner 的 workspace)。跨 claim 残留由唯一
        # Runtime 启动时的统一清空处理(冻结方案二十节)。
        if claim_directory.exists() or claim_directory.is_symlink():
            # 本 claim 版本自己的残留(理论不可达,防御性重建);
            # 删除前同样验证它是本 object 目录的直接子目录
            _requireSafeDirectory(claim_directory, parent=object_directory)
            shutil.rmtree(claim_directory)
        work = claim_directory / "work"
        candidate = claim_directory / "candidate"
        work.mkdir(parents=True)
        candidate.mkdir(parents=True)
        return _V2Workspace(claim_directory, work, candidate)

    def _deleteV2Workspace(self, workspace: _V2Workspace) -> None:
        shutil.rmtree(workspace.root, ignore_errors=True)
        # 顺手移除空的 object_id 外壳目录(rmdir 仅在目录为空时生效)
        try:
            workspace.root.parent.rmdir()
        except OSError:
            pass

    async def _publishV2Release(
        self,
        claim: MongoTaskClaim,
        heartbeat: LeaseHeartbeat,
        workspace: _V2Workspace,
    ) -> None:
        """冻结方案八节发布顺序:完整文件先于平台 success。

        这样即使发布后、markSuccess 前崩溃,recover 把"六平台 success +
        lease 过期"自动置 success 时,release 目录已完整存在。
        """
        _requireSafeReleaseTitle(claim.title)
        # workspace 链自上而下验证:root 非链接 → candidate 是 root 的
        # 非链接直接子目录 → <title> 是 candidate 根的直接子目录且
        # 内部结构完整。candidate 根被替换为 junction 时会发布其它
        # claim/外部目录的内容,必须拒绝。
        try:
            resolved_workspace_root = _requireSafeDirectory(workspace.root)
            _requireSafeDirectory(
                workspace.candidate,
                parent=resolved_workspace_root,
            )
        except (OSError, ValueError) as error:
            raise EcacError(
                "platform_package_invalid",
                "claim workspace structure is unsafe",
            ) from error
        candidate_directory = _verifyV2CandidateRelease(
            workspace.candidate,
            claim.title,
        )
        heartbeat.assertAlive()
        # 实时 Mongo ownership 复核:heartbeat 缓存可能滞后于 lease 过期
        # 或接管(冻结方案八节"再次验证 Mongo ownership")。
        # fence 丢失在此抛出,旧 release 尚未被删除。
        await self._store.assertActiveFence(claim)
        resolved_root = self._convert_result_root.resolve(strict=True)
        releases_directory = _safeChildDirectory(resolved_root, "releases")
        target = releases_directory / claim.title
        if target.exists() or target.is_symlink():
            # 旧 release 是上一次完整成功产物,新 candidate 完整后才替换
            shutil.rmtree(target)
        # 同文件系统 rename:candidate/<title> → releases/<title>
        candidate_directory.rename(target)

    async def _executeV2Claim(
        self,
        claim: MongoTaskClaim,
        heartbeat: LeaseHeartbeat,
    ) -> None:
        assert self._v2_runner is not None
        display_title = _displayCardTitle(claim.title)
        trace_task_id = _resolveTraceTaskId(claim)
        try:
            markdown_path = self._file_locator.locate(claim.title)
        except MarkdownFileNotFoundError:
            _emitConversionTrace(
                trace_task_id,
                f"「{display_title}」未找到卡片源文件，无法进行风格转换",
            )
            await _writeFailureTerminal(
                store=self._store,
                heartbeat=heartbeat,
                claim=claim,
                failure=_ClaimExecutionFailure(
                    error=TaskError(
                        stage="source_loading",
                        code="source_markdown_not_found",
                        message="Markdown file not found for Mongo title",
                    ),
                    validation_outcome=None,
                ),
            )
            return
        except InvalidMarkdownSourceTitleError:
            _emitConversionTrace(
                trace_task_id,
                f"「{display_title}」源文件名异常，无法进行风格转换",
            )
            await _writeFailureTerminal(
                store=self._store,
                heartbeat=heartbeat,
                claim=claim,
                failure=_ClaimExecutionFailure(
                    error=TaskError(
                        stage="source_loading",
                        code="invalid_title",
                        message="Mongo title is not a valid Markdown source name",
                    ),
                    validation_outcome=None,
                ),
            )
            return

        _emitConversionTrace(
            trace_task_id,
            f"开始为「{display_title}」生成六平台内容（公众号/知乎/百家号/头条/知识星球/小红书）",
        )

        # StrategyRef 合同(冻结方案二十二节):全新任务写固定 V2 引用,
        # 从 V1 延续(claim 已带完整 refs)则不覆盖。
        try:
            strategy_refs = _strategyRefsFromClaim(claim)
            if strategy_refs is None:
                await self._store.setStrategyRefs(
                    claim,
                    strategy_refs=_v2StrategyRefs(),
                )
        except asyncio.CancelledError:
            raise
        except (ClaimFenceLost, LeaseRenewalFailed):
            raise
        except _ClaimExecutionFailure as failure:
            await _writeFailureTerminal(
                store=self._store,
                heartbeat=heartbeat,
                claim=claim,
                failure=failure,
            )
            return

        try:
            workspace = self._createV2Workspace(claim)
        except asyncio.CancelledError:
            raise
        except (ClaimFenceLost, LeaseRenewalFailed):
            raise
        except EcacError as error:
            if _isControlError(error):
                raise
            # workspace 创建失败同样是本 claim 的失败(P1 修复:
            # 不允许绕过 V2 error mapping 只留 lease/recover);
            # stage 固定 staging,不走 _pipelineTaskError 的
            # composition 默认分支
            await self._recordV2ExecutionFailure(
                claim,
                heartbeat,
                TaskError(
                    stage="staging",
                    code=error.code,
                    message=str(error),
                ),
            )
            return
        except (OSError, ValueError) as error:
            # OSError:mkdir/rmtree 文件系统错误;
            # ValueError:workspace 祖先链安全检查失败(junction/symlink)
            await self._recordV2ExecutionFailure(
                claim,
                heartbeat,
                TaskError(
                    stage="staging",
                    code="temporary_filesystem_error",
                    message=f"Workspace creation failed: {error}",
                ),
            )
            return

        try:
            await self._v2_runner.run(
                request_id=f"{claim.object_id}:{claim.claim_version}",
                payload={
                    "title": claim.title,
                    "markdown_path": str(markdown_path),
                    "work_dir": str(workspace.work),
                    "release_base": str(workspace.candidate),
                    # 【任务路由】把认领到的 Mongo task_id 传给 V2 child 进程，
                    # 供 transport 层按 ecac/task_routing/table.json 决定是否追加
                    # 任务专属提示词；未命中路由表时该值仅用于台账留痕，
                    # 不影响任何提示词（与无路由层 bit-identical）。
                    "task_id": claim.task_id,
                    # 【任务路由】台账持久路径：放在 convert_result_root/route_ledgers/
                    # （claim workspace 之外）——workspace 在任务结束（成功或失败）后
                    # 会被整体删除，台账必须比 claim 活得久；按 object_id+claim_version
                    # 命名，一行一条 JSON 决策记录。
                    "route_ledger_path": str(
                        self._convert_result_root
                        / "route_ledgers"
                        / f"{claim.object_id}-{claim.claim_version}.jsonl"
                    ),
                },
                alive_check=heartbeat.assertAlive,
                on_progress=lambda msg: _emitConversionTrace(trace_task_id, msg),
            )
        except asyncio.CancelledError:
            self._deleteV2Workspace(workspace)
            raise
        except (ClaimFenceLost, LeaseRenewalFailed):
            # runner 已强杀 child 并重建 idle child;本 claim 已不拥有任务,
            # 不写任何终态,由 recover 接管(冻结方案十七节)
            self._deleteV2Workspace(workspace)
            raise
        except V2ExecutionError as error:
            self._deleteV2Workspace(workspace)
            await self._recordV2ExecutionFailure(
                claim,
                heartbeat,
                _v2TaskError(error),
            )
            return

        _emitConversionTrace(
            trace_task_id,
            f"「{display_title}」六平台内容已生成，正在校验并发布...",
        )
        try:
            await self._publishV2Release(claim, heartbeat, workspace)
            for platform in _FIXED_PLATFORMS:
                if claim.platforms[platform].status != "success":
                    await self._store.markPlatformSuccess(
                        claim,
                        platform=platform,
                    )
        except asyncio.CancelledError:
            self._deleteV2Workspace(workspace)
            raise
        except (ClaimFenceLost, LeaseRenewalFailed):
            self._deleteV2Workspace(workspace)
            raise
        except EcacError as error:
            if _isControlError(error):
                self._deleteV2Workspace(workspace)
                raise
            self._deleteV2Workspace(workspace)
            # 发布/验证类错误优先走 publishing 映射(与 V1 语义一致)
            task_error = (
                _publishingTaskError(error)
                if isinstance(error, EcacError)
                else None
            )
            if task_error is None:
                task_error = _pipelineTaskError(error)
            await self._recordV2ExecutionFailure(
                claim,
                heartbeat,
                task_error,
            )
            return
        except ValueError as error:
            # 发布路径上的安全目录检查失败(_requireSafeReleaseTitle /
            # _safeChildDirectory):按 staging 文件系统错误进入 retry
            self._deleteV2Workspace(workspace)
            await self._recordV2ExecutionFailure(
                claim,
                heartbeat,
                TaskError(
                    stage="staging",
                    code="temporary_filesystem_error",
                    message=f"Release publication path is unsafe: {error}",
                ),
            )
            return
        except OSError as error:
            self._deleteV2Workspace(workspace)
            await self._recordV2ExecutionFailure(
                claim,
                heartbeat,
                TaskError(
                    stage="staging",
                    code="temporary_filesystem_error",
                    message=f"Release promotion failed: {error}",
                ),
            )
            return

        _stopHeartbeatAndAssertAlive(heartbeat)
        await self._store.markSuccess(
            claim,
            release_dir=f"releases/{claim.title}",
        )
        self._deleteV2Workspace(workspace)
        _emitConversionTrace(
            trace_task_id,
            f"「{display_title}」六平台内容已全部生成并发布",
        )

    async def _recordV2ExecutionFailure(
        self,
        claim: MongoTaskClaim,
        heartbeat: LeaseHeartbeat,
        error: TaskError,
    ) -> None:
        """冻结方案九节:普通失败 → 未 success 平台统一 markFailed → retry/failed。"""
        _stopHeartbeatAndAssertAlive(heartbeat)
        display_title = _displayCardTitle(claim.title)
        trace_task_id = _resolveTraceTaskId(claim)
        for platform in _FIXED_PLATFORMS:
            if claim.platforms[platform].status != "success":
                await self._store.markPlatformFailed(
                    claim,
                    platform=platform,
                    error=error,
                )
        if claim.retry_count < MAX_AUTOMATIC_RETRIES:
            await self._store.markRetry(claim)
            _emitConversionTrace(
                trace_task_id,
                f"「{display_title}」风格转换遇到波动，将自动重试（第 {claim.retry_count + 1} 次）",
            )
            return
        await self._store.markFailed(
            claim,
            error=error,
            validation_outcome=None,
        )
        _emitConversionTrace(
            trace_task_id,
            f"「{display_title}」风格转换失败（{error.code}）",
        )

    async def retryFailed(
        self,
        object_id: ObjectId,
    ) -> bool:
        if type(object_id) is not ObjectId:
            raise TypeError("object_id must be ObjectId")
        return await self._store.retryFailed(object_id)
