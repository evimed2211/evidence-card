"""M4 V2 常驻子进程的极简入口模块。

独立成文件的原因：
  PersistentV2ProcessRunner 通过 multiprocessing spawn 启动子进程并反序列化本模块的
  buildV2ExecutionTask。此前该函数放在 ecac/runtime.py 中，子进程导入时会顺带拉起
  pymongo / bson / pydantic / ecac.task_queue.* 等仅父进程使用的队列和数据库模块。
  拆到本文件后，模块顶层只保留标准库 import，业务模块全部在子进程调用函数体时按需加载。
"""
from __future__ import annotations

from pathlib import Path


def buildV2ExecutionTask():
    """PersistentV2ProcessRunner 的 child 工厂(冻结方案五/八节)。

    本函数在 child 进程内执行:构建两个长期 DeepSeek transports
    (process-local Qwen limiter 随 ecac_v2 模块加载驻留),并返回
    run_full_pipeline 的 payload 适配器。ecac_v2 的 import 必须留在
    函数体内——工厂引用经 spawn pickle 到 child 后才加载,避免父
    进程 import 期拉起 Provider 配置。
    """
    import json
    import logging
    import re
    import threading
    import time

    from ecac.ecac_v2._strict_json import load_json_object
    from ecac.ecac_v2.deepseek import DeepSeekChatTransport
    from ecac.ecac_v2.full_pipeline import run_full_pipeline
    from ecac.ecac_v2.planner import PlannerResult, validate_planner_source_references
    from ecac.ecac_v2.source import prepare_source
    from ecac.ecac_v2.writer import WriterResult, _validate_writer_result
    from ecac.ecac_v2.xhs import (
        XhsArticleResult,
        XhsPaginationResult,
        _ARTICLE_MAX_COMPACT_CHARS,
        _compact_chars,
    )
    from ecac.ecac_v2.xhs_deepseek import XhsDeepSeekTransport
    from ecac.task_queue.v2_process_runner import emit_v2_progress
    from ecac.task_routing.routing import (
        RoutedJsonTransport,
        build_fingerprints,
        load_table,
    )

    # 【任务路由】告警日志对象须在此定义,避免回调触发 NameError;
    # watch 近失告警(如同产品新批次 task_id)与台账双路留痕。
    route_logger = logging.getLogger("ecac.task_routing")

    def on_route_decision(row: dict) -> None:
        if row["watch_alerts"]:
            route_logger.warning(
                "[任务路由] task_id=%r 近失告警: %s",
                row["task_id"], row["watch_alerts"],
            )

    platform_labels = {
        "wechat": "微信公众号",
        "zhihu": "知乎",
        "baijiahao": "百家号",
        "zsxq": "知识星球",
        "toutiao": "今日头条",
        "xhs": "小红书",
    }
    fingerprints = build_fingerprints()

    _MAX_NODE_VALIDATION_RETRIES = 2

    def _validate_node_output(
        identity: tuple[str, str | None] | None,
        raw_output: str,
        known_source_ids: set[str] | None,
    ) -> None:
        """在不修改冻结 ecac_v2 的前提下，前置复用同源校验，拦截模型偶发结构/引用漂移。"""
        obj = load_json_object(raw_output)
        if identity is None:
            return
        node, platform = identity
        if node == "planner":
            parsed = PlannerResult.model_validate(obj)
            if known_source_ids is not None:
                validate_planner_source_references(parsed, known_source_ids)
        elif node == "writer" and platform:
            parsed = WriterResult.model_validate(obj)
            if known_source_ids is not None:
                _validate_writer_result(
                    parsed,
                    platform=platform,
                    known_source_ids=known_source_ids,
                )
        elif node == "xhs_writer":
            parsed = XhsArticleResult.model_validate(obj)
            if not parsed.title.strip():
                raise ValueError("title must be nonempty")
            if not parsed.article.strip():
                raise ValueError("article must be nonempty")
            if _compact_chars(parsed.article) > _ARTICLE_MAX_COMPACT_CHARS:
                raise ValueError("article exceeds its validated compact length")
        elif node == "xhs_paginator":
            parsed = XhsPaginationResult.model_validate(obj)
            if len(parsed.pages) < 2:
                raise ValueError("pages must contain at least 2 items")
            for expected, page in enumerate(parsed.pages, start=1):
                if page.page != expected:
                    raise ValueError("pages must be numbered consecutively from 1")
                if not page.text.strip():
                    raise ValueError("pages[].text must be nonempty")
        elif node == "xhs_publish":
            if set(obj) != {"caption", "tags"}:
                raise ValueError("publish copy fields must be exactly caption and tags")
            caption = obj["caption"]
            tags = obj["tags"]
            if type(caption) is not str or not caption.strip():
                raise ValueError("caption must be a non-empty string")
            if type(tags) is not list or not tags:
                raise ValueError("tags must be a non-empty list")
            seen_tags: set[str] = set()
            for tag in tags:
                if type(tag) is not str or not tag.strip():
                    raise ValueError("tags items must be non-empty strings")
                norm = tag.strip()
                if "#" in norm:
                    raise ValueError("tags must not contain #")
                if norm in seen_tags:
                    raise ValueError("tags must not repeat after strip")
                seen_tags.add(norm)

    def _build_retry_hint(exc: Exception, known_source_ids: set[str] | None) -> str:
        msg = str(exc)
        if "unknown SourceBlock" in msg and known_source_ids:
            valid_ids = ", ".join(sorted(known_source_ids))
            return (
                f"\n\n【校验重试提示】上一次输出引用了不存在的 block_id（{msg}）。"
                f"所有 source_block_ids 必须严格从以下合法集合中选取：{valid_ids}，"
                "严禁虚构、省略前导零或修改任何 block_id。"
            )
        if "unbalanced CJK quotes" in msg:
            return (
                "\n\n【校验重试提示】上一次输出的正文包含未成对闭合的中文引号（“”或‘’），"
                "请逐段检查并确保每个左引号都有对应的右引号。"
            )
        if "compact length" in msg:
            return (
                f"\n\n【校验重试提示】上一次输出的正文去空白后超过 {_ARTICLE_MAX_COMPACT_CHARS} 字上限，"
                f"请精简篇幅，确保去空白字数严格不超过 {_ARTICLE_MAX_COMPACT_CHARS - 150} 字。"
            )
        return (
            f"\n\n【校验重试提示】上一次输出未通过严格 JSON/结构校验（{msg}）。"
            "请严格遵循全部字段约束与 JSON 语法重新输出完整合法的 JSON 对象。"
        )

    class _ProgressJsonTransport:
        """零侵入进度观察器：原样透传 complete()，前置节点校验重试并上报轻量进度。"""

        def __init__(
            self,
            inner,
            *,
            display_title: str,
            state: dict,
            lock: threading.Lock,
            known_source_ids: set[str] | None = None,
        ):
            self._inner = inner
            self._display_title = display_title
            self._state = state
            self._lock = lock
            self._known_source_ids = known_source_ids

        def complete(self, *, system_prompt: str, user_prompt: str) -> str:
            identity = fingerprints.get(system_prompt)
            node_desc = f"{identity[0]}/{identity[1] or 'all'}" if identity else "unknown"
            current_user_prompt = user_prompt
            result = ""
            validated = False
            # 前置严格校验（JSON / Schema / SourceBlock 引用 / 中文引号 / XHS 字数）：
            # 合法输出原样透传；仅当模型偶发抖动时单节点定向纠偏重试，避免整张卡 6 平台全部作废重跑。
            for retry_idx in range(_MAX_NODE_VALIDATION_RETRIES + 1):
                result = self._inner.complete(
                    system_prompt=system_prompt,
                    user_prompt=current_user_prompt,
                )
                try:
                    _validate_node_output(identity, result, self._known_source_ids)
                    validated = True
                    break
                except (json.JSONDecodeError, TypeError, ValueError) as exc:
                    if retry_idx >= _MAX_NODE_VALIDATION_RETRIES:
                        route_logger.warning(
                            "[M4] 「%s」节点 %s 连续 %d 次校验未通过（%s），交由冻结管线抛出",
                            self._display_title,
                            node_desc,
                            retry_idx + 1,
                            exc,
                        )
                        break
                    route_logger.warning(
                        "[M4] 「%s」节点 %s 输出校验未通过（%s），单节点定向重试（%d/%d）",
                        self._display_title,
                        node_desc,
                        exc,
                        retry_idx + 1,
                        _MAX_NODE_VALIDATION_RETRIES,
                    )
                    current_user_prompt = user_prompt + _build_retry_hint(exc, self._known_source_ids)
                    time.sleep(0.5)
            try:
                if validated and identity is not None:
                    node, platform = identity
                    msg = None
                    with self._lock:
                        if node == "planner":
                            if not self._state["planner_notified"]:
                                self._state["planner_notified"] = True
                                msg = f"「{self._display_title}」已完成文章结构规划，正在撰写各平台正文..."
                        elif node == "writer" and platform:
                            self._state["done_platforms"].add(platform)
                            done = len(self._state["done_platforms"])
                            label = platform_labels.get(platform, platform)
                            msg = f"「{self._display_title}」已完成【{label}】正文撰写，正在生成封面（{done}/6）"
                        elif node == "xhs_writer":
                            msg = f"「{self._display_title}」已完成【小红书】文案撰写，正在规划分页..."
                        elif node == "xhs_paginator":
                            msg = f"「{self._display_title}」已完成【小红书】分页规划，正在生成图文页..."
                        elif node == "xhs_publish":
                            self._state["done_platforms"].add("xhs")
                            done = len(self._state["done_platforms"])
                            msg = f"「{self._display_title}」已完成【小红书】图文生成与发布文案（{done}/6）"
                    if msg:
                        emit_v2_progress(msg)
            except Exception:
                pass
            return result

    article_transport = DeepSeekChatTransport()
    xhs_transport = XhsDeepSeekTransport()

    def task(payload: dict) -> dict:
        route_context = {
            "task_id": payload.get("task_id"),
            "table": load_table(),
            "ledger_path": payload.get("route_ledger_path"),
            "on_decision": on_route_decision,
        }
        raw_title = str(payload.get("title") or "")
        display_title = re.sub(r"__\d+$", "", raw_title).strip() or raw_title
        progress_state = {"planner_notified": False, "done_platforms": set()}
        progress_lock = threading.Lock()
        markdown_path = Path(payload["markdown_path"])
        try:
            prepared_for_ids = prepare_source(
                title=payload["title"],
                markdown_path=markdown_path,
            )
            known_source_ids: set[str] | None = {
                block.block_id for block in prepared_for_ids.source_blocks
            }
        except Exception:
            known_source_ids = None
        routed_article = RoutedJsonTransport(article_transport, **route_context)
        routed_xhs = RoutedJsonTransport(xhs_transport, **route_context)
        release_path = run_full_pipeline(
            markdown_path=markdown_path,
            title=payload["title"],
            article_transport=_ProgressJsonTransport(
                routed_article,
                display_title=display_title,
                state=progress_state,
                lock=progress_lock,
                known_source_ids=known_source_ids,
            ),
            xhs_transport=_ProgressJsonTransport(
                routed_xhs,
                display_title=display_title,
                state=progress_state,
                lock=progress_lock,
                known_source_ids=known_source_ids,
            ),
            work_dir=Path(payload["work_dir"]),
            release_base=Path(payload["release_base"]),
        )
        return {"release_path": str(release_path)}

    return task
