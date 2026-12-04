# -*- coding: utf-8 -*-
"""
generation_agent.py —— 生成 Agent（证据卡片生成 SOP 第三步：单卡生成与格式转换）

职责：
  1. 专区 ID 校验与分配；
  2. 生成卡片草稿并按实际 card_id 读取内容；
  3. 从 MySQL 读回卡片 JSON 数据；
  4. 将结构化 JSON 转成供质检使用的 Markdown；
  5. 将卡片数据与 Markdown 正文回传给 LangGraph 工作流供质检、记忆节点使用。
"""

import os
import re
import json
import logging
from typing import Optional, List, Dict, Any

from loggers import logger
from config import DEFAULT_TOPIC_ID, DEFAULT_TOPIC_NAME
from services.card_creator_service import CardGenerationFailure, generate_card_draft
from services.dao import CARD_PENDING_QUALITY, CardRepository

from services.trace_logger import log_trace, SYSTEM_CARD
from services.citation import format_citation


def build_markdown_name(title: str, card_id) -> str:
    """
    生成 M4（风格转换）使用的唯一文件名 stem（不含 .md 后缀）。

    M4 用 mongo 文档里的 title 直接定位 outputs/{title}.md，并以同名目录
    发布到 releases/{title}（新成品落地前会删除同名旧目录），因此同名卡片
    重新生成时必须靠 card_id 把文件名区分开，否则后一次会覆盖前一次的
    源文件与成品，M4 也无法区分两次生成的任务。

    落盘、投递 mongo、GEO 生成三处必须共用本函数，避免截断规则不一致
    导致 M4 报 source_markdown_not_found。
    """
    safe_title = re.sub(r'[\\/:*?"<>|]', '_', title or "").strip()[:40].strip()
    return f"{safe_title}__{card_id}"


def get_outputs_root() -> str:
    """项目根目录下的 outputs/ 绝对路径"""
    project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    return os.path.join(project_root, "outputs")


def build_card_output_dir(markdown_name: str, create: bool = True) -> str:
    """
    返回单张卡片的独占输出目录 outputs/{markdown_name}/。

    卡片正文、GEO 知识卡片、Word/JSON 产物统一放这里，避免 outputs 根目录
    被大量同前缀文件塞满。create=True 时顺带创建目录。
    """
    card_dir = os.path.join(get_outputs_root(), markdown_name)
    if create:
        os.makedirs(card_dir, exist_ok=True)
    return card_dir


def write_card_markdown(markdown_name: str, content: str) -> None:
    directory = build_card_output_dir(markdown_name)
    with open(os.path.join(directory, f"{markdown_name}.md"), "w", encoding="utf-8") as output:
        output.write(content)


class GenerationAgent:
    """
    生成 Agent：生成卡片草稿并渲染 Markdown。
    """

    def generate_card(
        self,
        title: str,
        materials_list: list = None,
        task_id: str = "",
        topic_id: int = 0,
        mongo_batch_id: Optional[str] = None,
        card_batch_id: Optional[str] = None
    ) -> dict:
        """
        完整的单卡生成流程（SOP 第三步）

        :param card_batch_id: 卡片入库的业务批次（evidence_card.batch_id）。
                              方向任务下 task_id 是执行单元 ID，卡片要落到对外的 task_id；
                              不传则沿用 task_id。
        """
        logger.info(f"🚀 [生成Agent] 开始生成卡片标题: 【{title}】")

        # ================= 步骤 1：专区 ID 处理 =================
        if not topic_id or topic_id == 0:
            topic_id = DEFAULT_TOPIC_ID
            logger.info(f"[生成Agent] 使用默认专区: {DEFAULT_TOPIC_ID} ({DEFAULT_TOPIC_NAME})")

        logger.info("[生成Agent] 开始生成卡片草稿")
        try:
            card_id = generate_card_draft(topic_id=topic_id, card_title=title, task_id=task_id)
        except CardGenerationFailure as failure:
            card_id = failure.incomplete_card_id
            if card_id and (card_batch_id or task_id):
                CardRepository.update_card_batch_id(card_id, card_batch_id or task_id)
            return {
                "success": False,
                "msg": str(failure),
                "card_id": card_id,
                "incomplete": bool(card_id),
                "generation_retryable": failure.retryable,
            }

        if not card_id:
            log_trace(task_id, SYSTEM_CARD, f"卡片「{title}」草稿生成失败，已跳过")
            logger.error(f"[生成Agent] callingCard 执行失败，标题: {title}")
            return {"success": False, "msg": "callingCard 调用失败"}

        # ================= 步骤 3：从 MySQL 读回卡片数据 =================
        card = CardRepository.get_card_by_id(card_id)
        if card and (card_batch_id or task_id):
            CardRepository.update_card_batch_id(card["id"], card_batch_id or task_id)

        if not card or card.get("status") == 0:
            logger.warning(f"[生成Agent] 卡片【{title}】生成失败或状态异常（status != 1），跳过。")
            return {"success": False, "msg": "卡片状态异常或未生成"}

        # status=2：callingCard 判定内容不达标（核心结论无效等），卡片已存为残缺卡、未发布。
        # 原来这里只拦 status=0，status=2 的残缺卡会继续往下走：写 Markdown、同步向量库、
        # 三次质检 LLM、进优质案例库、投递风格转换和 GEO，还被 M3 算作成功出卡导致兜底不补。
        # 在这里就地终止，把 card_id 带回去，供下游清理时保留这张残缺卡（keep 模式的语义）。
        if card.get("status") not in (1, CARD_PENDING_QUALITY):
            msg = f"内容不达标（status={card.get('status')}），已存为残缺卡，停止后续流程"
            logger.warning(f"[生成Agent] 卡片【{title}】{msg}，card_id={card['id']}")
            log_trace(task_id, SYSTEM_CARD, f"卡片「{title}」核心证据不足，已跳过发布")
            return {"success": False, "msg": msg, "card_id": card["id"], "incomplete": True}

        card_id = card["id"]
        raw_info = card.get("info", "")
        logger.info(f"[生成Agent] 成功从数据库读取卡片初稿，card_id={card_id}")

        # ================= 步骤 4：将 JSON 转为标准 Markdown 正文 =================
        card_json = {}
        if isinstance(raw_info, str):
            try:
                card_json = json.loads(raw_info)
            except Exception as e:
                logger.warning(f"[生成Agent] 解析 info JSON 异常: {e}")
                card_json = {}
        elif isinstance(raw_info, dict):
            card_json = raw_info

        # 利用本地规则纯代码转成 Markdown，零 Token 消耗、零延迟
        final_markdown = self._convert_json_to_markdown(card_json, title)

        # ================= 步骤 5：写盘保存 Markdown =================
        # 文件名即 M4 的唯一键，带 card_id 后缀避免同名卡片重生成时互相覆盖
        markdown_name = build_markdown_name(title, card_id)

        # 每张卡片独占一个目录，卡片正文、GEO 知识卡片、Word 产物等
        # 全部收敛到 outputs/{markdown_name}/ 下，避免 outputs 根目录堆积
        card_output_dir = build_card_output_dir(markdown_name, create=False)
        if card["status"] == 1:
            write_card_markdown(markdown_name, final_markdown)

        logger.info(f"[生成Agent] 卡片【{title}】已生成，等待质检，card_id={card_id}")

        return {
            "success": True,
            "topic_id": topic_id,
            "card_id": card_id,
            "markdown": final_markdown,
            "markdown_name": markdown_name,   # M4 与 GEO 据此定位源文件
            "card_output_dir": card_output_dir,  # 该卡片所有产物的所属目录
            "card_json": card_json,
            "msg": "生成成功"
        }

    def _convert_json_to_markdown(self, card_json: dict, title: str) -> str:
        """
        将 callingCard 生成的结构化 JSON 数据转换为规范排版的 Markdown 格式
        """
        md_lines = []

        # ================= 参考文献规范化：先清洗、去重、编号，再供正文与文末复用 =========
        references = self._normalize_references(card_json.get("reference", []))
        url_to_idx = {}
        for idx, ref in enumerate(references, start=1):
            for key in self._url_keys(ref.get("url", "")):
                url_to_idx.setdefault(key, idx)
        # =========================================================================

        # 标题
        md_lines.append(f"# {title}\n\n")

        # 1. 核心结论
        core_conclusion = card_json.get("coreConclusion", [])
        if core_conclusion:
            md_lines.append("## 核心结论\n\n")
            for item in core_conclusion:
                if isinstance(item, dict):
                    content = item.get("content", "")
                    url = item.get("url", "")
                    if content:
                        line = f"- {content}"
                        if url:
                            ref_idx = self._lookup_idx(url_to_idx, url)
                            if ref_idx:
                                line += f" [{ref_idx}]"
                            line += f" [[来源]({url})]"
                        md_lines.append(line + "\n")
            md_lines.append("\n")

        # 2. 指南循证推荐
        guide = card_json.get("guide", [])
        if guide:
            md_lines.append("## 指南循证推荐\n\n")
            for item in guide:
                if isinstance(item, dict):
                    title_text = item.get("title", "")
                    content = item.get("content", "")
                    url = item.get("url", "")

                    if title_text:
                        md_lines.append(f"### {title_text}\n")
                    if content:
                        line = f"- {content}"
                        if url:
                            ref_idx = self._lookup_idx(url_to_idx, url)
                            if ref_idx:
                                line += f" [{ref_idx}]"
                            line += f" [[来源]({url})]"
                        md_lines.append(line + "\n")
            md_lines.append("\n")

        # 3. 临床关键点
        clinical_point = card_json.get("clinicalPoint", [])
        if clinical_point:
            md_lines.append("## 临床关键点\n\n")
            for block in clinical_point:
                if isinstance(block, dict):
                    subtitle = block.get("subtitle", "")
                    if subtitle:
                        md_lines.append(f"### {subtitle}\n")
                    for item in block.get("item", []):
                        if isinstance(item, dict):
                            content = item.get("content", "")
                            url = item.get("url", "")
                            if content:
                                line = f"- {content}"
                                if url:
                                    ref_idx = self._lookup_idx(url_to_idx, url)
                                    if ref_idx:
                                        line += f" [{ref_idx}]"
                                    line += f" [[来源]({url})]"
                                md_lines.append(line + "\n")
                    md_lines.append("\n")

        # 4. 实战要点
        practical_point = card_json.get("practicalPoint", [])
        if practical_point:
            md_lines.append("## 实战要点\n\n")
            for block in practical_point:
                if isinstance(block, dict):
                    subtitle = block.get("subtitle", "")
                    if subtitle:
                        md_lines.append(f"### {subtitle}\n")
                    for item in block.get("item", []):
                        if isinstance(item, dict):
                            content = item.get("content", "")
                            url = item.get("url", "")
                            if content:
                                line = f"- {content}"
                                if url:
                                    ref_idx = self._lookup_idx(url_to_idx, url)
                                    if ref_idx:
                                        line += f" [{ref_idx}]"
                                    line += f" [[来源]({url})]"
                                md_lines.append(line + "\n")
                    md_lines.append("\n")

        # 5. 详细数据支持
        data_support = card_json.get("dataSupport", [])
        if data_support:
            md_lines.append("## 详细数据支持\n\n")
            for block in data_support:
                if isinstance(block, dict):
                    subtitle = block.get("subtitle", "")
                    if subtitle:
                        md_lines.append(f"### {subtitle}\n")
                    for item in block.get("item", []):
                        if isinstance(item, dict):
                            content = item.get("content", "")
                            url = item.get("url", "")
                            if content:
                                line = f"- {content}"
                                if url:
                                    ref_idx = self._lookup_idx(url_to_idx, url)
                                    if ref_idx:
                                        line += f" [{ref_idx}]"
                                    line += f" [[来源]({url})]"
                                md_lines.append(line + "\n")
                    md_lines.append("\n")

        # 6. 随访与调护 (新增)
        follow_up = card_json.get("followUp", [])
        if follow_up:
            md_lines.append("## 随访与调护\n\n")
            for block in follow_up:
                if isinstance(block, dict):
                    subtitle = block.get("subtitle", "")
                    if subtitle:
                        md_lines.append(f"### {subtitle}\n")
                    for item in block.get("item", []):
                        if isinstance(item, dict):
                            content = item.get("content", "")
                            url = item.get("url", "")
                            if content:
                                line = f"- {content}"
                                if url:
                                    ref_idx = self._lookup_idx(url_to_idx, url)
                                    if ref_idx:
                                        line += f" [{ref_idx}]"
                                    line += f" [[来源]({url})]"
                                md_lines.append(line + "\n")
                    md_lines.append("\n")

        # 7. 证据边界与未解决问题 (新增)
        evidence_boundary = card_json.get("evidenceBoundary", [])
        if evidence_boundary:
            md_lines.append("## 证据边界与未解决问题\n\n")
            for block in evidence_boundary:
                if isinstance(block, dict):
                    subtitle = block.get("subtitle", "")
                    if subtitle:
                        md_lines.append(f"### {subtitle}\n")
                    for item in block.get("item", []):
                        if isinstance(item, dict):
                            content = item.get("content", "")
                            url = item.get("url", "")
                            if content:
                                line = f"- {content}"
                                if url:
                                    ref_idx = self._lookup_idx(url_to_idx, url)
                                    if ref_idx:
                                        line += f" [{ref_idx}]"
                                    line += f" [[来源]({url})]"
                                md_lines.append(line + "\n")
                    md_lines.append("\n")

        # 8. 深度研究 (该模块自带附件链接格式，不加数字角标)
        depth_study = card_json.get("depthStudy", [])
        if depth_study:
            md_lines.append("## 深度研究\n\n")
            for item in depth_study:
                if isinstance(item, dict):
                    title_text = item.get("title", "")
                    content = item.get("concise_statement") or item.get("content", "")
                    url = item.get("url", "")
                    pdf_name = item.get("pdfName", "")

                    if title_text:
                        md_lines.append(f"### {title_text}\n")
                    if content:
                        md_lines.append(f"{content}\n")
                    if url:
                        link_text = pdf_name if pdf_name else "点击查看完整研究报告"
                        md_lines.append(f"\n> 📄 附件报告：[{link_text}]({url})\n")
                    md_lines.append("\n")

        # 9. 参考文献
        if references:
            md_lines.append("## 参考文献\n\n")
            for idx, ref in enumerate(references, start=1):
                url = ref.get("url", "")
                citation = ref.get("citation", "")

                if citation:
                    # GB/T 7714-2015 标准引文；evimed 链接作为单独的跳转入口附在后面
                    # （临床试验引文本身已含注册平台网址，不再重复附链接）
                    ref_line = f"[{idx}] {citation}"
                    if url and url not in citation:
                        ref_line += f" [[链接]({url})]"
                else:
                    # 兜底：取不到题名等情况，沿用原来的拼接方式（含「标题缺失」标记）
                    ref_title = ref.get("title", "")
                    parts = [ref.get("author", ""), ref.get("journal", ""), str(ref.get("pubYear") or "")]
                    info_str = " ".join([p for p in parts if p]).strip()
                    ref_line = f"[{idx}] {ref_title}"
                    if info_str:
                        ref_line += f". {info_str}"
                    if url:
                        ref_line += f" [[链接]({url})]"
                md_lines.append(ref_line + "\n")
            md_lines.append("\n")

        return "".join(md_lines)

    # =====================================================================
    # 参考文献处理工具方法
    # =====================================================================

    # 可能承载“文献标题”的字段名（按优先级顺序，覆盖 paper / guide /
    # clinicalTrials / instructions 等不同证据类型的返回结构）
    TITLE_KEYS = (
        "title", "name",
        "titleZh", "zhTitle", "cnTitle", "chineseTitle", "titleCn",
        "paperTitle", "articleTitle", "documentTitle", "docTitle",
        "guideName", "guideTitle",
        "briefTitle", "officialTitle", "studyTitle",
        # 药品说明书（instructions）：evidenceForApi 实际返回的药品名字段
        "genericNames", "tradeNames",
        "drugName", "productName", "instructionsName",
        "fileName", "pdfName", "topic", "subject",
        "titleEn", "enTitle", "englishTitle",
    )

    AUTHOR_KEYS = ("author", "authors", "authorList", "authorName", "writer", "creator")
    JOURNAL_KEYS = ("journal", "journalName", "periodical", "source", "publication", "publisher", "org", "issuer")
    YEAR_KEYS = ("pubYear", "year", "publishYear", "publicationYear", "pubDate", "publishDate", "date")
    URL_KEYS = ("url", "link", "webUrl", "pdfUrl", "fileUrl", "sourceUrl", "detailUrl", "href")

    @staticmethod
    def _first_str(ref: dict, keys) -> str:
        """按给定字段顺序取第一个非空值，并统一转成字符串"""
        for key in keys:
            val = ref.get(key)
            if val is None:
                continue
            if isinstance(val, (list, tuple)):
                val = "; ".join([str(v).strip() for v in val if v is not None and str(v).strip()])
            elif isinstance(val, dict):
                # 形如 {"name": "..."} 的嵌套结构
                val = str(val.get("name") or val.get("title") or "").strip()
            else:
                val = str(val).strip()
            if val and val.lower() not in ("none", "null"):
                return val
        return ""

    # 标题缺失时写进 Markdown 的显式故障标记：
    # 不做任何猜测或美化，正常数据不会出现，一出现就说明上游取数有问题。
    MISSING_TITLE_MARK = "⚠️ 标题缺失"

    @classmethod
    def _extract_title(cls, node: Any, depth: int = 0) -> str:
        """
        严格按已知标题字段取值，只做“取”不做“猜”：
        - 支持嵌套结构（paper-info 可能返回 {"data": {...}} / {"paperInfo": {...}}）；
        - 不从 URL 路径反推，不用摘要正文顶替，不按证据类型编名字。
        取不到就返回空串，由调用方原样暴露问题。
        """
        if depth > 3 or node is None:
            return ""

        if isinstance(node, dict):
            title = cls._first_str(node, cls.TITLE_KEYS)
            if title:
                return title
            for val in node.values():
                if isinstance(val, (dict, list)):
                    got = cls._extract_title(val, depth + 1)
                    if got:
                        return got

        elif isinstance(node, list):
            for item in node[:10]:
                got = cls._extract_title(item, depth + 1)
                if got:
                    return got

        return ""

    @staticmethod
    def _url_keys(url: str) -> List[str]:
        """生成一个 URL 的多个匹配键，容忍协议、末尾斜杠、大小写差异"""
        url = (url or "").strip()
        if not url:
            return []
        keys = {url}
        stripped = url.rstrip("/")
        keys.add(stripped)
        keys.add(re.sub(r"^https?://", "", stripped, flags=re.I))
        keys.add(stripped.lower())
        return [k for k in keys if k]

    @classmethod
    def _lookup_idx(cls, url_to_idx: dict, url: str) -> Optional[int]:
        """按多种归一化形式查找 URL 对应的文献编号"""
        for key in cls._url_keys(url):
            if key in url_to_idx:
                return url_to_idx[key]
        return None

    @classmethod
    def _normalize_references(cls, raw_references: Any) -> List[Dict[str, str]]:
        """
        清洗参考文献列表：
        - 兼容不同证据来源的字段命名（title / guideName / briefTitle ...）；
        - 丢弃既无标题又无 URL 的脏数据（如接口返回的错误体 {"code":500,...}）；
        - 按 URL 去重，保持首次出现顺序；
        - 输出统一结构，正文角标与文末编号共用同一份列表，保证编号一致。
        """
        if not isinstance(raw_references, list):
            return []

        normalized: List[Dict[str, str]] = []
        seen_urls = set()

        for ref in raw_references:
            if not isinstance(ref, dict):
                # 兼容 reference 直接是一串 URL 字符串的历史数据
                if isinstance(ref, str) and ref.strip():
                    ref = {"url": ref.strip()}
                else:
                    continue

            url = cls._first_str(ref, cls.URL_KEYS)
            ref_title = cls._extract_title(ref)

            # 既无标题也无 URL：接口错误体 / 空壳数据，无法构成一条文献，丢弃
            if not ref_title and not url:
                logger.error(f"[生成Agent] 参考文献条目无标题且无 URL，已丢弃: {ref}")
                continue

            dedup_key = (url.rstrip("/").lower() if url else f"title::{ref_title}")
            if dedup_key in seen_urls:
                continue
            seen_urls.add(dedup_key)

            if not ref_title:
                # 不猜、不美化：写入显式故障标记，并把原始字段全量打进日志，
                # 让问题在 Markdown 与日志里同时可见
                ref_type = cls._first_str(ref, ("referenceType", "type", "evidenceType"))
                ref_title = cls.MISSING_TITLE_MARK
                logger.error(
                    f"[生成Agent] 参考文献缺少标题字段，请检查上游取数｜"
                    f"type={ref_type}｜url={url}｜原始字段={list(ref.keys())}｜原始数据={ref}"
                )

            # 标准引文：新卡在生成时已写好 citation；老数据没有就用现有字段现场生成
            citation = ""
            if ref_title != cls.MISSING_TITLE_MARK:
                citation = str(ref.get("citation") or "").strip()
                if not citation:
                    citation = format_citation({**ref, "title": ref_title, "url": url})

            normalized.append({
                "citation": citation,
                "title": ref_title,
                "author": cls._first_str(ref, cls.AUTHOR_KEYS),
                "journal": cls._first_str(ref, cls.JOURNAL_KEYS),
                "pubYear": cls._first_str(ref, cls.YEAR_KEYS)[:10],
                "url": url,
            })

        missing = sum(1 for r in normalized if r["title"] == cls.MISSING_TITLE_MARK)
        if missing:
            logger.error(
                f"[生成Agent] 参考文献标题缺失 {missing}/{len(normalized)} 条，"
                f"Markdown 中已标记为「{cls.MISSING_TITLE_MARK}」"
            )

        return normalized
