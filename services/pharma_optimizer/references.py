# -*- coding: utf-8 -*-
"""
services/pharma_optimizer/references.py —— 文章参考文献标准化（GB/T 7714-2015）

为什么需要：
  第 8 步的 references 是模型自己写的文本，格式只靠提示词里一句示意，
  作者、卷期页全凭模型发挥，不稳定也可能写错。这里在渲染 docx 之前，
  按 URL 把每条参考文献对回这张卡片的原始参考文献，用卡片元数据重新生成标准引文，
  不再依赖模型的写法。

标准引文来源（优先级从高到低）：
  1. 数据库 evidence_card.info.reference（按 md 文件名里的 card_id 回查）：
     有 citation 字段直接用；没有就用 services.citation.format_citation 按元数据生成；
  2. 卡片 md 的「## 参考文献」段（新卡片 md 已是标准写法）；
  3. 都对不上的条目保留模型原文，并在 qa.json 里记 flag，提示人工核对。
"""

from __future__ import annotations

import json
import os
import re
from typing import Any, Dict, List, Optional

from loggers import logger
from services.citation import format_citation

_MISSING_MARK = "标题缺失"
_REF_HEADING_RE = re.compile(r"^#{1,6}\s*参考文献\s*$")
_REF_LINE_RE = re.compile(r"^\[(\d+)\]\s+(.*)$")
_MD_LINK_RE = re.compile(r"\s*\[\[链接\]\(([^)\s]+)\)\]\s*$")
_URL_RE = re.compile(r"https?://[^\s)\]]+")
_CARD_ID_RE = re.compile(r"__(\d+)$")


def _norm_url(url: str) -> str:
    u = (url or "").strip().lower()
    u = re.sub(r"^https?://", "", u)
    u = re.sub(r"^www\.", "", u)
    return u.rstrip("/").rstrip(".")


def _norm_text(text: str) -> str:
    return re.sub(r"[\W_]+", "", (text or "").lower())


def _card_id_from_path(card_md_path: Optional[str]) -> Optional[int]:
    if not card_md_path:
        return None
    m = _CARD_ID_RE.search(os.path.splitext(os.path.basename(card_md_path))[0])
    return int(m.group(1)) if m else None


def _from_db(card_id: int) -> List[Dict[str, str]]:
    """数据库里这张卡片的参考文献 → [{url, citation, title}]"""
    try:
        from services.dao import CardRepository
        card = CardRepository.get_card_by_id(int(card_id))
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[Pharma:refs] 回查卡片参考文献失败 card_id={card_id}: {e}")
        return []
    info = (card or {}).get("info")
    try:
        data = json.loads(info) if isinstance(info, str) else (info or {})
    except Exception:  # noqa: BLE001
        return []
    out = []
    for ref in (data.get("reference") or []) if isinstance(data, dict) else []:
        if not isinstance(ref, dict) or not ref.get("url"):
            continue
        citation = str(ref.get("citation") or "").strip() or format_citation(ref)
        if citation:
            out.append({"url": str(ref["url"]).strip(), "citation": citation,
                        "title": str(ref.get("title") or "")})
    return out


def _from_markdown(card_markdown: str) -> List[Dict[str, str]]:
    """卡片 md 的「## 参考文献」段 → [{url, citation, title}]"""
    out, in_refs = [], False
    for line in (card_markdown or "").splitlines():
        s = line.strip()
        if _REF_HEADING_RE.match(s):
            in_refs = True
            continue
        if in_refs and s.startswith("#"):
            break
        if not in_refs:
            continue
        m = _REF_LINE_RE.match(s)
        if not m or _MISSING_MARK in s:
            continue
        body = m.group(2)
        link = _MD_LINK_RE.search(body)
        if link:
            url, text = link.group(1), body[:link.start()].strip()
        else:
            u = _URL_RE.search(body)  # 临床试验引文自带网址，没有 [[链接]]
            url, text = (u.group(0).rstrip("."), body.strip()) if u else ("", body.strip())
        if url and text:
            out.append({"url": url, "citation": text, "title": ""})
    return out


def load_card_references(card_md_path: Optional[str], card_markdown: str) -> List[Dict[str, str]]:
    """合并两路来源：数据库优先，md 补缺（按 URL 去重）"""
    merged: Dict[str, Dict[str, str]] = {}
    card_id = _card_id_from_path(card_md_path)
    if card_id:
        for r in _from_db(card_id):
            merged.setdefault(_norm_url(r["url"]), r)
    for r in _from_markdown(card_markdown):
        merged.setdefault(_norm_url(r["url"]), r)
    return list(merged.values())


def standardize_references(article: Dict[str, Any], *, card_md_path: Optional[str],
                           card_markdown: str) -> Dict[str, Any]:
    """
    就地把 article["references"] 的 text 换成标准引文。只改 text / url，编号与正文角标不动。
    返回统计：{"total", "standardized", "unmatched": [原文...]}
    """
    refs = article.get("references") or []
    stats: Dict[str, Any] = {"total": len(refs), "standardized": 0, "unmatched": []}
    if not refs:
        return stats

    canonical = load_card_references(card_md_path, card_markdown)
    by_url = {_norm_url(c["url"]): c for c in canonical}

    for ref in refs:
        if not isinstance(ref, dict):
            stats["unmatched"].append(str(ref)[:120])
            continue
        url = str(ref.get("url") or "").strip()
        hit = by_url.get(_norm_url(url)) if url else None

        if hit is None:
            # 模型丢了 url 或写错 url 时，按题名兜底匹配（题名足够长才用，避免误配）
            text_n = _norm_text(str(ref.get("text") or ref.get("title") or ""))
            for c in canonical:
                t = _norm_text(c.get("title") or "")
                if len(t) >= 8 and t in text_n:
                    hit = c
                    break

        if hit is None:
            stats["unmatched"].append((str(ref.get("text") or "") + " " + url).strip()[:200])
            continue

        ref["text"] = hit["citation"]
        ref["url"] = hit["url"]
        for k in ("doi_or_pmid", "doi", "pmid", "citation"):
            ref.pop(k, None)  # 渲染器会把 DOI 拼到文本后面，标准引文里不需要
        stats["standardized"] += 1

    return stats
