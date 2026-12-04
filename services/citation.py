# -*- coding: utf-8 -*-
"""
services/citation.py —— 按 GB/T 7714-2015 生成参考文献引文

各类型的写法（字段缺失时对应部分省略，不写占位符）：
  期刊文献  作者1, 作者2, 作者3, 等. 题名[J]. 刊名, 年, 卷(期): 起止页码.
  指南共识  制定机构. 题名[J]. 刊名, 年, 卷(期): 起止页码.     （出处是期刊时）
            制定机构. 题名[Z]. 年.                            （出处不是期刊，如官网）
  药品说明书 生产企业. 药品名说明书[Z]. 修订日期.
  临床试验  注册机构. 题名: 注册号[EB/OL]. (注册日期)[引用日期]. 网址.

说明：
  - 作者超过 3 位只列前 3 位，中文加「等」，西文加「et al」；
  - 期刊/指南/说明书的引文不带 URL：链接指向 evimed 详情页而非原文出处，
    放在引文后的 [[链接]] 中作为跳转入口；
  - 临床试验注册记录本身就是网络资源（原始出处即注册平台页面），按 [EB/OL] 带网址。
"""

import re
from datetime import date
from typing import Any, Dict, List, Optional, Tuple

_CJK_RE = re.compile(r"[一-鿿]")
_YEAR_RE = re.compile(r"(?:19|20)\d{2}")
_EMPTY_VALUES = {"", "暂无", "佚名", "无", "none", "null", "unknown", "未知"}
_PAGES = r"[A-Za-z]*\d+[A-Za-z0-9]*(?:\s*[-–~]\s*[A-Za-z]*\d+[A-Za-z0-9]*)?"
# 年后面跟 卷(期):页 —— 兼容 GB/T「,2012,32(11):1483-1487」与 AMA「2024;32(1):117-127」
_VOL_RE = re.compile(
    r"(?P<year>(?:19|20)\d{2})\s*[,;，；.]\s*(?P<vol>\d+[A-Za-z]?)?\s*"
    r"(?:[(（]\s*(?P<issue>[^)）]{1,12}?)\s*[)）])?\s*"
    r"(?:[:：]\s*(?P<pages>" + _PAGES + r"))?"
)
_NOT_JOURNAL_RE = re.compile(r"官网|网站|官方网站|website|\.gov|\.org|\.com", re.I)
_REGISTRY_NAMES = {
    "chictr": "中国临床试验注册中心",
    "ctgov": "ClinicalTrials.gov",
    "clinicaltrials": "ClinicalTrials.gov",
}


# ---------------------------------------------------------------------------
# 基础工具
# ---------------------------------------------------------------------------
def _s(val: Any) -> str:
    if val is None:
        return ""
    if isinstance(val, (list, tuple)):
        for v in val:
            if v is not None and str(v).strip():
                return str(v).strip()
        return ""
    s = str(val).strip()
    return "" if s.lower() in _EMPTY_VALUES else s


def _has_cjk(text: str) -> bool:
    return bool(_CJK_RE.search(text or ""))


def _clean_title(title: str) -> str:
    """去掉题名末尾的句点，避免出现「..」；保留问号、括号等"""
    return re.sub(r"[\s.。．]+$", "", (title or "").strip())


def _year(*vals: Any) -> str:
    for v in vals:
        m = _YEAR_RE.search(_s(v))
        if m:
            return m.group(0)
    return ""


def _authors(raw: Any) -> List[str]:
    """作者统一成列表：接受 list，或用 ; ， , 分隔的字符串"""
    if isinstance(raw, (list, tuple)):
        items = [str(a) for a in raw]
    else:
        text = _s(raw)
        if not text:
            return []
        sep = r"[;；]" if re.search(r"[;；]", text) else r"[,，、]"
        items = re.split(sep, text)
    out = []
    for a in items:
        a = (a or "").strip()
        if not a or a.lower() in _EMPTY_VALUES:
            continue
        if _has_cjk(a):
            a = re.sub(r"[(（]\s*\d+\s*[)）]", "", a).strip()  # 去掉单位角标：鞠凤凤(1) → 鞠凤凤
            if not a:
                continue
        else:
            # GB/T 7714：西文缩写名省略缩写点，「McLaughlin T.L.」→「McLaughlin TL」
            a = re.sub(r"\b([A-Z])\.\s*(?=[A-Z]\b|[A-Z]\.|$)", r"\1", a)
            a = re.sub(r"\b([A-Z])\.", r"\1", a).strip()
        out.append(a)
    return out


def _author_str(authors: List[str]) -> str:
    """GB/T 7714：不超过 3 位全列，超过只列前 3 位加「等 / et al」"""
    if not authors:
        return ""
    shown = authors[:3]
    text = ", ".join(shown)
    if len(authors) > 3:
        text += ", 等" if _has_cjk(authors[0]) else ", et al"
    return text


def _vol_issue_pages(text: str, year: str = "") -> Tuple[str, str, str, str]:
    """从「…刊名,2012,32(11):1483-1487.」这类串里解析 (年, 卷, 期, 页)"""
    best = ("", "", "", "")
    # DOI、网址、「Published 2025 Mar 28」里也有年份和点号，先去掉，避免误识别成「年.卷」
    text = re.sub(r"(?i)\bdoi\s*[:：]?\s*\S+|https?://\S+|\bPublished\b[^.;]*", " ", text or "")
    best_score = -1
    for m in _VOL_RE.finditer(text):
        y, vol, issue, pages = m.group("year"), m.group("vol") or "", m.group("issue") or "", m.group("pages") or ""
        if not (vol or pages):
            continue
        if vol.isdigit():
            vol = str(int(vol))
        cand = (y, vol, (issue or "").strip(), (pages or "").replace(" ", ""))
        # 打分：有页码、有期号的更像真正的出处；年份对得上加分；同分取靠后的（引文尾部）
        score = 2 * bool(pages) + 2 * bool(issue) + (1 if year and y == year else 0)
        if score >= best_score:
            best, best_score = cand, score
    return best


def _journal_tail(year: str, vol: str, issue: str, pages: str) -> str:
    """组装「, 年, 卷(期): 页码」"""
    out = ""
    if year:
        out += f", {year}"
    if vol:
        out += f", {vol}"
    if issue:
        out += f"({issue})"  # 无卷号时紧跟年份：2007(21)
    if pages:
        out += f": {pages}"
    return out


def _lead(name: str) -> str:
    """责任者后接「. 」；名称本身以句点结尾（如 Inc.）时不再重复加点"""
    name = (name or "").strip()
    if not name:
        return ""
    return (name if name.endswith(".") else name + ".") + " "


def _end(text: str) -> str:
    text = text.strip()
    return text if text.endswith(".") else text + "."


# ---------------------------------------------------------------------------
# 各类型
# ---------------------------------------------------------------------------
def _journal_article(ref: Dict[str, Any]) -> str:
    title = _clean_title(_s(ref.get("title")))
    if not title:
        return ""
    authors = _author_str(_authors(ref.get("author") or ref.get("authors")))
    journal = _s(ref.get("journal"))
    year = _year(ref.get("pubYear"), ref.get("year"))
    lit_year, vol, issue, pages = _vol_issue_pages(_s(ref.get("literatureTitle")), year)
    if (vol or pages) and lit_year:
        year = lit_year  # 卷期页与出版年取自同一处，保持一致

    text = _lead(authors)
    text += f"{title}[J]"
    if journal:
        text += f". {journal}{_journal_tail(year, vol, issue, pages)}"
    elif year:
        text += f". {year}"
    return _end(text)


def _parse_guide_source(cc: str) -> Tuple[str, str, str, str, str]:
    """解析指南出处 cc，返回 (刊名, 年, 卷, 期, 页)；出处不是期刊时刊名为空"""
    cc = (cc or "").strip().rstrip(".。")
    if not cc or _NOT_JOURNAL_RE.search(cc):
        return "", _year(cc), "", "", ""
    # 年份后面要跟着「, 卷」或「. 卷」，避免把刊名里的年份（如「（2019）」）当成出版年
    m = re.search(r"[.,，。]?\s*(?<!\d)(?:19|20)\d{2}(?=\s*[.,，;；]\s*\(?\d|\s*[.,，。]?\s*$)", cc)
    if not m:
        return _strip_book_marks(cc), "", "", "", ""  # 只有刊名，如「中华高血压杂志」
    journal = _strip_book_marks(cc[:m.start()].strip().rstrip(".,，。 "))
    y, vol, issue, pages = _vol_issue_pages(cc[m.start():].lstrip(".,，。 "))
    return journal, y or _year(cc[m.start():]), vol, issue, pages


def _strip_book_marks(text: str) -> str:
    return re.sub(r"^《(.+)》$", r"\1", (text or "").strip())


def _orgs(raw: str) -> str:
    """指南制定机构：多个机构用 ; 分隔时按责任者规则只列前 3 个"""
    raw = (raw or "").strip()
    if not re.search(r"[;；]", raw):
        return raw  # 单个机构（名称里可能带逗号，不能按逗号拆）
    orgs = [o.strip() for o in re.split(r"[;；]", raw) if o.strip()]
    return _author_str(orgs)


def _guide(ref: Dict[str, Any]) -> str:
    title = _clean_title(_s(ref.get("title")) or _s(ref.get("literatureTitle")))
    if not title:
        return ""
    org = _orgs(_s(ref.get("zdz")) or _s(ref.get("formulator")) or _s(ref.get("zdzType")))
    journal, cc_year, vol, issue, pages = _parse_guide_source(_s(ref.get("cc")))
    year = cc_year or _year(ref.get("pubYear"), ref.get("year"), ref.get("ysar"), ref.get("fbdate"))

    text = _lead(org)
    if journal:
        text += f"{title}[J]. {journal}{_journal_tail(year, vol, issue, pages)}"
    else:
        text += f"{title}[Z]"
        if year:
            text += f". {year}"
    return _end(text)


def _instruction(ref: Dict[str, Any]) -> str:
    generic = _s(ref.get("genericNames")) or _s(ref.get("title"))
    if not generic:
        return ""
    trade = _s(ref.get("tradeNames"))
    company = _s(ref.get("enterpriseName"))
    rev = _s(ref.get("revisionDate"))
    m = re.fullmatch(r"((?:19|20)\d{2})\s*年\s*(\d{1,2})\s*月\s*(\d{1,2})\s*日?", rev)
    if m:  # 2021年9月9日 → 2021-09-09
        rev = f"{m.group(1)}-{int(m.group(2)):02d}-{int(m.group(3)):02d}"
    if _has_cjk(generic):
        name = f"{generic}说明书"
    else:
        drug = f"{trade} ({generic})" if trade and trade.lower() not in generic.lower() else generic
        name = f"{drug}: prescribing information"
    text = _lead(company)
    text += f"{name}[Z]"
    if rev:
        text += f". {rev}"
    return _end(text)


def _clinical_trial(ref: Dict[str, Any], cite_date: str) -> str:
    title = _clean_title(_s(ref.get("title")))
    if not title:
        return ""
    belong = _s(ref.get("belong")).lower()
    url = _s(ref.get("url"))
    if not belong:
        belong = "chictr" if "chictr" in url else ("ctgov" if "clinicaltrials.gov" in url else "")
    registry = _REGISTRY_NAMES.get(belong, "")
    reg_no = _s(ref.get("registerNo"))
    reg_date = _s(ref.get("registerDate"))

    text = _lead(registry)
    text += title
    if reg_no:
        text += f": {reg_no}"
    text += "[EB/OL]. "
    if reg_date:
        text += f"({reg_date})"
    text += f"[{cite_date}]"
    if url:
        text += f". {url}"
    return _end(text)


# ---------------------------------------------------------------------------
# 对外入口
# ---------------------------------------------------------------------------
def detect_type(ref: Dict[str, Any]) -> str:
    t = _s(ref.get("referenceType"))
    if t:
        return t
    url = _s(ref.get("url")).lower()
    if "/drug-details" in url:
        return "instructions"
    if "/guide-details" in url:
        return "guide"
    if "chictr.org.cn" in url or "clinicaltrials.gov" in url:
        return "clinicalTrials"
    return "paper"


def format_citation(ref: Dict[str, Any], cite_date: Optional[str] = None) -> str:
    """
    生成 GB/T 7714-2015 引文（不含序号、不含 evimed 跳转链接）。
    取不到题名时返回空串，由调用方决定如何兜底。
    """
    if not isinstance(ref, dict):
        return ""
    cite_date = cite_date or date.today().isoformat()
    t = detect_type(ref)
    try:
        if t == "instructions":
            return _instruction(ref)
        if t == "guide":
            return _guide(ref)
        if t == "clinicalTrials":
            return _clinical_trial(ref, cite_date)
        return _journal_article(ref)
    except Exception:
        return ""
