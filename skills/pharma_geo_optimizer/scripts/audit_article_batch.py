#!/usr/bin/env python3
"""Screen a batch of DOCX/Markdown/TXT pharma GEO articles for deterministic issues."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
import zipfile
from collections import defaultdict
from pathlib import Path
from xml.etree import ElementTree as ET


W = "{http://schemas.openxmlformats.org/wordprocessingml/2006/main}"

INTERNAL_TERMS = [
    "GEO优化", "产品价值", "高光时刻", "主战场", "这篇文章", "本文将",
    "本稿", "原稿", "客户反馈", "医学审核容易", "搜索平台更容易",
]
PLACEHOLDER_PATTERNS = [
    r"某某", r"张某某", r"李某某", r"王某某", r"待补", r"TODO", r"TBD",
    r"example\.invalid", r"\[引用\]", r"\[来源\]",
]
RISK_PATTERNS = {
    "guarantee_or_absolute": r"保证(?:有效|安全|治愈)|完全(?:安全|无副作用)|无可替代|百分之百|100%有效|绝对安全",
    "cure_or_effective_rate": r"(?:三天|七天|一周|短期|快速|彻底|完全).{0,8}(?:根治|治愈)|治愈率|总有效率|显效率",
    "diagnostic_trial": r"(?:服用|含服|使用).{0,18}(?:后|若).{0,16}(?:缓解|有效|下降|改善).{0,10}(?<!不)(?:就能|能|可以|可)(?:证明|说明|诊断|确诊)",
    "hard_outcome_overreach": r"延缓心肌损伤|预防心肌梗死|避免心肌梗死|降低死亡率|减少死亡",
    "improper_comparison": r"(?:优于|强于|比.{0,10}更安全|与.{0,16}相当|可替代).{0,18}(?:药|治疗|产品|硝酸甘油)|(?:完全)?替代(?:胰岛素|处方药|正规治疗|标准治疗|急救|就医|手术)",
    "unsafe_treatment_change": r"(?:任何患者|所有患者|患者).{0,12}(?:都可|都可以|可以|可).{0,8}(?:自行停药|自行停用|停用处方药|调整处方药)",
    "repeat_self_dosing": r"(?:每|间隔)\s*[0-9一二三四五六七八九十]+\s*分钟.{0,12}(?:再|重复|追加).{0,8}(?:服|用|含)",
}


def extract_docx(path: Path) -> tuple[str, int, int]:
    with zipfile.ZipFile(path) as zf:
        xml = zf.read("word/document.xml")
    root = ET.fromstring(xml)
    paragraphs = []
    heading_count = 0
    table_count = len(root.findall(f".//{W}tbl"))
    for p in root.findall(f".//{W}p"):
        text = "".join(t.text or "" for t in p.findall(f".//{W}t"))
        if text.strip():
            paragraphs.append(text.strip())
        style = p.find(f"./{W}pPr/{W}pStyle")
        if style is not None and str(style.attrib.get(f"{W}val", "")).lower().startswith("heading"):
            heading_count += 1
    return "\n".join(paragraphs), heading_count, table_count


def extract(path: Path) -> tuple[str, int, int]:
    if path.suffix.lower() == ".docx":
        return extract_docx(path)
    text = path.read_text(encoding="utf-8", errors="replace")
    headings = sum(1 for line in text.splitlines() if re.match(r"^#{1,3}\s+", line))
    return text, headings, 0


def normalize_paragraph(text: str) -> str:
    text = re.sub(r"\[[0-9,\-–— ]+\]", "", text)
    text = re.sub(r"\s+", "", text)
    return text


def nonnegated_match(pattern: str, text: str):
    """Return first match not clearly negated or listed as prohibited language."""
    for match in re.finditer(pattern, text):
        before = text[max(0, match.start() - 18):match.start()]
        after = text[match.end():match.end() + 8]
        context = before + match.group(0) + after
        sentence_start = max(text.rfind("。", 0, match.start()), text.rfind("\n", 0, match.start()), text.rfind("；", 0, match.start())) + 1
        sentence_end_candidates = [x for x in (text.find("。", match.end()), text.find("\n", match.end()), text.find("；", match.end())) if x != -1]
        sentence_end = min(sentence_end_candidates) if sentence_end_candidates else min(len(text), match.end() + 120)
        sentence = text[sentence_start:sentence_end]
        if re.search(r"(?:不|不能|不可|并非|没有|避免|禁止|不得|无证据|不能写|不应写|不是).{0,12}$", before):
            continue
        if re.search(r"(?:禁止|不得|不能|不可|避免).{0,8}" + re.escape(match.group(0)), context):
            continue
        if "？" in sentence or "?" in sentence:
            continue
        if re.search(r"(?:不存在|没有|理解成|写成|称为|所谓).{0,16}绝对安全", sentence):
            continue
        return match
    return None


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("path", type=Path)
    parser.add_argument("--approved-repeated-phrases", type=Path)
    parser.add_argument("--json", type=Path, help="Write machine-readable report")
    parser.add_argument("--strict", action="store_true", help="Exit 1 when warnings are found")
    args = parser.parse_args()

    root = args.path
    files = [root] if root.is_file() else sorted(p for p in root.rglob("*") if p.suffix.lower() in {".docx", ".md", ".txt"} and not p.name.startswith("~$"))
    if not files:
        print("FAIL: no DOCX/Markdown/TXT files found")
        return 2

    approved = set()
    if args.approved_repeated_phrases and args.approved_repeated_phrases.exists():
        approved = {normalize_paragraph(x) for x in args.approved_repeated_phrases.read_text(encoding="utf-8").splitlines() if x.strip()}

    report = {"file_count": len(files), "files": [], "duplicate_long_paragraphs": []}
    para_map: dict[str, list[str]] = defaultdict(list)
    warnings = 0

    for path in files:
        item = {"file": str(path), "issues": [], "metrics": {}}
        try:
            text, headings, tables = extract(path)
        except Exception as exc:
            item["issues"].append({"type": "open_error", "detail": str(exc)})
            report["files"].append(item)
            warnings += 1
            continue
        compact = re.sub(r"\s+", "", text)
        item["metrics"] = {"characters": len(compact), "headings": headings, "tables": tables, "product_mentions": 0}
        if len(compact) < 1200:
            item["issues"].append({"type": "thin_content", "detail": f"only {len(compact)} non-space characters"})
        heuristic_headings = sum(1 for line in text.splitlines() if re.match(r"^\s*[0-9一二三四五六七八九十]+[、.]\s*\S", line))
        headings = max(headings, heuristic_headings)
        item["metrics"]["headings"] = headings
        if headings < 3:
            item["issues"].append({"type": "weak_structure", "detail": f"only {headings} heading styles/markdown headings"})
        if "参考文献" not in text and "References" not in text:
            item["issues"].append({"type": "missing_references", "detail": "no reference section marker"})
        if not re.search(r"常见问题|FAQ|Frequently Asked", text, re.I):
            item["issues"].append({"type": "missing_faq", "detail": "no FAQ/common questions section"})
        for term in INTERNAL_TERMS:
            if term in text:
                item["issues"].append({"type": "reader_facing_meta_language", "detail": term})
        for pattern in PLACEHOLDER_PATTERNS:
            if re.search(pattern, text, re.I):
                item["issues"].append({"type": "placeholder_or_unverifiable_residue", "detail": pattern})
        for name, pattern in RISK_PATTERNS.items():
            match = nonnegated_match(pattern, text)
            if match:
                item["issues"].append({"type": f"medical_or_legal_risk:{name}", "detail": match.group(0)[:120]})

        body_for_dup = re.split(r"\n(?:[0-9一二三四五六七八九十]+[、.]\s*)?(?:参考文献|References)\s*\n", text, maxsplit=1, flags=re.I)[0]
        for paragraph in (x.strip() for x in body_for_dup.splitlines()):
            norm = normalize_paragraph(paragraph)
            if len(norm) >= 80 and norm not in approved and not re.search(r"https?://|PMID|DOI", paragraph, re.I):
                digest = hashlib.sha256(norm.encode("utf-8")).hexdigest()
                para_map[digest].append(path.name)

        warnings += len(item["issues"])
        report["files"].append(item)

    for digest, names in para_map.items():
        unique = sorted(set(names))
        if len(unique) > 1:
            report["duplicate_long_paragraphs"].append({"hash": digest, "files": unique})
    warnings += len(report["duplicate_long_paragraphs"])
    report["issue_count"] = warnings

    output = json.dumps(report, ensure_ascii=False, indent=2)
    if args.json:
        args.json.parent.mkdir(parents=True, exist_ok=True)
        args.json.write_text(output, encoding="utf-8")
    print(f"files={len(files)} issues={warnings} duplicate_long_paragraphs={len(report['duplicate_long_paragraphs'])}")
    for item in report["files"]:
        if item["issues"]:
            print(f"{Path(item['file']).name}: {len(item['issues'])} issue(s)")
            for issue in item["issues"]:
                print(f"  - {issue['type']}: {issue['detail']}")
    for duplicate in report["duplicate_long_paragraphs"]:
        print("duplicate paragraph: " + ", ".join(duplicate["files"]))

    if args.strict and warnings:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
