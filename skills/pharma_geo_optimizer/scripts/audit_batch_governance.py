#!/usr/bin/env python3
"""Audit batch-level entity, citation, source, sponsorship, and Rx controls.

The policy is project-specific. This script is intentionally deterministic: it
finds residue and contract violations, while medical and legal reviewers decide
whether the surrounding content is acceptable.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import zipfile
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlparse
from xml.etree import ElementTree as ET


W = "{http://schemas.openxmlformats.org/wordprocessingml/2006/main}"
R = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}"
PR = "{http://schemas.openxmlformats.org/package/2006/relationships}"
URL_RE = re.compile(r"https?://[^\s<>()]+", re.I)
CITATION_RE = re.compile(r"\[(\d+(?:\s*[-–,，]\s*\d+)*)\]")


@dataclass
class Paragraph:
    text: str
    style: str = ""
    hyperlinks: list[str] = field(default_factory=list)
    citation_runs: list[tuple[str, bool]] = field(default_factory=list)


@dataclass
class Artifact:
    path: Path
    paragraphs: list[Paragraph]
    active_urls: list[str]

    @property
    def text(self) -> str:
        return "\n".join(p.text for p in self.paragraphs if p.text)


def relationship_targets(zf: zipfile.ZipFile) -> dict[str, str]:
    try:
        root = ET.fromstring(zf.read("word/_rels/document.xml.rels"))
    except KeyError:
        return {}
    return {
        rel.attrib.get("Id", ""): rel.attrib.get("Target", "")
        for rel in root.findall(f".//{PR}Relationship")
        if rel.attrib.get("Id")
    }


def parse_docx(path: Path) -> Artifact:
    with zipfile.ZipFile(path) as zf:
        root = ET.fromstring(zf.read("word/document.xml"))
        rels = relationship_targets(zf)
    paragraphs: list[Paragraph] = []
    active_urls: list[str] = []
    for p in root.findall(f".//{W}p"):
        text = "".join(t.text or "" for t in p.findall(f".//{W}t")).strip()
        style_node = p.find(f"./{W}pPr/{W}pStyle")
        style = style_node.attrib.get(f"{W}val", "") if style_node is not None else ""
        hyperlinks: list[str] = []
        for h in p.findall(f".//{W}hyperlink"):
            target = rels.get(h.attrib.get(f"{R}id", ""), "")
            if target:
                hyperlinks.append(target)
                active_urls.append(target)
        citation_runs: list[tuple[str, bool]] = []
        for run in p.findall(f".//{W}r"):
            run_text = "".join(t.text or "" for t in run.findall(f".//{W}t"))
            if not CITATION_RE.search(run_text):
                continue
            vert = run.find(f"./{W}rPr/{W}vertAlign")
            is_superscript = vert is not None and vert.attrib.get(f"{W}val") == "superscript"
            citation_runs.append((run_text, is_superscript))
        if text or hyperlinks:
            paragraphs.append(Paragraph(text=text, style=style, hyperlinks=hyperlinks, citation_runs=citation_runs))
    return Artifact(path=path, paragraphs=paragraphs, active_urls=active_urls)


def parse_text(path: Path) -> Artifact:
    lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    paragraphs = []
    active_urls: list[str] = []
    for line in lines:
        links = re.findall(r"\[[^\]]+\]\((https?://[^)]+)\)", line)
        active_urls.extend(links)
        paragraphs.append(Paragraph(text=line.strip(), hyperlinks=links))
    return Artifact(path=path, paragraphs=paragraphs, active_urls=active_urls)


def parse_artifact(path: Path) -> Artifact:
    return parse_docx(path) if path.suffix.lower() == ".docx" else parse_text(path)


def find_reference_start(paragraphs: list[Paragraph]) -> int | None:
    for i, p in enumerate(paragraphs):
        if re.fullmatch(r"(?:[0-9一二三四五六七八九十]+[、.．]\s*)?(?:参考文献|References)", p.text, re.I):
            return i
    return None


def reference_paragraphs(artifact: Artifact) -> tuple[int | None, list[Paragraph]]:
    start = find_reference_start(artifact.paragraphs)
    if start is None:
        return None, []
    refs = [p for p in artifact.paragraphs[start + 1 :] if p.text]
    return start, refs


def domain_matches(url_or_text: str, configured: str) -> bool:
    configured = configured.lower().strip().lstrip(".")
    if not configured:
        return False
    for url in URL_RE.findall(url_or_text) or [url_or_text]:
        parsed = urlparse(url if "://" in url else "https://" + url)
        host = (parsed.netloc or "").lower().split(":", 1)[0]
        if host == configured or host.endswith("." + configured):
            return True
    return configured in url_or_text.lower()


def expand_citation_numbers(marker: str) -> set[int]:
    values: set[int] = set()
    for part in re.split(r"[,，]", marker):
        nums = [int(x) for x in re.findall(r"\d+", part)]
        if len(nums) == 2 and re.search(r"[-–]", part):
            lo, hi = sorted(nums)
            values.update(range(lo, hi + 1))
        else:
            values.update(nums)
    return values


def nonnegated_directional_match(text: str) -> str | None:
    patterns = [
        re.compile(r"(?:可以|可(?!能)|应|须|需要|才|则)[^。；\n]{0,36}(?:含服|嚼服|服用|吞服|使用本品)"),
        re.compile(r"(?:一次|每次|每隔|间隔)\s*[0-9一二三四五六七八九十]+(?:\s*[～~—–-]\s*[0-9]+)?\s*(?:丸|片|粒|滴|毫升|ml|mg|g)"),
    ]
    for pattern in patterns:
        for match in pattern.finditer(text):
            sentence_start = max(text.rfind("。", 0, match.start()), text.rfind("；", 0, match.start()), text.rfind("\n", 0, match.start())) + 1
            prefix = text[sentence_start:match.start()]
            sentence_end = min([x for x in (text.find("。", match.end()), text.find("；", match.end()), text.find("\n", match.end())) if x >= 0] or [len(text)])
            sentence = text[sentence_start:sentence_end]
            if "？" in sentence or "?" in sentence:
                continue
            if len(sentence.strip()) <= 40 and re.match(r"^(?:是否|能否|何时|什么时候|哪些情况下|可以吗)", sentence.strip()):
                continue
            if re.search(r"(?:不|不能|不可|不应|不得|无需|避免|禁止|没有证明|不宜|勿)[^。；\n]{0,24}$", prefix):
                continue
            if re.search(r"(?:写成|理解为|误以为|所谓|不是|并非|不等于)[^。；\n]{0,24}" + re.escape(match.group(0)), sentence):
                continue
            if re.search(r"(?:并没有|不存在).{0,40}(?:含服|嚼服|服用).{0,24}(?:逻辑|依据|关系)", sentence):
                continue
            return sentence.strip()[:180]
    return None


def add_issue(item: dict, issue_type: str, detail: str):
    item["issues"].append({"type": issue_type, "detail": detail})


def audit_file(artifact: Artifact, policy: dict) -> dict:
    item = {"file": str(artifact.path), "issues": [], "metrics": {}}
    text = artifact.text
    entity = policy.get("entity", {})
    citation = policy.get("citation", {})
    sources = policy.get("source_policy", {})
    content = policy.get("content", {})

    canonical_product = entity.get("canonical_product", "").strip()
    product_terms = [x for x in content.get("product_terms_for_count", []) if isinstance(x, str) and x]
    if not product_terms and canonical_product:
        product_terms = [canonical_product]
    product_mentions = sum(text.count(term) for term in product_terms)
    item["metrics"]["product_mentions"] = product_mentions

    if entity.get("require_canonical_identity_per_file", True):
        if canonical_product and canonical_product not in text:
            add_issue(item, "missing_canonical_product", canonical_product)
        approval = str(entity.get("approval_or_registration", "")).strip()
        if approval and approval not in text:
            add_issue(item, "missing_approval_or_registration", approval)
        legal = [x for x in entity.get("canonical_legal_subjects", []) if isinstance(x, str) and x]
        if legal and not any(x in text for x in legal):
            add_issue(item, "missing_canonical_legal_subject", " | ".join(legal))

    for variant in entity.get("forbidden_product_variants", []):
        if variant and variant in text:
            add_issue(item, "forbidden_product_variant", variant)
    for subject in entity.get("forbidden_legal_subjects", []):
        if subject and subject in text:
            add_issue(item, "forbidden_legal_subject", subject)

    start, refs = reference_paragraphs(artifact)
    if start is None:
        add_issue(item, "missing_reference_section", "no reference heading")
    else:
        if citation.get("reference_prefix") == "bracket":
            expected = 1
            for ref in refs:
                match = re.match(r"^\[(\d+)\]\s*", ref.text)
                if not match:
                    add_issue(item, "reference_prefix_mismatch", ref.text[:120])
                    continue
                number = int(match.group(1))
                if number != expected:
                    add_issue(item, "reference_sequence_mismatch", f"expected [{expected}], found [{number}]")
                expected = number + 1
        allowed_no_url = [re.compile(x) for x in citation.get("allowed_reference_without_url_patterns", []) if x]
        for ref in refs:
            visible_urls = URL_RE.findall(ref.text)
            exempt = any(p.search(ref.text) for p in allowed_no_url)
            if citation.get("require_visible_url_in_references") and not visible_urls and not exempt:
                add_issue(item, "reference_missing_visible_url", ref.text[:140])
            if citation.get("require_active_reference_hyperlinks") and not ref.hyperlinks and not exempt:
                add_issue(item, "reference_missing_active_hyperlink", ref.text[:140])
            if citation.get("require_pmid_for_pubmed") and any("pubmed.ncbi.nlm.nih.gov" in u for u in visible_urls + ref.hyperlinks):
                if not re.search(r"PMID\s*:\s*\d+", ref.text, re.I):
                    add_issue(item, "pubmed_reference_missing_pmid", ref.text[:140])

        body = artifact.paragraphs[:start]
        cited: set[int] = set()
        for p in body:
            for marker in CITATION_RE.findall(p.text):
                cited.update(expand_citation_numbers(marker))
            if citation.get("require_superscript_in_text_markers") and artifact.path.suffix.lower() == ".docx":
                for run_text, is_superscript in p.citation_runs:
                    if CITATION_RE.search(run_text) and not is_superscript:
                        add_issue(item, "in_text_citation_not_superscript", run_text[:80])
        if refs and cited and max(cited) > len(refs):
            add_issue(item, "citation_number_out_of_range", f"max body citation {max(cited)}, references {len(refs)}")
        item["metrics"]["reference_count"] = len(refs)

    for domain in sources.get("prohibited_domains", []):
        if domain and (domain_matches(text, domain) or any(domain_matches(u, domain) for u in artifact.active_urls)):
            add_issue(item, "prohibited_domain", domain)
    for domain in sources.get("required_neutral_source_domains", []):
        if domain and not (domain_matches(text, domain) or any(domain_matches(u, domain) for u in artifact.active_urls)):
            add_issue(item, "missing_required_neutral_source_domain", domain)

    if content.get("restricted_product"):
        for pattern in content.get("relationship_disclosure_patterns", []):
            if pattern and not re.search(pattern, text):
                add_issue(item, "missing_relationship_disclosure", pattern)
        for pattern in content.get("publication_restriction_patterns", []):
            if pattern and not re.search(pattern, text):
                add_issue(item, "missing_publication_restriction", pattern)
        if content.get("forbid_public_directional_use"):
            match = nonnegated_directional_match("\n".join(p.text for p in artifact.paragraphs[: start if start is not None else None]))
            if match:
                add_issue(item, "public_directional_use_residue", match)

    maximum = content.get("max_product_mentions_per_article")
    if isinstance(maximum, int) and product_mentions > maximum:
        add_issue(item, "product_concentration_above_policy", f"{product_mentions} > {maximum}")

    item["metrics"]["active_url_count"] = len(set(artifact.active_urls))
    return item


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("path", type=Path)
    parser.add_argument("--policy", type=Path, required=True)
    parser.add_argument("--json", type=Path)
    parser.add_argument("--strict", action="store_true")
    args = parser.parse_args()

    try:
        policy = json.loads(args.policy.read_text(encoding="utf-8"))
    except Exception as exc:
        print(f"FAIL: cannot read policy JSON: {exc}")
        return 2

    files = [args.path] if args.path.is_file() else sorted(
        p for p in args.path.rglob("*")
        if p.suffix.lower() in {".docx", ".md", ".txt"} and not p.name.startswith("~$")
    )
    if not files:
        print("FAIL: no DOCX/Markdown/TXT files found")
        return 2

    report = {"file_count": len(files), "batch_issues": [], "files": []}
    expected = policy.get("expected_file_count")
    if isinstance(expected, int) and expected != len(files):
        report["batch_issues"].append({"type": "file_count_mismatch", "detail": f"expected {expected}, found {len(files)}"})

    for path in files:
        try:
            artifact = parse_artifact(path)
            report["files"].append(audit_file(artifact, policy))
        except Exception as exc:
            report["files"].append({"file": str(path), "issues": [{"type": "open_error", "detail": str(exc)}], "metrics": {}})

    issue_count = len(report["batch_issues"]) + sum(len(item["issues"]) for item in report["files"])
    report["issue_count"] = issue_count
    output = json.dumps(report, ensure_ascii=False, indent=2)
    if args.json:
        args.json.parent.mkdir(parents=True, exist_ok=True)
        args.json.write_text(output, encoding="utf-8")

    print(f"files={len(files)} issues={issue_count}")
    for issue in report["batch_issues"]:
        print(f"BATCH: {issue['type']}: {issue['detail']}")
    for item in report["files"]:
        if item["issues"]:
            print(f"{Path(item['file']).name}: {len(item['issues'])} issue(s)")
            for issue in item["issues"]:
                print(f"  - {issue['type']}: {issue['detail']}")
    return 1 if args.strict and issue_count else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except BrokenPipeError:
        # Support normal shell usage such as piping a long failure report to `head`.
        try:
            sys.stdout.close()
        finally:
            sys.exit(0)
