# -*- coding: utf-8 -*-
"""
services/pharma_optimizer/docx_renderer.py

医药循证 / 医学科普 Word (.docx) 动态排版渲染器
"""

import re
from typing import List, Dict, Any, Union, Optional
import docx
from docx.shared import Inches, Pt, RGBColor
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.enum.table import WD_TABLE_ALIGNMENT, WD_ALIGN_VERTICAL
from docx.opc.constants import RELATIONSHIP_TYPE as RT
from docx.oxml import parse_xml, OxmlElement
from docx.oxml.ns import nsdecls, qn


def _as_text(value: Any) -> str:
    """
    统一把任意值安全地转成字符串。

    关键点：python-docx 的 run.text 会对入参做 `for char in text` 遍历，
    若传入 dict 会遍历出它的 **键名** 并原样拼接，于是文档里出现
    “indextexturl”（即 index + text + url 三个键名）这类怪字符串。
    因此所有写入文档的文本必须先经过本函数。
    """
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, (list, tuple)):
        return " ".join([_as_text(v) for v in value if v not in (None, "")])
    if isinstance(value, dict):
        # 常见的“文本载体”键名，按优先级取
        for key in ("text", "content", "citation", "title", "name", "value", "label"):
            if value.get(key):
                return _as_text(value[key])
        return " ".join([_as_text(v) for v in value.values() if v not in (None, "")])
    return str(value)


class PharmaDocxRenderer:
    """
    医药循证文章/报告 Word 渲染器
    """

    # 视觉色彩定义
    COLOR_PRIMARY = RGBColor(31, 78, 121)  # 主题深蓝 #1F4E79
    COLOR_SECONDARY = RGBColor(46, 117, 182)  # 辅助蓝 #2E75B6
    COLOR_TEXT = RGBColor(51, 51, 51)  # 正文深灰 #333333
    COLOR_MUTED = RGBColor(102, 102, 102)  # 次要文字/文献 #666666
    COLOR_ALERT_TEXT = RGBColor(192, 0, 0)  # 警示红 #C00000

    # XML 属性十六进制颜色
    HEX_PRIMARY = "1F4E79"
    HEX_SECONDARY = "2E75B6"
    HEX_ALERT_BORDER = "D9534F"
    HEX_ALERT_BG = "FFF5F5"
    HEX_BOX_BORDER = "2E75B6"
    HEX_BOX_BG = "F4F7FA"
    HEX_TABLE_HEADER_BG = "1F4E79"
    HEX_TABLE_ZEBRA_BG = "F9FBFD"
    HEX_TABLE_BORDER = "D0D7DE"

    def __init__(self, font_name: str = "微软雅黑", fallback_font: str = "Arial"):
        self.font_name = font_name
        self.fallback_font = fallback_font
        self.doc = docx.Document()
        self._setup_page_layout()

    def _setup_page_layout(self):
        """设置 A4 标准页面边距 (2.54cm / 1.0 inch)"""
        section = self.doc.sections[0]
        section.page_width = Inches(8.27)
        section.page_height = Inches(11.69)
        section.top_margin = Inches(1.0)
        section.bottom_margin = Inches(1.0)
        section.left_margin = Inches(1.0)
        section.right_margin = Inches(1.0)

    def _set_run_font(
            self,
            run,
            size_pt: float = 10.5,
            bold: bool = False,
            italic: bool = False,
            color: Optional[RGBColor] = None,
            font_name: Optional[str] = None
    ):
        """精准绑定中西文字体属性"""
        f_name = font_name or self.font_name
        run.font.name = self.fallback_font
        run.font.size = Pt(size_pt)
        run.bold = bold
        run.italic = italic
        run.font.color.rgb = color if color is not None else self.COLOR_TEXT

        rPr = run._r.get_or_add_rPr()
        rFonts = parse_xml(
            f'<w:rFonts {nsdecls("w")} w:ascii="{self.fallback_font}" '
            f'w:hAnsi="{self.fallback_font}" w:eastAsia="{f_name}" w:cs="{f_name}"/>'
        )
        rPr.append(rFonts)

    def _add_hyperlink(self, paragraph, url: str, text: str = "", size_pt: float = 9):
        """在段落中插入一个真实可点击的外部超链接"""
        url = _as_text(url).strip()
        if not url:
            return None
        text = _as_text(text).strip() or url

        r_id = paragraph.part.relate_to(url, RT.HYPERLINK, is_external=True)
        hyperlink = OxmlElement("w:hyperlink")
        hyperlink.set(qn("r:id"), r_id)

        new_run = OxmlElement("w:r")
        rPr = OxmlElement("w:rPr")
        u = OxmlElement("w:u")
        u.set(qn("w:val"), "single")
        rPr.append(u)
        color = OxmlElement("w:color")
        color.set(qn("w:val"), self.HEX_SECONDARY)
        rPr.append(color)
        sz = OxmlElement("w:sz")
        sz.set(qn("w:val"), str(int(size_pt * 2)))
        rPr.append(sz)
        new_run.append(rPr)

        t = OxmlElement("w:t")
        t.set(qn("xml:space"), "preserve")
        t.text = text
        new_run.append(t)

        hyperlink.append(new_run)
        paragraph._p.append(hyperlink)
        return hyperlink

    def _add_styled_runs(self, paragraph, text: str, default_size: float = 10.5,
                         default_color: Optional[RGBColor] = None):
        """解析行内格式（支持 **粗体** 和 文献引用标注）"""
        if default_color is None:
            default_color = self.COLOR_TEXT

        text = _as_text(text)
        tokens = re.split(r'(\*\*.*?\*\*)', text)
        for token in tokens:
            if not token:
                continue
            if token.startswith('**') and token.endswith('**'):
                inner_text = token[2:-2]
                run = paragraph.add_run(inner_text)
                self._set_run_font(run, size_pt=default_size, bold=True, color=default_color)
            else:
                ref_parts = re.split(r'(\[\d+(?:[–,\s\d]+)?\])', token)
                for part in ref_parts:
                    if not part:
                        continue
                    if re.match(r'^\[\d+(?:[–,\s\d]+)?\]$', part):
                        run = paragraph.add_run(part)
                        self._set_run_font(run, size_pt=default_size * 0.95, bold=False, color=self.COLOR_SECONDARY)
                    else:
                        run = paragraph.add_run(part)
                        self._set_run_font(run, size_pt=default_size, bold=False, color=default_color)

    # ---------------- 基础排版组件 ----------------

    def add_title(self, text: str):
        """文档大标题"""
        p = self.doc.add_paragraph()
        p.alignment = WD_ALIGN_PARAGRAPH.LEFT
        p.paragraph_format.space_before = Pt(0)
        p.paragraph_format.space_after = Pt(12)
        p.paragraph_format.line_spacing = 1.3
        p.paragraph_format.keep_with_next = True

        run = p.add_run(_as_text(text))
        self._set_run_font(run, size_pt=18, bold=True, color=self.COLOR_PRIMARY)
        return p

    def add_lead_paragraph(self, text: str):
        """导语/核心摘要段落"""
        p = self.doc.add_paragraph()
        p.paragraph_format.space_before = Pt(4)
        p.paragraph_format.space_after = Pt(10)
        p.paragraph_format.line_spacing = 1.4
        self._add_styled_runs(p, text, default_size=11, default_color=self.COLOR_TEXT)
        return p

    def add_heading_1(self, text: str):
        """一级章节标题 (14pt 加粗 主题深蓝)"""
        p = self.doc.add_paragraph()
        p.paragraph_format.space_before = Pt(16)
        p.paragraph_format.space_after = Pt(6)
        p.paragraph_format.keep_with_next = True

        run = p.add_run(_as_text(text))
        self._set_run_font(run, size_pt=14, bold=True, color=self.COLOR_PRIMARY)
        return p

    def add_heading_2(self, text: str):
        """二级章节标题 (12pt 加粗 辅助蓝)"""
        p = self.doc.add_paragraph()
        p.paragraph_format.space_before = Pt(12)
        p.paragraph_format.space_after = Pt(4)
        p.paragraph_format.keep_with_next = True

        run = p.add_run(_as_text(text))
        self._set_run_font(run, size_pt=12, bold=True, color=self.COLOR_SECONDARY)
        return p

    def add_heading_3(self, text: str):
        """三级章节标题 (11pt 加粗 正文深灰)"""
        p = self.doc.add_paragraph()
        p.paragraph_format.space_before = Pt(8)
        p.paragraph_format.space_after = Pt(3)
        p.paragraph_format.keep_with_next = True

        run = p.add_run(_as_text(text))
        self._set_run_font(run, size_pt=11, bold=True, color=self.COLOR_TEXT)
        return p

    def add_body_paragraph(self, text: str):
        """正文段落 (10.5pt, 1.35倍行距, 段前2pt, 段后6pt)"""
        p = self.doc.add_paragraph()
        p.paragraph_format.space_before = Pt(2)
        p.paragraph_format.space_after = Pt(6)
        p.paragraph_format.line_spacing = 1.35
        self._add_styled_runs(p, text, default_size=10.5, default_color=self.COLOR_TEXT)
        return p

    def add_bullet_item(self, text: str, prefix: str = "• "):
        """项目符号列表"""
        p = self.doc.add_paragraph()
        p.paragraph_format.left_indent = Inches(0.25)
        p.paragraph_format.space_before = Pt(1)
        p.paragraph_format.space_after = Pt(3)
        p.paragraph_format.line_spacing = 1.3

        run_bullet = p.add_run(prefix)
        self._set_run_font(run_bullet, size_pt=10.5, bold=True, color=self.COLOR_SECONDARY)

        self._add_styled_runs(p, text, default_size=10.5, default_color=self.COLOR_TEXT)
        return p

    def add_callout_box(
            self,
            items: Union[List[str], str],
            title: Optional[str] = None,
            is_alert: bool = False
    ):
        """高亮卡片 / 警示框（左侧粗单边框，浅色填充，舒适内边距）"""
        if isinstance(items, (str, dict)):
            items = [items]

        table = self.doc.add_table(rows=1, cols=1)
        table.alignment = WD_TABLE_ALIGNMENT.CENTER
        table.autofit = False
        table.columns[0].width = Inches(6.27)

        cell = table.cell(0, 0)
        tcPr = cell._tc.get_or_add_tcPr()

        bg_color = self.HEX_ALERT_BG if is_alert else self.HEX_BOX_BG
        border_color = self.HEX_ALERT_BORDER if is_alert else self.HEX_BOX_BORDER

        # 背景底色
        shd = parse_xml(f'<w:shd {nsdecls("w")} w:fill="{bg_color}"/>')
        tcPr.append(shd)

        # 仅左侧粗边框 (24 = 3pt)
        borders = parse_xml(f'''<w:tcBorders {nsdecls("w")}>
            <w:top w:val="none"/>
            <w:left w:val="single" w:sz="24" w:space="0" w:color="{border_color}"/>
            <w:bottom w:val="none"/>
            <w:right w:val="none"/>
        </w:tcBorders>''')
        tcPr.append(borders)

        # 内边距
        tcMar = parse_xml(
            f'<w:tcMar {nsdecls("w")}>'
            f'<w:top w:w="140" w:type="dxa"/>'
            f'<w:bottom w:w="140" w:type="dxa"/>'
            f'<w:left w:w="200" w:type="dxa"/>'
            f'<w:right w:w="200" w:type="dxa"/>'
            f'</w:tcMar>'
        )
        tcPr.append(tcMar)

        p = cell.paragraphs[0]
        p.paragraph_format.space_before = Pt(2)
        p.paragraph_format.space_after = Pt(4)
        p.paragraph_format.line_spacing = 1.3

        if title:
            run_title = p.add_run(f"【{title}】\n")
            title_color = self.COLOR_ALERT_TEXT if is_alert else self.COLOR_PRIMARY
            self._set_run_font(run_title, size_pt=11, bold=True, color=title_color)

        items = [_as_text(it) for it in items]
        for i, item in enumerate(items):
            if i > 0 or title:
                p = cell.add_paragraph()
                p.paragraph_format.space_before = Pt(3)
                p.paragraph_format.space_after = Pt(3)
                p.paragraph_format.line_spacing = 1.3

            # 区分键值对前缀（如 "💊 适应证："）
            if "：" in item:
                parts = item.split("：", 1)
                r_prefix = p.add_run(parts[0] + "：")
                prefix_color = self.COLOR_ALERT_TEXT if is_alert else self.COLOR_PRIMARY
                self._set_run_font(r_prefix, size_pt=10.5, bold=True, color=prefix_color)
                self._add_styled_runs(p, parts[1], default_size=10.5, default_color=self.COLOR_TEXT)
            elif ": " in item:
                parts = item.split(": ", 1)
                r_prefix = p.add_run(parts[0] + ": ")
                prefix_color = self.COLOR_ALERT_TEXT if is_alert else self.COLOR_PRIMARY
                self._set_run_font(r_prefix, size_pt=10.5, bold=True, color=prefix_color)
                self._add_styled_runs(p, parts[1], default_size=10.5, default_color=self.COLOR_TEXT)
            else:
                self._add_styled_runs(p, item, default_size=10.5, default_color=self.COLOR_TEXT)

        p_after = self.doc.add_paragraph()
        p_after.paragraph_format.space_before = Pt(0)
        p_after.paragraph_format.space_after = Pt(6)
        p_after.paragraph_format.line_spacing = 1.0

    def add_table(
            self,
            headers: List[str],
            rows: List[List[str]],
            col_widths: Optional[List[float]] = None,
            alignments: Optional[List[WD_ALIGN_PARAGRAPH]] = None
    ):
        """专业数据/场景对照表格（深蓝表头、斑马纹交替行、微边框）"""
        table = self.doc.add_table(rows=len(rows) + 1, cols=len(headers))
        table.alignment = WD_TABLE_ALIGNMENT.CENTER
        table.autofit = False

        total_width = 6.27
        if not col_widths:
            col_widths = [total_width / len(headers)] * len(headers)

        # 表头
        hdr_cells = table.rows[0].cells
        for idx, text in enumerate(headers):
            cell = hdr_cells[idx]
            cell.width = Inches(col_widths[idx])
            cell.vertical_alignment = WD_ALIGN_VERTICAL.CENTER

            tcPr = cell._tc.get_or_add_tcPr()
            shd = parse_xml(f'<w:shd {nsdecls("w")} w:fill="{self.HEX_TABLE_HEADER_BG}"/>')
            tcPr.append(shd)

            tcMar = parse_xml(
                f'<w:tcMar {nsdecls("w")}><w:top w:w="120" w:type="dxa"/><w:bottom w:w="120" w:type="dxa"/><w:left w:w="140" w:type="dxa"/><w:right w:w="140" w:type="dxa"/></w:tcMar>')
            tcPr.append(tcMar)

            p = cell.paragraphs[0]
            p.alignment = alignments[idx] if alignments else WD_ALIGN_PARAGRAPH.LEFT
            p.paragraph_format.space_before = Pt(3)
            p.paragraph_format.space_after = Pt(3)

            run = p.add_run(_as_text(text))
            self._set_run_font(run, size_pt=10, bold=True, color=RGBColor(255, 255, 255))

        # 数据行
        for r_idx, row_data in enumerate(rows):
            row_cells = table.rows[r_idx + 1].cells
            is_even = (r_idx % 2 == 1)
            row_bg = self.HEX_TABLE_ZEBRA_BG if is_even else "FFFFFF"

            for c_idx, cell_value in enumerate(row_data):
                cell = row_cells[c_idx]
                cell.width = Inches(col_widths[c_idx])
                cell.vertical_alignment = WD_ALIGN_VERTICAL.CENTER

                tcPr = cell._tc.get_or_add_tcPr()
                if row_bg != "FFFFFF":
                    shd = parse_xml(f'<w:shd {nsdecls("w")} w:fill="{row_bg}"/>')
                    tcPr.append(shd)

                borders = parse_xml(f'''<w:tcBorders {nsdecls("w")}>
                    <w:top w:val="single" w:sz="4" w:space="0" w:color="{self.HEX_TABLE_BORDER}"/>
                    <w:left w:val="none"/>
                    <w:bottom w:val="single" w:sz="4" w:space="0" w:color="{self.HEX_TABLE_BORDER}"/>
                    <w:right w:val="none"/>
                </w:tcBorders>''')
                tcPr.append(borders)

                tcMar = parse_xml(
                    f'<w:tcMar {nsdecls("w")}><w:top w:w="100" w:type="dxa"/><w:bottom w:w="100" w:type="dxa"/><w:left w:w="140" w:type="dxa"/><w:right w:w="140" w:type="dxa"/></w:tcMar>')
                tcPr.append(tcMar)

                p = cell.paragraphs[0]
                p.alignment = alignments[c_idx] if alignments else WD_ALIGN_PARAGRAPH.LEFT
                p.paragraph_format.space_before = Pt(2)
                p.paragraph_format.space_after = Pt(2)
                p.paragraph_format.line_spacing = 1.25

                self._add_styled_runs(p, str(cell_value), default_size=9.5, default_color=self.COLOR_TEXT)

        p_after = self.doc.add_paragraph()
        p_after.paragraph_format.space_before = Pt(0)
        p_after.paragraph_format.space_after = Pt(6)

    def add_faq_item(self, question: str, answer: str):
        """问答对模块（Q/A 醒目样式）"""
        q_clean = _as_text(question).replace("Q：", "").replace("Q: ", "").strip()
        a_clean = _as_text(answer).replace("A：", "").replace("A: ", "").strip()

        p_q = self.doc.add_paragraph()
        p_q.paragraph_format.space_before = Pt(8)
        p_q.paragraph_format.space_after = Pt(2)
        p_q.paragraph_format.keep_with_next = True

        r_q_tag = p_q.add_run("Q：")
        self._set_run_font(r_q_tag, size_pt=10.5, bold=True, color=self.COLOR_PRIMARY)

        r_q_txt = p_q.add_run(q_clean)
        self._set_run_font(r_q_txt, size_pt=10.5, bold=True, color=self.COLOR_PRIMARY)

        p_a = self.doc.add_paragraph()
        p_a.paragraph_format.space_before = Pt(1)
        p_a.paragraph_format.space_after = Pt(6)
        p_a.paragraph_format.line_spacing = 1.35

        r_a_tag = p_a.add_run("A：")
        self._set_run_font(r_a_tag, size_pt=10.5, bold=True, color=self.COLOR_SECONDARY)

        self._add_styled_runs(p_a, a_clean, default_size=10.5, default_color=self.COLOR_TEXT)

    def add_reference_item(self, ref: Union[str, Dict[str, Any]], auto_index: Optional[int] = None):
        """
        参考文献条目（悬挂缩进、9pt 次级灰）

        兼容两种入参：
          - 字符串： "[1] 作者. 题名. 期刊. 年."
          - 字典  ： {"index":1, "text":"作者. 题名. 期刊. 年.", "url":"https://..."}
            （steps.py 第 8 步 _ARTICLE_SCHEMA 产出的就是这种字典）
        """
        text, url = self._split_reference(ref, auto_index)
        if not text and not url:
            return None

        p = self.doc.add_paragraph()
        p.paragraph_format.left_indent = Inches(0.3)
        p.paragraph_format.first_line_indent = Inches(-0.3)
        p.paragraph_format.space_before = Pt(1)
        p.paragraph_format.space_after = Pt(3)
        p.paragraph_format.line_spacing = 1.2

        if text:
            run = p.add_run(text)
            self._set_run_font(run, size_pt=9, bold=False, color=self.COLOR_MUTED)

        # 引文本身已含网址（如临床试验注册记录的 [EB/OL] 引文）时不再重复附链接
        if url and url not in (text or ""):
            sep = p.add_run("  " if text else "")
            self._set_run_font(sep, size_pt=9, bold=False, color=self.COLOR_MUTED)
            self._add_hyperlink(p, url, url, size_pt=9)
        return p

    @staticmethod
    def _split_reference(ref: Union[str, Dict[str, Any]], auto_index: Optional[int] = None):
        """把一条参考文献拆成 (正文文本, URL)，兼容字符串与多种字典字段命名"""
        if isinstance(ref, str):
            body = ref.strip()
            if body and auto_index not in (None, "") and not re.match(r'^\s*[\[\(]?\d+[\]\)]', body):
                body = f"[{auto_index}] {body}"
            return body, ""

        if not isinstance(ref, dict):
            return _as_text(ref).strip(), ""

        url = ""
        for key in ("url", "link", "doi_url", "sourceUrl", "href"):
            if ref.get(key):
                url = _as_text(ref[key]).strip()
                break

        body = ""
        for key in ("text", "citation", "content", "reference", "title", "name"):
            if ref.get(key):
                body = _as_text(ref[key]).strip()
                break

        # 元数据式条目（title/author/journal/year 分列）时拼成引文串
        if body and not ref.get("text") and not ref.get("citation"):
            extra = [
                _as_text(ref.get("author") or ref.get("authors")),
                _as_text(ref.get("journal") or ref.get("source")),
                _as_text(ref.get("year") or ref.get("pubYear")),
            ]
            extra_str = ". ".join([e for e in extra if e])
            if extra_str:
                body = f"{body}. {extra_str}"

        doi = _as_text(ref.get("doi_or_pmid") or ref.get("doi") or ref.get("pmid")).strip()
        if doi and doi not in body:
            body = f"{body} {doi}".strip()

        idx = ref.get("index") if ref.get("index") not in (None, "") else auto_index
        if idx not in (None, "") and body and not re.match(r'^\s*[\[\(]?\d+[\]\)]', body):
            body = f"[{idx}] {body}"

        return body.strip(), url

    # ---------------- 动态数据渲染器 ----------------

    @staticmethod
    def _normalize_article_data(data: Dict[str, Any]) -> Dict[str, Any]:
        """
        兼容 steps.py 第 8 步 _ARTICLE_SCHEMA 的字段命名：
          lead_answer -> lead;  boundary_box -> alert_box;
          decision_table -> 末尾章节表格;  conclusion -> 结论章节。
        不改变已符合渲染器约定的字段。
        """
        if not isinstance(data, dict):
            return {}

        d = dict(data)

        # 导语
        if not d.get("lead") and d.get("lead_answer"):
            d["lead"] = d["lead_answer"]

        # 边界提示框
        if not d.get("alert_box") and isinstance(d.get("boundary_box"), dict):
            bb = d["boundary_box"]
            items = []
            if bb.get("emergency"):
                items.append(f"急救边界：{_as_text(bb['emergency'])}")
            if bb.get("product"):
                items.append(f"产品边界：{_as_text(bb['product'])}")
            if items:
                d["alert_box"] = {"title": "重要边界提示", "items": items, "is_alert": True}

        sections = list(d.get("sections") or [])

        # 决策表（顶层 decision_table）作为独立章节追加
        dt = d.get("decision_table")
        if isinstance(dt, dict) and dt.get("needed") and dt.get("headers") and dt.get("rows"):
            sections.append({
                "heading": _as_text(dt.get("caption")) or "决策对照表",
                "level": 1,
                "table": {"headers": dt.get("headers", []), "rows": dt.get("rows", [])},
            })

        # 结论
        if d.get("conclusion"):
            sections.append({
                "heading": "结论",
                "level": 1,
                "paragraphs": [_as_text(d["conclusion"])],
            })

        d["sections"] = sections
        return d

    def render_structured_data(self, data: Dict[str, Any]) -> docx.Document:
        """
        动态解析业务字典数据并生成排版文档
        """
        data = self._normalize_article_data(data)

        # 1. 标题
        if data.get("title"):
            self.add_title(data["title"])

        # 2. 导语 / 核心摘要
        if data.get("lead"):
            self.add_lead_paragraph(data["lead"])

        # 3. 顶部警示框 (可选)
        if data.get("alert_box"):
            ab = data["alert_box"]
            self.add_callout_box(
                items=ab.get("items", []),
                title=ab.get("title", "重要边界提示"),
                is_alert=ab.get("is_alert", True)
            )

        # 4. 正文章节
        for sec in data.get("sections", []):
            if sec.get("heading"):
                level = sec.get("level", 1)
                if level == 1:
                    self.add_heading_1(sec["heading"])
                elif level == 2:
                    self.add_heading_2(sec["heading"])
                else:
                    self.add_heading_3(sec["heading"])

            for p_text in sec.get("paragraphs", []):
                self.add_body_paragraph(p_text)

            for b_text in sec.get("bullets", []):
                self.add_bullet_item(b_text)

            if sec.get("callout"):
                cb = sec["callout"]
                self.add_callout_box(
                    items=cb.get("items", []),
                    title=cb.get("title"),
                    is_alert=cb.get("is_alert", False)
                )

            if sec.get("table"):
                tb = sec["table"]
                self.add_table(
                    headers=tb.get("headers", []),
                    rows=tb.get("rows", []),
                    col_widths=tb.get("col_widths")
                )

        # 5. FAQ 问答
        if data.get("faqs"):
            self.add_heading_1(data.get("faq_title", "常见问题"))
            for faq in data["faqs"]:
                q = faq.get("question") or faq.get("q", "")
                a = faq.get("answer") or faq.get("a", "")
                self.add_faq_item(q, a)

        # 6. 免责声明 / 品牌支持卡片
        if data.get("disclaimer"):
            disc = data["disclaimer"]
            if isinstance(disc, dict):
                self.add_callout_box(
                    items=disc.get("items", []),
                    title=disc.get("title", "声明与说明"),
                    is_alert=disc.get("is_alert", False)
                )
            elif isinstance(disc, list):
                self.add_callout_box(items=disc, title="声明与说明", is_alert=False)

        # 7. 参考文献列表
        if data.get("references"):
            self.add_heading_1(data.get("ref_title", "参考文献"))
            for i, ref in enumerate(data["references"], start=1):
                self.add_reference_item(ref, auto_index=i)

        return self.doc

    def save(self, output_path: str):
        """保存文档至指定路径"""
        self.doc.save(output_path)
        return output_path


def render_styled_document(
        content_data: Union[Dict[str, Any], str],
        output_path: str = "output.docx",
        font_name: str = "微软雅黑"
) -> str:
    """
    统一渲染入口函数

    :param content_data: 结构化数据字典，或者结构化文章纯文本
    :param output_path: 目标 Word 文件输出路径 (.docx)
    :param font_name: 中文字体名称 (默认为 '微软雅黑')
    :return: 输出文件路径
    """
    renderer = PharmaDocxRenderer(font_name=font_name)

    if isinstance(content_data, dict):
        renderer.render_structured_data(content_data)
    else:
        _render_plain_text(renderer, content_data)

    renderer.save(output_path)
    return output_path


def _render_plain_text(renderer: PharmaDocxRenderer, text: str):
    """自动解析器：从纯文本/Markdown段落中识别结构"""
    lines = [line.strip() for line in text.strip().split('\n') if line.strip()]
    if not lines:
        return

    renderer.add_title(lines[0])

    in_ref_mode = False
    pending_q = None

    for line in lines[1:]:
        if line in ["参考文献", "参考资料", "References", "## 参考文献", "# 参考文献"]:
            in_ref_mode = True
            renderer.add_heading_1("参考文献")
            continue

        if in_ref_mode:
            renderer.add_reference_item(line)
            continue

        if line.startswith("Q：") or line.startswith("Q: ") or line.startswith("**Q："):
            pending_q = line
            continue
        elif (line.startswith("A：") or line.startswith("A: ") or line.startswith("**A：")) and pending_q:
            renderer.add_faq_item(pending_q, line)
            pending_q = None
            continue

        if re.match(r'^(#+\s+|\d+[、\.\s]|第[一二三四五六七八九十]+[、\s])', line):
            clean_title = re.sub(r'^#+\s*', '', line)
            renderer.add_heading_1(clean_title)
            continue

        if line.startswith("- ") or line.startswith("• ") or line.startswith("* "):
            renderer.add_bullet_item(line[2:])
            continue

        renderer.add_body_paragraph(line)