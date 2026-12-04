# -*- coding: utf-8 -*-
"""
临时选题方向（在对话里定的方向）：按 config.TOPIC_DIRECTIONS 的格式校验和整理。

一个临时方向和 config.py 里的预设方向字段完全相同：
    code / aliases / definition / evidence_focus / core_feature / anchors /
    search_terms / freshness / target_cards / article_focus
校验通过后存进 MongoDB（direction_store.py），之后各调度进程按名称解析时，
预设方向找不到就会找到它，用法和预设方向完全一样。

本模块是纯函数，不连数据库：预设方向、补卡上限、已有的临时方向都由调用方传入。
"""
import hashlib
import json
import re
from typing import Any, Dict, List, Optional, Tuple

# 与 config.py 里 TOPIC_DIRECTIONS 字段说明一致的顺序
FIELD_ORDER = ["code", "article_focus", "aliases", "definition", "evidence_focus", "core_feature",
               "anchors", "search_terms", "freshness", "target_cards"]
FRESHNESS_VALUES = ["oneDay", "oneWeek", "oneMonth", "oneYear", "noLimit"]
RUN_ID_SEPARATOR = "__"  # 与 services/topic_direction.py 一致：执行单元 ID = {卡片批次}__{code}

_CODE = re.compile(r"^[A-Za-z0-9_]{2,40}$")
_ARTICLE_FOCUS_PUNCT = re.compile(r"[，。；：、,.;:！？!?（）()\[\]【】「」“”\"'/\\|<>《》\s]")
_CONTROL = re.compile(r"[\x00-\x1f\x7f]")

LIMITS = {
    "name": 30, "alias": 30, "aliases": 10, "definition": 600, "evidence_focus": 600, "core_feature": 300,
    "anchor": 100, "anchors_min": 3, "anchors_recommended": 5, "anchors_max": 15,
    "search_term": 40, "search_terms_max": 15, "search_terms_recommended": 3, "article_focus": 12,
}


def norm(text: Optional[str]) -> str:
    """方向名比对用：去掉所有空白（含全角空格），与 services/topic_direction._norm 一致"""
    return re.sub(r"\s+", "", (text or "").replace("　", " ")).strip()


def _text(value: Any) -> str:
    return value.strip() if isinstance(value, str) else ""


def _text_list(value: Any) -> Optional[List[str]]:
    """字符串数组：去空去重保序；不是数组返回 None。也接受用逗号、顿号或换行分隔的一段文字。"""
    if isinstance(value, str):
        value = [part for part in re.split(r"[\n,，、;；]+", value)]
    if not isinstance(value, list):
        return None
    out: List[str] = []
    for item in value:
        if not isinstance(item, str):
            return None
        item = item.strip()
        if item and item not in out:
            out.append(item)
    return out


def unwrap_direction(raw: Any) -> Tuple[Optional[str], Optional[Dict[str, Any]]]:
    """
    接受两种写法：
      {"name": "方向名", "config": {...}}           —— 工具参数的写法
      {"方向名": {...}}                              —— 直接粘贴 TOPIC_DIRECTIONS 里的一项
    """
    if not isinstance(raw, dict):
        return None, None
    if "name" in raw or "config" in raw:
        return (_text(raw.get("name")) or None), (raw.get("config") if isinstance(raw.get("config"), dict) else None)
    if len(raw) == 1:
        (name, cfg), = raw.items()
        if isinstance(cfg, dict):
            return (_text(name) or None), cfg
    return None, None


def auto_code(name: str) -> str:
    """没给 code 时按名称生成：c_ + 名称哈希前 8 位（稳定，同名得到同一个 code）"""
    return "c_" + hashlib.sha1(norm(name).encode("utf-8")).hexdigest()[:8]


def canonical(name: str, cfg: Dict[str, Any]) -> str:
    return json.dumps({"name": name, "config": cfg}, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def confirm_token(name: str, cfg: Dict[str, Any]) -> str:
    """确认码：整理后的配置内容的指纹。内容改了一个字，确认码就变了，必须重新确认。"""
    return hashlib.sha256(canonical(name, cfg).encode("utf-8")).hexdigest()[:16]


def python_snippet(name: str, cfg: Dict[str, Any]) -> str:
    """生成可以直接粘进 config.py TOPIC_DIRECTIONS 的一项（以后想把它变成预设方向时用）"""
    dump = lambda v: json.dumps(v, ensure_ascii=False)  # noqa: E731 字符串、数组、整数的 JSON 写法就是合法的 Python
    lines = [f"    {dump(name)}: {{"]
    for key in FIELD_ORDER:
        if key not in cfg:
            continue
        value = cfg[key]
        if isinstance(value, list) and key in ("anchors", "search_terms") and value:
            lines.append(f'        "{key}": [')
            lines.extend(f"            {dump(item)}," for item in value)
            lines.append("        ],")
        else:
            lines.append(f'        "{key}": {dump(value)},')
    lines.append("    },")
    return "\n".join(lines)


def summary_zh(name: str, cfg: Dict[str, Any]) -> str:
    """给用户确认用的中文摘要"""
    anchors = "\n".join(f"  {i}. {a}" for i, a in enumerate(cfg.get("anchors") or [], 1))
    aliases = "、".join(cfg.get("aliases") or []) or "（无）"
    return "\n".join([
        f"方向名称：{name}（code：{cfg['code']}；别名：{aliases}）",
        f"方向定义：{cfg['definition']}",
        f"证据落点：{cfg['evidence_focus']}",
        f"核心特征：{cfg.get('core_feature') or '（未填，出题时按方向定义）'}",
        f"微靶点锚点（{len(cfg.get('anchors') or [])} 个，每个标题选一个不同的锚点）：",
        anchors,
        f"检索词（{len(cfg.get('search_terms') or [])} 个）：{'、'.join(cfg.get('search_terms') or [])}",
        f"博查时效：{cfg['freshness']}；目标卡数：{cfg['target_cards']}；Word 优化论述中心：{cfg.get('article_focus') or '（默认）'}",
    ])


def check_direction(raw: Any, *, presets: Dict[str, Dict[str, Any]], max_cards: int,
                    existing_custom: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """
    校验并整理一个临时方向。

    :param raw: {"name":..., "config": {...}} 或 {"方向名": {...}}
    :param presets: config.TOPIC_DIRECTIONS
    :param max_cards: config.DIRECTION_FALLBACK_MAX_CARDS（单次补卡上限）
    :param existing_custom: 已存的同名临时方向（{"name", "config", "version"}），用来提示「会覆盖」
    :return: {ok, name, config, errors[{field, message}], warnings[...], confirm_token, summary, python_snippet, replaces}
    """
    errors: List[Dict[str, str]] = []
    warnings: List[str] = []
    err = lambda field, message: errors.append({"field": field, "message": message})  # noqa: E731

    name, cfg = unwrap_direction(raw)
    if cfg is None:
        err("config", "方向配置应写成 {\"name\": \"方向名\", \"config\": {…TOPIC_DIRECTIONS 的字段…}}，或直接粘贴 {\"方向名\": {…}}。")
        return {"ok": False, "name": name, "config": None, "errors": errors, "warnings": warnings}

    unknown = [key for key in cfg if key not in FIELD_ORDER]
    if unknown:
        err("config", f"不认识的字段：{'、'.join(unknown)}。可用字段：{'、'.join(FIELD_ORDER)}。")

    preset_names = {norm(n): n for n in presets}
    preset_aliases = {norm(a): n for n, c in presets.items() for a in ((c or {}).get("aliases") or [])}
    preset_codes = {(c or {}).get("code"): n for n, c in presets.items()}

    # 名称
    if not name:
        err("name", "方向名称必填。")
    else:
        if len(name) > LIMITS["name"] or _CONTROL.search(name) or RUN_ID_SEPARATOR in name:
            err("name", f"方向名称最多 {LIMITS['name']} 个字，不能含「__」和控制字符。")
        hit = preset_names.get(norm(name)) or preset_aliases.get(norm(name))
        if hit:
            err("name", f"「{name}」和预设方向「{hit}」重名。要用预设方向就直接传 direction=「{hit}」；要改它，给临时方向起个新名字（例如「{hit}·补充」）。")

    out: Dict[str, Any] = {}

    # code
    code = _text(cfg.get("code")) or (auto_code(name) if name else "")
    if code and (not _CODE.match(code) or RUN_ID_SEPARATOR in code):
        err("code", "code 只能是 2–40 位字母、数字、下划线，且不能含「__」（它是执行单元 ID 的分隔符）。")
    elif code in preset_codes:
        err("code", f"code「{code}」已被预设方向「{preset_codes[code]}」使用，换一个。")
    out["code"] = code

    # 别名
    aliases = _text_list(cfg.get("aliases", []))
    if aliases is None:
        err("aliases", "aliases 应是字符串数组。")
        aliases = []
    if len(aliases) > LIMITS["aliases"] or any(len(a) > LIMITS["alias"] for a in aliases):
        err("aliases", f"别名最多 {LIMITS['aliases']} 个，每个最多 {LIMITS['alias']} 个字。")
    for alias in aliases:
        hit = preset_names.get(norm(alias)) or preset_aliases.get(norm(alias))
        if hit:
            err("aliases", f"别名「{alias}」和预设方向「{hit}」冲突。")
    aliases = [a for a in aliases if norm(a) != norm(name)]
    if aliases:
        out["aliases"] = aliases

    # 定义、证据落点、核心特征
    for key, label, required in (("definition", "方向定义", True), ("evidence_focus", "证据落点", True),
                                 ("core_feature", "核心特征", False)):
        value = _text(cfg.get(key))
        if not value:
            if required:
                err(key, f"{label}（{key}）必填。")
            continue
        if len(value) > LIMITS[key]:
            err(key, f"{label}最多 {LIMITS[key]} 个字。")
        out[key] = value
    if "core_feature" not in out:
        warnings.append("没有填核心特征（core_feature）：出题时只能按方向定义，标题容易泛。建议补一句「标题必须体现的特征」。")
    focus = out.get("evidence_focus", "")
    if focus and not re.search(r"只能|仅|不得|不能|不涉及|禁止|限于", focus):
        warnings.append("证据落点里没有写边界（如「只能围绕…；不得…」）。落点是卡片生成的最高优先级规则，写清不能越界到哪里效果更好。")

    # 微靶点锚点
    anchors = _text_list(cfg.get("anchors"))
    if anchors is None:
        err("anchors", "anchors 应是字符串数组。")
        anchors = []
    if len(anchors) < LIMITS["anchors_min"]:
        err("anchors", f"微靶点锚点至少 {LIMITS['anchors_min']} 个：每个标题选一个不同的锚点，锚点太少同一批标题会扎堆在同一类切入点。")
    elif len(anchors) < LIMITS["anchors_recommended"]:
        warnings.append(f"只有 {len(anchors)} 个锚点。预设方向一般 7–8 个，目标卡数较多时建议补到 {LIMITS['anchors_recommended']} 个以上。")
    if len(anchors) > LIMITS["anchors_max"] or any(len(a) > LIMITS["anchor"] for a in anchors):
        err("anchors", f"锚点最多 {LIMITS['anchors_max']} 个，每个最多 {LIMITS['anchor']} 个字。")
    out["anchors"] = anchors

    # 检索词
    terms = _text_list(cfg.get("search_terms"))
    if terms is None:
        err("search_terms", "search_terms 应是字符串数组。")
        terms = []
    if not terms:
        err("search_terms", "检索词（search_terms）至少 1 个：M1 博查检索和 M2 文献库检索都用它。")
    elif len(terms) < LIMITS["search_terms_recommended"]:
        warnings.append(f"只有 {len(terms)} 个检索词，采集到的素材可能偏少；预设方向一般 6 个左右。")
    if len(terms) > LIMITS["search_terms_max"] or any(len(t) > LIMITS["search_term"] for t in terms):
        err("search_terms", f"检索词最多 {LIMITS['search_terms_max']} 个，每个最多 {LIMITS['search_term']} 个字。")
    out["search_terms"] = terms

    # 时效
    freshness = _text(cfg.get("freshness")) or "oneYear"
    if freshness not in FRESHNESS_VALUES:
        err("freshness", f"freshness 只能是 {' / '.join(FRESHNESS_VALUES)}。")
    out["freshness"] = freshness

    # 目标卡数
    target = cfg.get("target_cards", 10)
    if isinstance(target, str) and target.strip().isdigit():
        target = int(target.strip())
    if isinstance(target, bool) or not isinstance(target, int) or target < 0:
        err("target_cards", "target_cards 应是不小于 0 的整数（0 表示素材不够也不兜底出题）。")
        target = 0
    elif target > max_cards:
        err("target_cards", f"target_cards 最多 {max_cards}（DIRECTION_FALLBACK_MAX_CARDS，单次补卡上限）。")
    out["target_cards"] = target

    # Word 优化论述中心
    article_focus = _text(cfg.get("article_focus"))
    if not article_focus and name and len(name) <= LIMITS["article_focus"] and not _ARTICLE_FOCUS_PUNCT.search(name):
        article_focus = name
        warnings.append(f"没有填论述中心（article_focus），默认用方向名「{name}」。")
    if not article_focus:
        warnings.append("没有填论述中心（article_focus），方向名也不能直接当论述中心：Word 自动优化会用默认论述中心"
                        "（AUTO_ARTICLE_DEFAULT_FOCUS）。批次要做 Word 优化的话，补一个不超过 12 个字的名词短语。")
    if article_focus:
        if len(article_focus) > LIMITS["article_focus"] or _ARTICLE_FOCUS_PUNCT.search(article_focus):
            err("article_focus", f"论述中心（article_focus）必须是一个简短名词短语（不超过 {LIMITS['article_focus']} 个字、不带标点），不能写成证据落点那样的长句。")
        out["article_focus"] = article_focus

    # 按 FIELD_ORDER 排好
    cfg_out = {key: out[key] for key in FIELD_ORDER if key in out}
    result: Dict[str, Any] = {"ok": not errors, "name": name, "config": cfg_out, "errors": errors, "warnings": warnings,
                              "replaces": None}
    if existing_custom and name:
        same = canonical(name, existing_custom.get("config") or {}) == canonical(name, cfg_out)
        result["replaces"] = None if same else {"version": existing_custom.get("version"), "updated_at": existing_custom.get("updated_at")}
        if not same:
            warnings.append(f"已经有一个同名的临时方向「{name}」（第 {existing_custom.get('version')} 版）。提交时要带 replace=true 才会用这一版替换它。")
    if result["ok"]:
        result["confirm_token"] = confirm_token(name, cfg_out)
        result["summary"] = summary_zh(name, cfg_out)
        result["python_snippet"] = python_snippet(name, cfg_out)
    return result


def preset_view(name: str, cfg: Dict[str, Any]) -> Dict[str, Any]:
    """预设方向给模型看的样子（字段原样，加上名称）"""
    return {"name": name, "source": "preset", **{key: cfg.get(key) for key in FIELD_ORDER if key in cfg}}
