"""任务路由层：按 Mongo task_id 精确命中才给对应任务追加专属提示词。

任务路由规则：

- 精确字符串命中路由表 → 在完整原生 system 末尾追加 profile 的公共规则与
  节点规则，user 全文不动；
- 未命中（None / 空串 / 其他值 / 近失值）→ 先于指纹识别直接透传，
  与无路由层时 bit-identical——普通任务不依赖原生指纹的时效性；
- watch_patterns 只对未命中的近失值（如同产品新批次 task_id）产生告警，
  不激活、也不对精确命中重复告警；
- 台账三路留痕：内存 ledger、持久 JSONL（路径由调用方给到 claim workspace
  之外，workspace 结束会被整体删除）、决策回调（正式侧接 logger）；
- 路由表与 profile 均有 manifest 冻结门禁：清单缺失或哈希不匹配一律
  拒绝启用路由（拦截静默改表）；运维主动改表须先归档旧清单再重建。
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import re
import threading
from datetime import datetime
from pathlib import Path

_PACKAGE_ROOT = Path(__file__).resolve().parent


def _resolve_routing_root() -> Path:
    raw = os.getenv("ECAC_TASK_ROUTING_DIR", "").strip()
    if not raw:
        try:
            import config as _cfg
            raw = (getattr(_cfg, "ECAC_TASK_ROUTING_DIR", "") or "").strip()
        except Exception:
            raw = ""
    if not raw:
        return _PACKAGE_ROOT
    candidate = Path(raw)
    if not candidate.is_absolute():
        candidate = _PACKAGE_ROOT.parent.parent / candidate
    return candidate.resolve()


_ROUTING_ROOT = _resolve_routing_root()
TABLE_PATH = _ROUTING_ROOT / "table.json"
MANIFEST_PATH = _ROUTING_ROOT / "table.manifest.json"
PROFILES_ROOT = _ROUTING_ROOT / "profiles"

# 五个文章平台（与 ecac_v2 冻结的 ARTICLE_PLATFORMS 集合一致）。
_ARTICLE_PLATFORMS = ("wechat", "zhihu", "baijiahao", "zsxq", "toutiao")

# 文本节点对应的规则文件名，需与自定义 profile 清单匹配。
RULE_FILES = {
    "planner": "article_planner.md",
    "writer": "article_writer.md",
    "xhs_writer": "xhs_writer.md",
    "xhs_paginator": "xhs_paginator.md",
    "xhs_publish": "xhs_publish.md",
}

# 原生 final_system 指纹身份：planner 五平台共用同一 system（platform 记 None），
# writer 按平台区分，xhs 三节点各一——合计 9 个唯一 system 字符串。
NODES = (("planner", None),)
NODES += tuple(("writer", platform) for platform in _ARTICLE_PLATFORMS)
NODES += (("xhs_writer", "xhs"), ("xhs_paginator", "xhs"), ("xhs_publish", "xhs"))

# 跨 transport 实例共享的台账文件锁：六分支并发（Stage 5C）时 article/xhs 两个
# 包装器可能同时向同一 ledger_path 追加，文件写入必须进程内全局串行。
_FILE_LOCK = threading.Lock()
_FINGERPRINTS: dict[str, tuple[str, str | None]] = {}
logger = logging.getLogger("ecac.task_routing")


def _sha_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _sha_text(text: str) -> str:
    return _sha_bytes(text.encode("utf-8"))


def verify_table_manifest(table_path, manifest_path) -> bool:
    """表格冻结门禁：manifest 存在时逐字节校验，不匹配即抛错；不存在返回 False。"""
    table_path, manifest_path = Path(table_path), Path(manifest_path)
    if not manifest_path.exists():
        return False
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if manifest.get("table_sha256") != _sha_bytes(table_path.read_bytes()):
        raise ValueError("routing table changed after manifest freeze")
    return True


def load_table(path=TABLE_PATH, *, manifest_path=None, require_frozen=None) -> dict:
    """加载并校验路由表。

    默认路径（随包分发的 table.json）必须带 manifest 冻结：清单缺失即拒绝
    启用路由。routes 允许为空——空表 = 全透传，用于灰度首步与回滚态。
    """
    path = Path(path)
    if manifest_path is None:
        manifest_path = (
            MANIFEST_PATH if path == TABLE_PATH
            else path.with_name(path.stem + ".manifest.json")
        )
    if require_frozen is None:
        require_frozen = path == TABLE_PATH
    table = json.loads(path.read_text(encoding="utf-8"))
    if type(table) is not dict or table.get("schema") != 1:
        raise ValueError("routing table schema must be 1")
    routes = table.get("routes")
    if type(routes) is not list:
        raise ValueError("routing table routes must be a list")
    seen = set()
    for route in routes:
        if type(route) is not dict:
            raise ValueError("route must be an object")
        task_id = route.get("task_id")
        version = route.get("profile_version")
        if type(task_id) is not str or not task_id or task_id in seen:
            raise ValueError("route task_id must be a nonempty unique string")
        if type(version) is not str or not re.fullmatch(r"v[0-9]{3}", version):
            raise ValueError("route profile_version must look like v001")
        if type(route.get("active")) is not bool:
            raise ValueError("route active must be boolean")
        seen.add(task_id)
    patterns = table.get("watch_patterns", [])
    if type(patterns) is not list:
        raise ValueError("watch_patterns must be a list")
    watch = []
    for item in patterns:
        if type(item) is not dict or type(item.get("pattern")) is not str \
                or not item.get("pattern") or not item.get("alert"):
            raise ValueError("watch pattern needs nonempty pattern and alert")
        watch.append((re.compile(item["pattern"]), item["alert"]))
    if require_frozen:
        if not Path(manifest_path).exists():
            raise ValueError("routing manifest is missing: freeze the table before enabling routing")
        verify_table_manifest(path, manifest_path)
    return {"routes": routes, "watch": watch, "table_sha256": _sha_bytes(path.read_bytes())}


def decide(task_id, table: dict) -> dict:
    """路由决策：精确命中才 apply；watch 只对未命中的近失值告警，不激活。"""
    route = None
    if type(task_id) is str:
        for candidate in table["routes"]:
            if candidate["active"] and task_id == candidate["task_id"]:
                route = candidate
                break
    if route is not None:
        return {"action": "apply", "route_task_id": route["task_id"],
                "profile_version": route["profile_version"], "watch_alerts": []}
    alerts = [alert for pattern, alert in table["watch"]
              if type(task_id) is str and pattern.search(task_id)]
    return {"action": "passthrough", "route_task_id": None,
            "profile_version": None, "watch_alerts": alerts}


def load_profile(version: str) -> dict:
    """加载冻结 profile：规则文件逐字节对 manifest 哈希校验，失配即抛错。"""
    folder = PROFILES_ROOT / version
    manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    if manifest.get("version") != version:
        raise ValueError("profile manifest version mismatch")
    expected_names = {"priority.md", *RULE_FILES.values()}
    if set(manifest.get("rule_sha256", {})) != expected_names:
        raise ValueError("profile rule files mismatch")
    rules = {name: (folder / name).read_text(encoding="utf-8") for name in expected_names}
    if {name: _sha_text(text) for name, text in rules.items()} != manifest["rule_sha256"]:
        raise ValueError("frozen profile rules changed")
    return {"rules": rules, "manifest": manifest}


def build_fingerprints() -> dict:
    """原生 final_system 精确指纹：识别 transport 收到的 system 属于哪个节点。

    只读复用冻结的提示词常量，保证指纹与真实下发的 system 永远同源。
    ecac_v2 的 import 必须留在本函数内：本模块只会在 child 进程或测试进程
    触发指纹构建，父进程不得因 import 本模块而拉起 Provider 配置。
    """
    if _FINGERPRINTS:
        return _FINGERPRINTS
    from ecac.ecac_v2._prompt_assets import (
        PLANNER_SYSTEM_PROMPT,
        PLANNED_WRITER_EXECUTION_CONTRACT,
        WRITER_SYSTEM_PROMPTS,
    )
    from ecac.ecac_v2._xhs_prompt_assets import (
        XHS_PAGINATOR_SYSTEM_PROMPT,
        XHS_WRITER_SYSTEM_PROMPT,
    )
    from ecac.ecac_v2.xhs_publish import _XHS_PUBLISH_PROMPT

    texts = {("planner", None): PLANNER_SYSTEM_PROMPT}
    for platform, prompt in WRITER_SYSTEM_PROMPTS.items():
        # 与 writer 节点真实组装一致：平台 system + 执行合同（final system）。
        texts[("writer", platform)] = (
            prompt + "\n\n" + PLANNED_WRITER_EXECUTION_CONTRACT.strip()
        )
    texts[("xhs_writer", "xhs")] = XHS_WRITER_SYSTEM_PROMPT
    texts[("xhs_paginator", "xhs")] = XHS_PAGINATOR_SYSTEM_PROMPT
    texts[("xhs_publish", "xhs")] = _XHS_PUBLISH_PROMPT
    for identity, text in texts.items():
        previous = _FINGERPRINTS.get(text)
        if previous is not None and previous != identity and previous[0] != identity[0]:
            raise ValueError("native system fingerprint collision")
        if previous is None:
            _FINGERPRINTS[text] = identity
    if len(_FINGERPRINTS) != 9:
        raise ValueError("unexpected native fingerprint count")
    return _FINGERPRINTS


def compose_routed(table, task_id, *, node, platform, system_prompt, user_prompt, profile=None):
    """返回 (system, user, decision)。

    apply 分支：system = 完整原生 system + "\\n\\n" + 公共规则 + "\\n" + 节点规则，
    user 原样返回；命中任务遇到无法识别的原生 system 直接抛错（防漂移落错规则）。
    """
    if node not in RULE_FILES:
        raise ValueError("unknown text node")
    decision = decide(task_id, table)
    if decision["action"] == "passthrough":
        return system_prompt, user_prompt, decision
    if profile is None:
        profile = load_profile(decision["profile_version"])
    manifest = profile["manifest"]
    if manifest.get("task_id") != decision["route_task_id"] \
            or manifest.get("version") != decision["profile_version"]:
        raise ValueError("routing table entry does not match the frozen profile identity")
    if system_prompt not in build_fingerprints():
        raise ValueError("native system drift: routed task sent an unrecognized native system")
    suffix = profile["rules"]["priority.md"] + "\n" + profile["rules"][RULE_FILES[node]]
    return system_prompt + "\n\n" + suffix, user_prompt, decision


class RoutedJsonTransport:
    """包装任意 JsonTransport：按 task_id 路由，未命中原样透传，决策全部入账。

    透传先于指纹识别：普通任务遇到未知或漂移的 system 也必须原样转发；
    只有命中专属任务才需要识别节点。台账文件写入跨实例全局串行（_FILE_LOCK）。
    """

    def __init__(self, inner, *, task_id, table, profile=None,
                 ledger=None, ledger_lock=None, ledger_path=None, on_decision=None):
        self._inner = inner
        self._task_id = task_id
        self._table = table
        self._profile = profile
        self._fingerprints = build_fingerprints()
        self._ledger = ledger if ledger is not None else []
        self._ledger_lock = ledger_lock if ledger_lock is not None else threading.Lock()
        self._ledger_path = Path(ledger_path) if ledger_path is not None else None
        self._on_decision = on_decision

    def _record(self, row: dict) -> None:
        # 内存台账（实例锁）与文件台账（进程级文件锁）分别串行；加锁顺序固定
        # 为 实例锁→文件锁，避免多包装器并发时死锁。回调在锁外执行。
        with self._ledger_lock:
            self._ledger.append(row)
            if self._ledger_path is not None:
                line = json.dumps(row, ensure_ascii=False) + "\n"
                with _FILE_LOCK:
                    self._ledger_path.parent.mkdir(parents=True, exist_ok=True)
                    with self._ledger_path.open("a", encoding="utf-8") as stream:
                        stream.write(line)
        if self._on_decision:
            self._on_decision(row)

    def complete(self, *, system_prompt: str, user_prompt: str) -> str:
        decision = decide(self._task_id, self._table)
        if decision["action"] == "passthrough":
            self._record({"task_id": self._task_id, "node": None, "platform": None,
                          **decision, "system_prompt_changed": False,
                          "system_sha256": _sha_text(system_prompt)})
            return self._inner.complete(system_prompt=system_prompt, user_prompt=user_prompt)
        identity = self._fingerprints.get(system_prompt)
        if identity is None:
            raise ValueError("routed task encountered an unrecognized native system prompt")
        node, platform = identity
        system, user, applied = compose_routed(
            self._table, self._task_id, node=node, platform=platform,
            system_prompt=system_prompt, user_prompt=user_prompt, profile=self._profile)
        if user is not user_prompt:
            raise ValueError("routing must never rewrite the user prompt")
        self._record({"task_id": self._task_id, "node": node, "platform": platform,
                      **applied, "system_prompt_changed": system != system_prompt,
                      "system_sha256": _sha_text(system)})
        return self._inner.complete(system_prompt=system, user_prompt=user)


def archive_manifest(manifest_path=MANIFEST_PATH):
    """旧清单先归档再重建：写入工具为独占创建不覆盖，归档保留改表证据链。"""
    manifest_path = Path(manifest_path)
    if not manifest_path.exists():
        return None
    old = json.loads(manifest_path.read_text(encoding="utf-8"))
    destination = manifest_path.parent / "archives" / "routing-manifest" / (
        datetime.now().strftime("%Y%m%d-%H%M%S") + "-"
        + (old.get("table_sha256", "")[:8] or "unknown") + ".json")
    destination.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.replace(destination)
    return destination


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("check", "init-manifest"))
    args = parser.parse_args()
    if args.command == "check":
        # 运维自检:决策直出到 stdout(logger 无配置时不至于静默)。
        table = load_table()
        active = [route for route in table["routes"] if route["active"]]
        samples = [None, "", "ordinary_task"]
        samples += [route["task_id"] for route in active]
        for task_id in samples:
            print(json.dumps({"task_id": task_id, **decide(task_id, table)},
                             ensure_ascii=False))
    else:
        # 重建 = 归档旧清单 → 独占写入新清单；清单已存在不会报 FileExistsError。
        archived = archive_manifest()
        MANIFEST_PATH.write_text(json.dumps({
            "table_sha256": _sha_bytes(TABLE_PATH.read_bytes()),
            "rebuilt_at": datetime.now().isoformat(),
            "note": "冻结任务路由表；改表须同步重建本清单并重启 V2 child。"
                    "重建时旧清单自动归档至 archives/routing-manifest/。",
        }, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        logger.info("manifest rebuilt, archived=%s", archived)


if __name__ == "__main__":
    main()
