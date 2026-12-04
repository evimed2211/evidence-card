# -*- coding: utf-8 -*-
"""
临时选题方向的存储：MongoDB 集合 custom_topic_directions（库同 MONGO_DATABASE）。

为什么要存库而不是只放内存：方向在提交任务时定下，但 M1 采集、M3 出题、兜底补卡、
Word 自动优化（run_batch_optimize.py）都会按方向名重新解析配置，其中有的跑在别的进程里。
services/topic_direction.resolve_topic_direction 在预设方向里找不到时会来这里找。

文档结构：
    _id            方向名（原样）
    name / name_norm / aliases_norm / code
    config         与 TOPIC_DIRECTIONS 一项相同的字段（已经过 directions.check_direction 整理）
    version        每次替换 +1
    content_hash   确认码（directions.confirm_token）
    created_by / created_at / updated_by / updated_at / source
"""
import datetime
from typing import Any, Callable, Dict, List, Optional, Tuple

from geo_plugin.directions import confirm_token, norm

COLLECTION_NAME = "custom_topic_directions"


def _now() -> str:
    return datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")


class DirectionStore:
    """collection 可以是 pymongo 的 Collection，测试里传一个同接口的假对象。"""

    def __init__(self, collection):
        self.collection = collection

    @staticmethod
    def _view(doc: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
        if not doc:
            return None
        return {"name": doc["name"], "config": doc.get("config") or {}, "version": doc.get("version", 1),
                "content_hash": doc.get("content_hash"), "created_by": doc.get("created_by"),
                "created_at": doc.get("created_at"), "updated_at": doc.get("updated_at"), "source": "custom"}

    def find(self, name_or_alias: str) -> Optional[Dict[str, Any]]:
        """按方向名或别名找（与预设方向同样的比对方式：去掉所有空白）"""
        target = norm(name_or_alias)
        if not target:
            return None
        doc = self.collection.find_one({"$or": [{"name_norm": target}, {"aliases_norm": target}],
                                        "disabled": {"$ne": True}})
        return self._view(doc)

    def find_by_code(self, code: str) -> Optional[Dict[str, Any]]:
        if not code:
            return None
        return self._view(self.collection.find_one({"code": code, "disabled": {"$ne": True}}))

    def get(self, name: str) -> Optional[Dict[str, Any]]:
        return self._view(self.collection.find_one({"name_norm": norm(name), "disabled": {"$ne": True}}))

    def list(self, limit: int = 50) -> List[Dict[str, Any]]:
        cursor = self.collection.find({"disabled": {"$ne": True}}).sort("updated_at", -1).limit(max(1, min(int(limit), 200)))
        return [self._view(doc) for doc in cursor]

    def save(self, name: str, config: Dict[str, Any], *, user_id: str, replace: bool = False,
             in_flight: Optional[Callable[[str], Optional[str]]] = None) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        """
        保存一个已经校验过的临时方向。
        :param replace: 已有同名且内容不同的方向时，是否替换
        :param in_flight: 给方向名，返回正在用它执行的任务 ID（没有返回 None）；替换前用它挡住
        :return: (保存后的方向, 错误信息)
        """
        token = confirm_token(name, config)
        existing = self.collection.find_one({"name_norm": norm(name)})
        code_owner = self.collection.find_one({"code": config.get("code"), "name_norm": {"$ne": norm(name)}})
        if code_owner:
            return None, f"code「{config.get('code')}」已被临时方向「{code_owner.get('name')}」使用，换一个 code。"
        for alias in config.get("aliases") or []:
            owner = self.collection.find_one({"$or": [{"name_norm": norm(alias)}, {"aliases_norm": norm(alias)}],
                                              "name_norm": {"$ne": norm(name)}, "disabled": {"$ne": True}})
            if owner:
                return None, f"别名「{alias}」已被临时方向「{owner.get('name')}」使用。"
        now = _now()
        if existing and not existing.get("disabled"):
            if existing.get("content_hash") == token:
                return self._view(existing), None
            if not replace:
                return None, (f"已经有一个同名的临时方向「{name}」（第 {existing.get('version', 1)} 版），内容不同。"
                              "确认要替换就带 replace=true；不想影响它就换个名字。")
            running = in_flight(name) if in_flight else None
            if running:
                return None, f"临时方向「{name}」正被任务 {running} 使用，等它跑完再替换，或换个名字。"
            version = int(existing.get("version", 1)) + 1
        else:
            version = int(existing.get("version", 0)) + 1 if existing else 1
        doc = {
            "name": name, "name_norm": norm(name),
            "aliases_norm": [norm(a) for a in config.get("aliases") or []],
            "code": config.get("code"), "config": config, "version": version, "content_hash": token,
            "updated_by": str(user_id), "updated_at": now, "source": "geo_plugin", "disabled": False,
        }
        self.collection.update_one({"_id": name}, {"$set": doc, "$setOnInsert": {"created_by": str(user_id), "created_at": now}},
                                   upsert=True)
        return self._view(self.collection.find_one({"_id": name})), None


_default_store: Optional[DirectionStore] = None


def get_store() -> DirectionStore:
    """默认存储：services.mongodb.db[custom_topic_directions]。第一次用时才连接。"""
    global _default_store
    if _default_store is None:
        from services.mongodb import db
        if db is None:
            raise RuntimeError("MongoDB 未连接，读不到临时选题方向")
        collection = db[COLLECTION_NAME]
        try:
            collection.create_index("name_norm", unique=True)
            collection.create_index("code")
            collection.create_index("aliases_norm")
        except Exception:  # noqa: BLE001 建索引失败不影响读写
            pass
        _default_store = DirectionStore(collection)
    return _default_store


def set_store(store: Optional[DirectionStore]) -> None:
    """测试用：替换默认存储"""
    global _default_store
    _default_store = store


def presets_and_limit() -> Tuple[Dict[str, Dict[str, Any]], int]:
    from config import TOPIC_DIRECTIONS, DIRECTION_FALLBACK_MAX_CARDS
    return TOPIC_DIRECTIONS, int(DIRECTION_FALLBACK_MAX_CARDS)


def preview_direction(direction_config: Any, *, store: Optional[DirectionStore] = None,
                      presets: Optional[Dict[str, Dict[str, Any]]] = None, max_cards: Optional[int] = None) -> Dict[str, Any]:
    """校验一个临时方向（不保存），并提示是否会替换已有的同名方向。"""
    from geo_plugin.directions import check_direction, unwrap_direction
    if presets is None or max_cards is None:
        presets, max_cards = presets_and_limit()
    store = store or get_store()
    name, _ = unwrap_direction(direction_config)
    existing = store.get(name) if name else None
    return check_direction(direction_config, presets=presets, max_cards=max_cards, existing_custom=existing)


def save_direction_from_request(direction_config: Any, *, user_id: str, replace: bool = False,
                                in_flight: Optional[Callable[[str], Optional[str]]] = None,
                                store: Optional[DirectionStore] = None,
                                presets: Optional[Dict[str, Dict[str, Any]]] = None,
                                max_cards: Optional[int] = None) -> Tuple[Optional[str], Optional[Dict[str, Any]]]:
    """
    /api/search/submit 收到 direction_config 时调用：校验 → 保存。
    :return: (方向名, None) 或 (None, 直接返回给调用方的错误体)
    """
    store = store or get_store()
    check = preview_direction(direction_config, store=store, presets=presets, max_cards=max_cards)
    if not check["ok"]:
        return None, {"code": 400, "status": "error", "message": "临时选题方向不合格：" +
                      "；".join(f"{e['field']}：{e['message']}" for e in check["errors"]),
                      "data": {"errors": check["errors"], "warnings": check["warnings"]}}
    saved, error = store.save(check["name"], check["config"], user_id=user_id, replace=replace, in_flight=in_flight)
    if error:
        return None, {"code": 409, "status": "error", "message": error}
    return saved["name"], None
