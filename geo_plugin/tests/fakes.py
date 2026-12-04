# -*- coding: utf-8 -*-
"""测试用的假对象：只实现 direction_store 用到的那几个 Mongo 操作。"""
import copy


def _match_value(doc_value, cond):
    if isinstance(cond, dict) and any(k.startswith("$") for k in cond):
        for op, arg in cond.items():
            if op == "$ne":
                if doc_value == arg or (isinstance(doc_value, list) and arg in doc_value):
                    return False
            elif op == "$in":
                if doc_value not in arg:
                    return False
            else:
                raise NotImplementedError(op)
        return True
    if isinstance(doc_value, list):
        return cond in doc_value
    return doc_value == cond


def matches(doc, flt):
    for key, cond in flt.items():
        if key == "$or":
            if not any(matches(doc, sub) for sub in cond):
                return False
        elif not _match_value(doc.get(key), cond):
            return False
    return True


class _Cursor:
    def __init__(self, docs):
        self.docs = docs

    def sort(self, key, direction):
        self.docs.sort(key=lambda d: d.get(key) or "", reverse=direction < 0)
        return self

    def limit(self, n):
        self.docs = self.docs[:n]
        return self

    def __iter__(self):
        return iter(self.docs)


class FakeCollection:
    def __init__(self):
        self.docs = {}

    def create_index(self, *args, **kwargs):
        return None

    def find_one(self, flt):
        for doc in self.docs.values():
            if matches(doc, flt):
                return copy.deepcopy(doc)
        return None

    def find(self, flt=None):
        return _Cursor([copy.deepcopy(d) for d in self.docs.values() if matches(d, flt or {})])

    def update_one(self, flt, update, upsert=False):
        assert set(flt) == {"_id"}, "direction_store 只按 _id 更新"
        doc = self.docs.get(flt["_id"])
        if doc is None:
            if not upsert:
                return
            doc = {"_id": flt["_id"], **copy.deepcopy(update.get("$setOnInsert", {}))}
        assert "_id" not in update.get("$set", {}), "不能在 $set 里改 _id"
        doc.update(copy.deepcopy(update.get("$set", {})))
        self.docs[flt["_id"]] = doc
