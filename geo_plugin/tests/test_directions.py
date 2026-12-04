# -*- coding: utf-8 -*-
"""临时选题方向：按 TOPIC_DIRECTIONS 格式校验、确认码、配置片段、存储、名称解析。"""
import ast
import unittest

from config import DIRECTION_FALLBACK_MAX_CARDS, TOPIC_DIRECTIONS
from geo_plugin.direction_store import DirectionStore, preview_direction, save_direction_from_request, set_store
from geo_plugin.directions import check_direction, confirm_token
from geo_plugin.tests.fakes import FakeCollection


def sample(**overrides):
    cfg = {
        "aliases": ["高原备药"],
        "definition": "已确诊冠心病、需要去高原旅行的人群，在高原环境下的随身备药与发作应对",
        "evidence_focus": "只能围绕已确诊冠心病人群高原旅行的随身备药与心绞痛发作应对；不得涉及高原病的诊断与治疗",
        "core_feature": "高原低氧环境下心绞痛风险升高，重在出发前准备与发作时的正确用药",
        "anchors": ["出发前的心血管风险评估", "随身药品清单与剂量", "低氧环境下心绞痛发作的识别",
                    "含服时机与体位", "与降压药等合并用药", "何时必须就近就医", "返程后的复查"],
        "search_terms": ["冠心病 高原", "高原 心绞痛", "速效救心丸 高原", "低氧 心肌缺血"],
        "freshness": "oneYear",
        "target_cards": 5,
        "article_focus": "高原备药",
    }
    cfg.update(overrides)
    return {"name": "速效救心丸高原旅行备药", "config": cfg}


def check(raw, existing=None):
    return check_direction(raw, presets=TOPIC_DIRECTIONS, max_cards=DIRECTION_FALLBACK_MAX_CARDS, existing_custom=existing)


def fields(result):
    return {e["field"] for e in result["errors"]}


class CheckDirectionTest(unittest.TestCase):
    def test_valid_direction_is_normalized_in_topic_directions_order(self):
        result = check(sample())
        self.assertTrue(result["ok"], result["errors"])
        self.assertEqual(list(result["config"]), ["code", "article_focus", "aliases", "definition", "evidence_focus",
                                                  "core_feature", "anchors", "search_terms", "freshness", "target_cards"])
        self.assertRegex(result["config"]["code"], r"^c_[a-f0-9]{8}$")
        self.assertEqual(result["warnings"], [])
        self.assertIn("证据落点：只能围绕", result["summary"])
        self.assertRegex(result["confirm_token"], r"^[a-f0-9]{16}$")

    def test_python_snippet_is_a_valid_topic_directions_entry(self):
        result = check(sample())
        parsed = ast.literal_eval("{" + result["python_snippet"] + "}")
        self.assertEqual(parsed, {result["name"]: result["config"]})

    def test_pasting_a_topic_directions_entry_works_too(self):
        raw = sample()
        result = check({raw["name"]: raw["config"]})
        self.assertTrue(result["ok"], result["errors"])
        self.assertEqual(result["name"], raw["name"])

    def test_confirm_token_changes_when_content_changes(self):
        a = check(sample())["confirm_token"]
        self.assertEqual(a, check(sample())["confirm_token"])
        self.assertNotEqual(a, check(sample(target_cards=6))["confirm_token"])
        self.assertEqual(a, confirm_token(check(sample())["name"], check(sample())["config"]))

    def test_required_fields(self):
        result = check(sample(definition="", evidence_focus=None, search_terms=[]))
        self.assertFalse(result["ok"])
        self.assertEqual(fields(result), {"definition", "evidence_focus", "search_terms"})
        self.assertNotIn("confirm_token", result)

    def test_too_few_anchors_is_refused_and_few_anchors_warned(self):
        self.assertIn("anchors", fields(check(sample(anchors=["一个", "两个"]))))
        result = check(sample(anchors=["一", "二", "三", "四"]))
        self.assertTrue(result["ok"])
        self.assertTrue(any("锚点" in w for w in result["warnings"]))

    def test_name_alias_and_code_must_not_clash_with_presets(self):
        self.assertIn("name", fields(check({"name": "一度失衡", "config": sample()["config"]})))
        self.assertIn("name", fields(check({"name": "潜伏型 微生态失衡", "config": sample()["config"]})))  # 预设别名，空白不算
        self.assertIn("aliases", fields(check(sample(aliases=["菌群二度失衡"]))))
        self.assertIn("code", fields(check(sample(code="degree1"))))

    def test_code_cannot_contain_the_run_id_separator(self):
        self.assertIn("code", fields(check(sample(code="high__altitude"))))
        self.assertIn("code", fields(check(sample(code="高原"))))
        self.assertTrue(check(sample(code="high_altitude"))["ok"])

    def test_target_cards_limit_and_type(self):
        self.assertIn("target_cards", fields(check(sample(target_cards=DIRECTION_FALLBACK_MAX_CARDS + 1))))
        self.assertIn("target_cards", fields(check(sample(target_cards=-1))))
        self.assertIn("target_cards", fields(check(sample(target_cards=True))))
        self.assertEqual(check(sample(target_cards="8"))["config"]["target_cards"], 8)

    def test_article_focus_must_be_a_short_noun_phrase(self):
        self.assertIn("article_focus", fields(check(sample(article_focus="只能围绕高原，不得涉及治疗"))))
        # 没填时：方向名够短就用方向名，否则提醒（Word 优化会用默认论述中心）
        short = check({"name": "高原备药", "config": {**sample()["config"], "aliases": [], "article_focus": ""}})
        self.assertEqual(short["config"]["article_focus"], "高原备药")
        long_name = check({"name": "已确诊冠心病人群的高原旅行随身备药", "config": {**sample()["config"], "article_focus": ""}})
        self.assertTrue(long_name["ok"])
        self.assertNotIn("article_focus", long_name["config"])
        self.assertTrue(any("论述中心" in w for w in long_name["warnings"]))

    def test_freshness_unknown_fields_and_list_shapes(self):
        self.assertIn("freshness", fields(check(sample(freshness="oneDecade"))))
        self.assertIn("config", fields(check(sample(title_examples=["x"]))))
        self.assertIn("anchors", fields(check(sample(anchors=[1, 2, 3]))))
        # 用顿号 / 逗号写成一段文字也能拆开
        self.assertEqual(check(sample(search_terms="冠心病 高原、高原 心绞痛，低氧"))["config"]["search_terms"],
                         ["冠心病 高原", "高原 心绞痛", "低氧"])

    def test_missing_boundary_and_core_feature_are_warnings(self):
        result = check(sample(evidence_focus="围绕冠心病人群高原旅行的随身备药展开", core_feature=""))
        self.assertTrue(result["ok"])
        self.assertEqual(len(result["warnings"]), 2)


class DirectionStoreTest(unittest.TestCase):
    def setUp(self):
        self.store = DirectionStore(FakeCollection())
        set_store(self.store)

    def tearDown(self):
        set_store(None)

    def save(self, raw=None, **kwargs):
        return save_direction_from_request(raw or sample(), user_id="u1", store=self.store, presets=TOPIC_DIRECTIONS,
                                           max_cards=DIRECTION_FALLBACK_MAX_CARDS, **kwargs)

    def test_save_then_find_by_name_alias_and_code(self):
        name, error = self.save()
        self.assertIsNone(error)
        found = self.store.find("速效救心丸 高原旅行备药")
        self.assertEqual(found["name"], name)
        self.assertEqual(found["version"], 1)
        self.assertEqual(self.store.find("高原备药")["name"], name)
        self.assertEqual(self.store.find_by_code(found["config"]["code"])["name"], name)
        self.assertIsNone(self.store.find("不存在"))

    def test_resave_identical_is_a_no_op_and_changed_content_needs_replace(self):
        self.save()
        self.assertEqual(self.save()[1], None)
        name, error = self.save(sample(target_cards=6))
        self.assertIsNone(name)
        self.assertEqual(error["code"], 409)
        self.assertIn("replace=true", error["message"])
        preview = preview_direction(sample(target_cards=6), store=self.store, presets=TOPIC_DIRECTIONS, max_cards=30)
        self.assertEqual(preview["replaces"]["version"], 1)
        self.assertEqual(self.save(sample(target_cards=6), replace=True)[1], None)
        self.assertEqual(self.store.get("速效救心丸高原旅行备药")["version"], 2)
        self.assertEqual(self.store.get("速效救心丸高原旅行备药")["config"]["target_cards"], 6)

    def test_replace_is_refused_while_a_task_uses_the_direction(self):
        self.save()
        name, error = self.save(sample(target_cards=6), replace=True, in_flight=lambda n: "batch1__c_xxx")
        self.assertIsNone(name)
        self.assertIn("batch1__c_xxx", error["message"])

    def test_invalid_direction_is_not_saved(self):
        name, error = self.save(sample(anchors=[]))
        self.assertIsNone(name)
        self.assertEqual(error["code"], 400)
        self.assertEqual(self.store.list(), [])

    def test_alias_and_code_taken_by_another_custom_direction(self):
        self.save()
        other = {"name": "另一个方向", "config": {**sample()["config"], "aliases": ["高原备药"], "code": "c_other"}}
        self.assertIn("别名", self.save(other)[1]["message"])
        same_code = {"name": "另一个方向", "config": {**sample()["config"], "aliases": [],
                                                     "code": self.store.find("高原备药")["config"]["code"]}}
        self.assertIn("code", self.save(same_code)[1]["message"])


class ResolveTopicDirectionTest(unittest.TestCase):
    """services/topic_direction.resolve_topic_direction：预设优先，找不到再找临时方向（各调度进程都走这里）"""

    def setUp(self):
        self.store = DirectionStore(FakeCollection())
        set_store(self.store)

    def tearDown(self):
        set_store(None)

    def test_presets_first_then_custom(self):
        from services.topic_direction import resolve_topic_direction
        self.assertEqual(resolve_topic_direction("潜伏型微生态失衡")[0], "一度失衡")
        self.assertIsNone(resolve_topic_direction("速效救心丸高原旅行备药"))
        save_direction_from_request(sample(), user_id="u1", store=self.store, presets=TOPIC_DIRECTIONS, max_cards=30)
        name, cfg = resolve_topic_direction("高原备药")
        self.assertEqual(name, "速效救心丸高原旅行备药")
        self.assertEqual(len(cfg["anchors"]), 7)

    def test_store_failure_falls_back_to_not_configured(self):
        from services.topic_direction import resolve_topic_direction

        class Broken:
            def find(self, *_):
                raise RuntimeError("mongo down")

        set_store(Broken())
        self.assertIsNone(resolve_topic_direction("随便一个方向"))
        self.assertEqual(resolve_topic_direction("一度失衡")[0], "一度失衡")


if __name__ == "__main__":
    unittest.main()
