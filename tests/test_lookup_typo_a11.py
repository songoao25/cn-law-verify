"""A11 lookup 错别字容错归一化层回归（2026-12-06，第 12 轮）。

预注册（跑前冻结，跑后不改）：本文件只测纯函数（离线、无实时腿），
不测 tool_lookup（联网部分由 tests/run_lookup_typo_dev.py 覆盖）。
  目标：lookup 前对法名做三层归一化候选——繁体→简体、叠字去重、
  形近替换；候选是否采纳由调用方按「精确可解析」判定，本文件只验
  候选生成本身与 _title_extra_suffix 的前后缀对称修复。
  断言：
  1. _simplify_traditional：反不正當競爭法→反不正当竞争法、
     勞動法→劳动法、中華人民共和國→中华人民共和国、種籽法→种籽法
     （種转简、籽不变）；已是简体的法名原样返回。
  2. 不变量：876 部快照标题逐部过 _simplify_traditional 必须全等——
     简体标题里不含任何繁体字，表里若有错字会立即现形。
  3. _dedupe_repeated：森森林法→森林法、海洋环境保护护法→
     海洋环境保护法；正常法名不变。
  4. _shape_substitute：种籽法→种子法、光告法→广告法、民诉珐→
     民诉法；正常法名不变（种子法、广告法、民诉法本身不被改写）。
  5. _normalize_law_name_candidates：原名首位，变化时按
     简化→去重→形近顺序追加，不重复、不丢原名；正常法名只产出 1 个候选。
  6. _title_extra_suffix：全名前缀对称——
     （中华人民共和国森林法，中华人民共和国森林法实施条例）→实施条例；
     短名情形（森林法，…实施条例）→实施条例（与旧行为一致）；
     本法自身（…森林法，…森林法）→None；无关法→None；
     反向（所给名更长，如「民法典实施条例」问本法类）→None。

运行：python3 -m unittest tests.test_lookup_typo_a11 -v
"""
import sqlite3
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "server"))
import cn_law_verify_server as srv  # noqa: E402

TESTS = Path(__file__).resolve().parent


class TestA11Normalize(unittest.TestCase):
    def test_simplify_traditional(self):
        self.assertEqual(srv._simplify_traditional("反不正當競爭法"),
                         "反不正当竞争法")
        self.assertEqual(srv._simplify_traditional("勞動法"), "劳动法")
        self.assertEqual(srv._simplify_traditional("中華人民共和國"),
                         "中华人民共和国")
        self.assertEqual(srv._simplify_traditional("種籽法"), "种籽法")
        self.assertEqual(srv._simplify_traditional("中华人民共和国民法典"),
                         "中华人民共和国民法典")

    def test_simplify_leaves_snapshot_titles_unchanged(self):
        conn = sqlite3.connect(str(TESTS.parent / "data" / "snapshot.db"))
        try:
            titles = [r[0] for r in
                      conn.execute("SELECT title FROM laws")]
        finally:
            conn.close()
        self.assertGreaterEqual(len(titles), 876)
        changed = [t for t in titles
                   if srv._simplify_traditional(t) != t]
        self.assertEqual(changed, [])

    def test_dedupe_repeated(self):
        self.assertEqual(srv._dedupe_repeated("森森林法"), "森林法")
        self.assertEqual(srv._dedupe_repeated("海洋环境保护护法"),
                         "海洋环境保护法")
        self.assertEqual(srv._dedupe_repeated("中华人民共和国民法典"),
                         "中华人民共和国民法典")

    def test_shape_substitute(self):
        self.assertEqual(srv._shape_substitute("种籽法"), "种子法")
        self.assertEqual(srv._shape_substitute("光告法"), "广告法")
        self.assertEqual(srv._shape_substitute("民诉珐"), "民诉法")
        self.assertEqual(srv._shape_substitute("种子法"), "种子法")
        self.assertEqual(srv._shape_substitute("广告法"), "广告法")
        self.assertEqual(srv._shape_substitute("民诉法"), "民诉法")

    def test_normalize_candidates_order(self):
        cands = srv._normalize_law_name_candidates("反不正當競爭法")
        self.assertEqual(cands, ["反不正當競爭法", "反不正当竞争法"])
        cands = srv._normalize_law_name_candidates("森森林法")
        self.assertEqual(cands, ["森森林法", "森林法"])
        cands = srv._normalize_law_name_candidates("種籽法")
        self.assertEqual(cands, ["種籽法", "种籽法", "种子法"])
        cands = srv._normalize_law_name_candidates("中华人民共和国民法典")
        self.assertEqual(cands, ["中华人民共和国民法典"])

    def test_title_extra_suffix_full_prefix(self):
        self.assertEqual(
            srv._title_extra_suffix("中华人民共和国森林法",
                                    "中华人民共和国森林法实施条例"),
            "实施条例")
        self.assertEqual(
            srv._title_extra_suffix("森林法",
                                    "中华人民共和国森林法实施条例"),
            "实施条例")
        self.assertIsNone(
            srv._title_extra_suffix("中华人民共和国森林法",
                                    "中华人民共和国森林法"))
        self.assertIsNone(
            srv._title_extra_suffix("中华人民共和国森林法",
                                    "中华人民共和国矿产资源法"))
        self.assertIsNone(
            srv._title_extra_suffix("中华人民共和国民法典实施条例",
                                    "中华人民共和国民法典"))


if __name__ == "__main__":
    unittest.main()
