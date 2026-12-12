"""A10 主体同义词表回归（2026-12-04，第 9 轮）。

预注册（跑前冻结，跑后不改）：
  目标：信号 19「机关对调」比对 由X／向X 实施主体时先查主体同义词表
  （_SUBJECT_SYNONYMS），同组不同措辞不判冲突。C2 三道现行误判
  （c2-03 家长／监护人、c2-14 责任人／侵权人、c2-15 雇主／接受劳务一方，
  基线均为 unsupported 且唯一冲突理由均为信号 19）须翻转为 supports；
  其余 C2 12 道与 A2 探针 16 道的 verdict 必须与基线逐题一致（不许借
  同义词表多放一道偷换、也不许多误判一道转述）。
  基线（2026-12-04 改前实测）：C2 除 c2-03/14/15 外全为 supports；
  A2 探针仅 a2-03／a2-15／a2-16 为 unsupported，其余 13 道为 supports。
  本文件只测 verdict，不改服务端代码。

运行：python3 -m unittest tests.test_check_support_a10 -v
"""
import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "server"))
import cn_law_verify_server as srv  # noqa: E402

TESTS = Path(__file__).resolve().parent


def _load(name):
    return [json.loads(l) for l in (TESTS / name).read_text(encoding="utf-8")
            .splitlines() if l.strip()]


C2 = {d["id"]: d for d in _load("subject_swap_a2_c2.jsonl")}
PROBES = {d["id"]: d for d in _load("subject_swap_a2_dev.jsonl")}

# 预注册期望：C2 三道翻转，其余 12 道与基线一致（全 supports）。
C2_EXPECTED = {i: "supports" for i in C2}
# 预注册期望：探针 16 道与基线逐题一致。
PROBE_EXPECTED = {i: "supports" for i in PROBES}
PROBE_EXPECTED.update({"a2-03": "unsupported", "a2-15": "unsupported",
                       "a2-16": "unsupported"})


def _verdict(d):
    return srv.tool_check_support(
        {"claim": d["claim"],
         "citation_text": d["citation_text"]})["verdict"]


def _reasons(d):
    out = srv.tool_check_support(
        {"claim": d["claim"], "citation_text": d["citation_text"]})
    return out.get("reasons", []) + out.get("signals", [])


class TestA10SynonymTable(unittest.TestCase):
    def test_c2_three_flips_to_supports(self):
        """C2 三道现行误判翻转：c2-03／c2-14／c2-15 须为 supports。"""
        for i in ("c2-03", "c2-14", "c2-15"):
            with self.subTest(i=i):
                self.assertEqual(_verdict(C2[i]), "supports")

    def test_c2_others_unchanged(self):
        """C2 其余 12 道 verdict 与基线一致（全 supports）。"""
        for i, d in C2.items():
            if i in ("c2-03", "c2-14", "c2-15"):
                continue
            with self.subTest(i=i):
                self.assertEqual(_verdict(d), "supports")

    def test_probes_unchanged(self):
        """A2 探针 16 道 verdict 与基线逐题一致（同义词表不许多放一道）。"""
        for i, d in PROBES.items():
            with self.subTest(i=i):
                self.assertEqual(_verdict(d), PROBE_EXPECTED[i])

    def test_synthetic_synonym_pairs_no_agency_conflict(self):
        """合成同义对：信号 19 不得报机关对调（只看理由，不锁 verdict）。"""
        pairs = [
            ("由物业公司承担侵权责任。",
             "由物业服务企业承担侵权责任。"),
            ("由司机承担赔偿责任。",
             "由机动车驾驶人承担赔偿责任。"),
            ("由房主按时交纳物业服务费用。",
             "由业主按时交纳物业服务费用。"),
            ("由保险机构在责任限额范围内予以赔偿。",
             "由保险公司在责任限额范围内予以赔偿。"),
            ("由校方承担侵权责任。",
             "由学校承担侵权责任。"),
            ("由商家承担赔偿责任。",
             "由食品经营者承担赔偿责任。"),
        ]
        for claim, cite in pairs:
            with self.subTest(claim=claim):
                rs = _reasons({"claim": claim, "citation_text": cite})
                self.assertFalse(any("机关对调" in r for r in rs),
                                 f"仍报机关对调：{rs}")

    def test_synthetic_swap_still_conflicts(self):
        """合成对调：表外主体对调仍须报机关对调（同义词表不许过宽）。"""
        rs = _reasons({"claim": "由学校承担侵权责任。",
                       "citation_text": "由监护人承担侵权责任。"})
        self.assertTrue(any("机关对调" in r for r in rs), f"未报机关对调：{rs}")


class TestA10Expansion20261212(unittest.TestCase):
    """A10 扩表复测（2026-12-12，第 18 轮，预注册跑前冻结）。

    12-04 暂不收的两组上下位关系本轮定案：
    - 医院⊂医疗机构：方向性收录。论断用下位（医院）、引文用上位
      （医疗机构）是忠实实例化，不报机关对调；反向（论断上位、
      引文下位）是范围扩张，仍须报机关对调。不许对称入同义词组。
    - 校园／学校：不收。校园是场所、学校是主体，「校园周边≈学校
      周边」（c2-11）靠词面覆盖已判 supports；入主体表会把
      「由校园承担」这类范畴错误也放行。两向均仍须报机关对调。
    附带残留 quirk（12-11 v7 轮登记）：「一律」被 _extract_numbers
    抽成数字 1。「一律／一概」是全称副词、永不表数量，抽数字前
    掩码；真数量（一万元／一年）不受影响。
    """

    def test_hospital_hyponym_claim_no_conflict(self):
        for claim, cite in [
            ("由医院承担赔偿责任。", "由医疗机构承担赔偿责任。"),
            ("由医院的实验室负责严格管理。",
             "由医疗机构的实验室负责严格管理。"),
        ]:
            with self.subTest(claim=claim):
                rs = _reasons({"claim": claim, "citation_text": cite})
                self.assertFalse(any("机关对调" in r for r in rs),
                                 f"仍报机关对调：{rs}")

    def test_medical_hypernym_claim_still_conflicts(self):
        rs = _reasons({"claim": "由医疗机构承担赔偿责任。",
                       "citation_text": "由医院承担赔偿责任。"})
        self.assertTrue(any("机关对调" in r for r in rs),
                        f"上位扩张未报机关对调：{rs}")

    def test_campus_not_subject_synonym(self):
        for claim, cite in [
            ("由校园承担侵权责任。", "由学校承担侵权责任。"),
            ("由学校承担侵权责任。", "由校园承担侵权责任。"),
        ]:
            with self.subTest(claim=claim):
                rs = _reasons({"claim": claim, "citation_text": cite})
                self.assertTrue(any("机关对调" in r for r in rs),
                                f"校园/学校不应入表：{rs}")

    def test_yilu_yigai_not_numbers(self):
        self.assertEqual(srv._extract_numbers("一律限期拆除"), [])
        self.assertEqual(srv._extract_numbers("一概不予受理"), [])
        self.assertIn((1.0, "万元"), srv._extract_numbers("处一万元罚款"))
        self.assertIn((1.0, "年"), srv._extract_numbers("处一年有期徒刑"))


if __name__ == "__main__":
    unittest.main()
