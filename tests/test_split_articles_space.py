"""切条条号空格容忍回归（2026-12-17，刑诉法解释补库发现）。

预注册（跑基线前写定，跑后不改期望）：
  背景：最高人民法院关于适用《中华人民共和国刑事诉讼法》的解释
  官方 DOCX 中第二百七十一条、第三百七十二条写作「第二百七十一 条」
  「第三百七十二 条」（条号与「条」之间有空格），旧 _ARTICLE_HEAD_RE
  不认，两条被合并进前一条，快照只切出 653 条（条号至 655，缺
  271／372）。全库审计：嵌入式「第… 条」仅此 2 处。
  目标：
  ① split_articles 对空格条号正常起条，文本不串入前一条；
  ② extract_article 能取到空格条号的条文，且前一条不含后一条文本；
  ③ 无空格的正常条号行为不变。
全部离线，不碰快照库与官方源。
运行：python3 -m unittest tests.test_split_articles_space -v
"""
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "server"))

import cn_law_verify_server as srv  # noqa: E402

PARAS = [
    "第二百七十条当庭出示的证据，应当在质证后当庭移交。",
    "第二百七十一 条法庭对证据有疑问的，可以宣布休庭。",
    "有关情况，应当记录在案。",
    "第二百七十二条公诉人申请出示证据的，辩护方可以提出异议。",
]


class TestSplitArticlesSpace20261217(unittest.TestCase):
    def test_split_space_heading(self):
        arts = srv.split_articles(PARAS)
        self.assertEqual([a["num"] for a in arts], [270, 271, 272])
        self.assertEqual(arts[1]["heading"], "第二百七十一条")
        self.assertIn("宣布休庭", arts[1]["text"])
        self.assertIn("记录在案", arts[1]["text"])
        self.assertNotIn("宣布休庭", arts[0]["text"])

    def test_extract_space_heading(self):
        got = srv.extract_article(PARAS, 271)
        self.assertIsNotNone(got)
        self.assertIn("宣布休庭", got["text"])
        prev = srv.extract_article(PARAS, 270)
        self.assertNotIn("宣布休庭", prev["text"])

    def test_normal_heading_unchanged(self):
        arts = srv.split_articles(["第一条甲。", "第二条乙。"])
        self.assertEqual([a["num"] for a in arts], [1, 2])


if __name__ == "__main__":
    unittest.main()
