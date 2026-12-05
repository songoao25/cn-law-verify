"""update_snapshot 新法拉取核查回归（2026-12-05，第 10 轮）。

预注册（跑前冻结，跑后不改）：
  背景：2026-12-04 巡检（--limit-checks 50，默认 --max-new 20）新法
  并入 0 部、失败 20 部，且 20 部失败标题未留名（巡检工具只记数不记
  名）；同轮巡检摘要亦未落入 data/update_log.jsonl（末条仍为 12-03，
  原因未明，见 OPT-LOG 本轮）。本轮实测核查失败根因（见 OPT-LOG）：
  枚举清单前 20 条待并入项均为人大决定/若干规定类，其 DOCX 能取回
  （约 16KB）但全文切不出任何条文——决定类单篇公文无条文结构，
  属结构性失败，重试也不会变；fetch/解析本身失败时则抛 SourceError，
  与结构性失败文本不同。
  目标：
  ① build_one_by_id 对结构性失败（「官方全文未切出任何条文」、
  「详情页标题不一致」）只试一次，不重试、不睡 8 秒；
  ② 瞬时失败仍重试至多 4 次，第 2 次成功即停；
  ③ update_snapshot 摘要新增 new_failed_items（bbbs／title／error
  逐条），失败标题留名，不再只记数。
  本文件全部离线（_build_one_by_id_once／fetch_law_details／
  build_one_by_id 均打桩），不碰真实快照库与官方源。

运行：python3 -m unittest tests.test_update_snapshot -v
"""
import json
import os
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "tools"))
sys.path.insert(0, str(ROOT / "server"))

import build_snapshot as bs  # noqa: E402
import update_snapshot as ups  # noqa: E402

STRUCTURAL_NO_ARTICLES = "官方全文未切出任何条文"
STRUCTURAL_TITLE = ("详情页标题不一致（清单《甲法》，详情《乙法》），"
                    "为防张冠李戴不入库")
TRANSIENT = "SourceError: 向官方源发请求这一步没走通：连接被对方中途断开"


class TestBuildOneByIdRetry(unittest.TestCase):
    def _run(self, errors):
        """errors：按调用次序返回的错误文本（None 表示成功）。返回调用次数。"""
        calls = {"n": 0}

        def fake_once(conn, bbbs, title):
            i = calls["n"]
            calls["n"] += 1
            err = errors[min(i, len(errors) - 1)]
            if err is None:
                return {"title": title, "ok": True}
            return {"title": title, "ok": False, "error": err}

        with mock.patch.object(bs, "_build_one_by_id_once",
                               side_effect=fake_once):
            with mock.patch("time.sleep") as sleep:
                entry = bs.build_one_by_id(None, "bbbs-x", "甲法", 0)
        return calls["n"], sleep.call_count, entry

    def test_no_articles_structural_no_retry(self):
        """结构性失败「未切出任何条文」只试一次，不重试不睡。"""
        n, sleeps, entry = self._run([STRUCTURAL_NO_ARTICLES])
        self.assertEqual(n, 1)
        self.assertEqual(sleeps, 0)
        self.assertFalse(entry["ok"])

    def test_title_mismatch_structural_no_retry(self):
        """结构性失败「标题不一致」只试一次，不重试不睡。"""
        n, sleeps, entry = self._run([STRUCTURAL_TITLE])
        self.assertEqual(n, 1)
        self.assertEqual(sleeps, 0)
        self.assertFalse(entry["ok"])

    def test_transient_error_retries_four_times(self):
        """瞬时失败重试至多 4 次（3 次 8 秒间隔）。"""
        n, sleeps, entry = self._run([TRANSIENT])
        self.assertEqual(n, 4)
        self.assertEqual(sleeps, 3)
        self.assertFalse(entry["ok"])

    def test_success_second_attempt_stops(self):
        """第 2 次成功即停，不多试。"""
        n, sleeps, entry = self._run([TRANSIENT, None])
        self.assertEqual(n, 2)
        self.assertEqual(sleeps, 1)
        self.assertTrue(entry["ok"])


class TestUpdateSummaryLogsFailedTitles(unittest.TestCase):
    def test_new_failed_items_named(self):
        """摘要 new_failed_items 逐条留名（bbbs／title／error）。"""
        with tempfile.TemporaryDirectory() as td:
            db = os.path.join(td, "snap.db")
            conn = bs.init_db(db)
            conn.execute(
                "INSERT INTO laws VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                ("bbbs-in-db", "测试法", "", "", "2020-01-01",
                 "2020-01-01", 3, "https://example.invalid/x", "[]",
                 1, "2026-12-05T00:00:00+00:00"))
            conn.commit()
            conn.close()
            enum = os.path.join(td, "enum.jsonl")
            Path(enum).write_text(
                "".join(json.dumps(
                    {"bbbs": f"bbbs-new-{i}", "title": f"新法{i}法"},
                    ensure_ascii=False) + "\n" for i in (1, 2)),
                encoding="utf-8")
            log = os.path.join(td, "update_log.jsonl")
            argv = ["update_snapshot.py", "--db", db, "--ids", enum,
                    "--max-new", "2", "--limit-checks", "1",
                    "--delay", "0", "--log", log]
            failed = []

            def fake_build(conn, bbbs, title, delay):
                failed.append(title)
                return {"title": title, "ok": False,
                        "error": STRUCTURAL_NO_ARTICLES}

            with mock.patch.object(sys, "argv", argv):
                with mock.patch.object(
                        bs, "build_one_by_id",
                        side_effect=fake_build):
                    with mock.patch.object(
                            sys.modules["cn_law_verify_server"],
                            "fetch_law_details",
                            return_value={"sxx": "3",
                                          "gbrq": "2020-01-01",
                                          "sxrq": "2020-01-01"}):
                        self.assertEqual(ups.main(), 0)
            summary = json.loads(
                Path(log).read_text(encoding="utf-8").strip()
                .splitlines()[-1])
            self.assertEqual(summary["new_failed"], 2)
            self.assertEqual(summary["new_added"], 0)
            self.assertEqual(
                [i["title"] for i in summary["new_failed_items"]],
                ["新法1法", "新法2法"])
            self.assertTrue(all(
                i["error"] == STRUCTURAL_NO_ARTICLES and i["bbbs"]
                for i in summary["new_failed_items"]))
            self.assertEqual(failed, ["新法1法", "新法2法"])
            conn = sqlite3.connect(db)
            self.assertEqual(
                conn.execute("SELECT COUNT(*) FROM laws").fetchone()[0], 1)
            conn.close()


if __name__ == "__main__":
    unittest.main()
