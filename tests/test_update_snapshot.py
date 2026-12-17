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


class TestOffsetChecks20261214(unittest.TestCase):
    """预注册（2026-12-14，跑基线前写定）：--limit-checks 恒取标题序
    前 N 部，A3 巡检多轮只查同一批前 50 部、其余 840 部从未轮转。
    目标：新增 --offset-checks，--offset-checks 50 --limit-checks 50
    只比对标题序第 51-100 部；摘要落盘 check_offset/check_limit；
    不带 offset 时行为不变（前 N 部）。"""

    def _run(self, extra_argv):
        with tempfile.TemporaryDirectory() as td:
            db = os.path.join(td, "snap.db")
            conn = bs.init_db(db)
            for i in range(1, 6):
                conn.execute(
                    "INSERT INTO laws VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                    (f"bbbs-{i}", f"测试{i}法", "", "", "2020-01-01",
                     "2020-01-01", 3, "https://example.invalid/x", "[]",
                     1, "2026-12-14T00:00:00+00:00"))
            conn.commit()
            conn.close()
            log = os.path.join(td, "update_log.jsonl")
            argv = ["update_snapshot.py", "--db", db, "--max-new", "0",
                    "--delay", "0", "--log", log] + extra_argv
            seen = []

            def fake_fetch(bbbs):
                seen.append(bbbs)
                return {"sxx": "3", "gbrq": "2020-01-01",
                        "sxrq": "2020-01-01"}

            with mock.patch.object(sys, "argv", argv):
                with mock.patch.object(
                        sys.modules["cn_law_verify_server"],
                        "fetch_law_details", side_effect=fake_fetch):
                    self.assertEqual(ups.main(), 0)
            summary = json.loads(
                Path(log).read_text(encoding="utf-8").strip()
                .splitlines()[-1])
            return seen, summary

    def test_offset_slice(self):
        seen, summary = self._run(
            ["--offset-checks", "2", "--limit-checks", "2"])
        self.assertEqual(seen, ["bbbs-3", "bbbs-4"])
        self.assertEqual(summary["check_offset"], 2)
        self.assertEqual(summary["check_limit"], 2)
        self.assertEqual(summary["checked"], 2)

    def test_default_no_offset_unchanged(self):
        seen, summary = self._run(["--limit-checks", "2"])
        self.assertEqual(seen, ["bbbs-1", "bbbs-2"])
        self.assertEqual(summary["check_offset"], 0)


if __name__ == "__main__":
    unittest.main()


class TestSupersededVersion20261216(unittest.TestCase):
    """预注册（2026-12-16，跑基线前写定）：A3 切片 offset=150 实测
    《审计法实施条例》2010 版效力 3->2（已修改），官方源已有 2026 版
    （有效、2026-12-01 施行），但 update_snapshot 只重建旧 bbbs、
    快照继续供旧版条文。目标：效力变 1/2 且 lsyg 有同名现行版
    （sxx=3）时，建新版、删旧版，摘要记 superseded_by；无现行版
    或新版建库失败时保持旧版重建行为，不丢库。"""

    def _run(self, new_build_ok=True, has_new=True):
        with tempfile.TemporaryDirectory() as td:
            db = os.path.join(td, "snap.db")
            conn = bs.init_db(db)
            conn.execute(
                "INSERT INTO laws VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                ("bbbs-old", "测试条例", "", "", "2010-02-11", "",
                 3, "https://example.invalid/old", "[]", 1,
                 "2026-11-23T00:00:00+00:00"))
            conn.execute(
                "INSERT INTO articles VALUES (?,?,?,?,?)",
                ("bbbs-old", 1, 0, "第一条", "旧版条文"))
            conn.commit()
            conn.close()
            log = os.path.join(td, "update_log.jsonl")
            argv = ["update_snapshot.py", "--db", db, "--max-new", "0",
                    "--delay", "0", "--log", log]
            lsyg = [{"bbbs": "bbbs-old", "title": "测试条例",
                     "gbrq": "2010-02-11", "highLight": True}]
            if has_new:
                lsyg.insert(0, {"bbbs": "bbbs-new", "title": "测试条例",
                                "gbrq": "2026-09-19",
                                "highLight": False})

            def fake_fetch(bbbs):
                if bbbs == "bbbs-new":
                    return {"sxx": 3, "gbrq": "2026-09-19",
                            "sxrq": "2026-12-01", "title": "测试条例"}
                return {"sxx": 2, "gbrq": "2010-02-11", "sxrq": None,
                        "title": "测试条例", "lsyg": lsyg}

            def fake_build(conn, bbbs, title, delay):
                if bbbs == "bbbs-new" and not new_build_ok:
                    return {"title": title, "ok": False,
                            "error": "SourceError: 断连"}
                conn.execute(
                    "INSERT OR REPLACE INTO laws VALUES "
                    "(?,?,?,?,?,?,?,?,?,?,?)",
                    (bbbs, title, "", "", "2026-09-19", "2026-12-01",
                     3, "https://example.invalid/x", "[]", 1,
                     "2026-12-16T00:00:00+00:00"))
                conn.commit()
                return {"title": title, "ok": True, "id": bbbs}

            with mock.patch.object(sys, "argv", argv):
                with mock.patch.object(bs, "build_one_by_id",
                                       side_effect=fake_build):
                    with mock.patch.object(
                            sys.modules["cn_law_verify_server"],
                            "fetch_law_details", side_effect=fake_fetch):
                        self.assertEqual(ups.main(), 0)
            summary = json.loads(
                Path(log).read_text(encoding="utf-8").strip()
                .splitlines()[-1])
            conn = sqlite3.connect(db)
            ids = [r[0] for r in conn.execute(
                "SELECT bbbs FROM laws ORDER BY bbbs")]
            arts = [r[0] for r in conn.execute(
                "SELECT bbbs FROM articles ORDER BY bbbs")]
            conn.close()
            return summary, ids, arts

    def test_superseded_replaced_by_current_version(self):
        summary, ids, arts = self._run()
        self.assertEqual(ids, ["bbbs-new"])
        self.assertEqual(arts, [])
        self.assertEqual(summary["changes"][0]["superseded_by"],
                         "bbbs-new")
        self.assertTrue(summary["changes"][0]["rebuilt"])

    def test_no_current_version_keeps_old(self):
        summary, ids, _arts = self._run(has_new=False)
        self.assertEqual(ids, ["bbbs-old"])
        self.assertNotIn("superseded_by", summary["changes"][0])

    def test_new_build_failure_keeps_old(self):
        summary, ids, _arts = self._run(new_build_ok=False)
        self.assertEqual(ids, ["bbbs-old"])
        self.assertNotIn("superseded_by", summary["changes"][0])


class TestEnumerationSync20261217(unittest.TestCase):
    """预注册（2026-12-17，跑基线前写定）：A3 切片 offset=200
    《抗旱条例》换现行版后，data/enumeration.jsonl 该条 bbbs 仍停
    旧版——新法差集（枚举 bbbs 不在库内）会把已废止旧版当新法
    候选。目标：换版成功时同步枚举清单该条 bbbs 与 status_code=3；
    清单无此条或文件不存在时不报错、不改文件。"""

    def test_sync_replaces_old_bbbs(self):
        with tempfile.TemporaryDirectory() as td:
            ids = os.path.join(td, "enumeration.jsonl")
            Path(ids).write_text(
                json.dumps({"bbbs": "bbbs-old", "title": "测试条例",
                            "flxz": "行政法规", "status_code": 3,
                            "code": 210}, ensure_ascii=False) + "\n" +
                json.dumps({"bbbs": "bbbs-x", "title": "他法",
                            "status_code": 3}, ensure_ascii=False) + "\n",
                encoding="utf-8")
            changed = ups.sync_enumeration(ids, "bbbs-old", "bbbs-new")
            self.assertTrue(changed)
            rows = [json.loads(x) for x in
                    Path(ids).read_text(encoding="utf-8").splitlines()]
            self.assertEqual(rows[0]["bbbs"], "bbbs-new")
            self.assertEqual(rows[0]["status_code"], 3)
            self.assertEqual(rows[0]["code"], 210)
            self.assertEqual(rows[1]["bbbs"], "bbbs-x")

    def test_sync_no_match_or_missing_file(self):
        with tempfile.TemporaryDirectory() as td:
            ids = os.path.join(td, "enumeration.jsonl")
            Path(ids).write_text(
                json.dumps({"bbbs": "bbbs-x", "title": "他法"}) + "\n",
                encoding="utf-8")
            before = Path(ids).read_text(encoding="utf-8")
            self.assertFalse(ups.sync_enumeration(ids, "bbbs-old",
                                                  "bbbs-new"))
            self.assertEqual(Path(ids).read_text(encoding="utf-8"), before)
            self.assertFalse(ups.sync_enumeration(
                os.path.join(td, "nope.jsonl"), "a", "b"))


class TestRenamedSuccessor20261217(unittest.TestCase):
    """预注册（2026-12-17 第29轮，跑基线前写定）：A3 切片 offset=450
    《事业单位登记管理暂行条例》效力 3→1，lsyg 为空、同名换版无候选，
    但继任法《事业单位登记管理条例》（去「暂行」）2026-12-01 已施行
    且不在快照。目标：①候选名只去暂行/试行、无此词返回 None；
    ②精确检索只认标题全等且详情 sxx=3 者；③主循环并入继任法、
    旧版保留并标已废止，摘要记 renamed_successor。"""

    def test_candidate_title_strips_provisional(self):
        self.assertEqual(
            ups.renamed_successor_title("事业单位登记管理暂行条例"),
            "事业单位登记管理条例")
        self.assertEqual(
            ups.renamed_successor_title("某试行办法"), "某办法")
        self.assertIsNone(ups.renamed_successor_title("民法典"))

    def test_find_requires_exact_title_and_effective(self):
        rows = [
            {"bbbs": "x1", "title": "事业单位登记管理条例实施细则"},
            {"bbbs": "x2", "title": "事业单位登记管理条例"},
            {"bbbs": "x3", "title": "事业单位登记管理条例"},
        ]
        details = {
            "x2": {"sxx": 1, "gbrq": "2004-06-27"},
            "x3": {"sxx": 3, "gbrq": "2026-10-17"},
        }
        srv = sys.modules["cn_law_verify_server"]
        with mock.patch.object(srv, "flk_search_rows",
                               return_value=(3, rows)):
            with mock.patch.object(
                    srv, "fetch_law_details",
                    side_effect=lambda b: details[b]):
                self.assertEqual(
                    ups.find_renamed_successor("事业单位登记管理暂行条例"),
                    ("x3", "事业单位登记管理条例"))

    def test_main_adds_successor_keeps_repealed_old(self):
        with tempfile.TemporaryDirectory() as td:
            db = os.path.join(td, "snap.db")
            conn = bs.init_db(db)
            conn.execute(
                "INSERT INTO laws VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                ("bbbs-old", "测试暂行条例", "", "", "2004-06-27", "",
                 3, "https://example.invalid/old", "[]", 1,
                 "2026-11-23T00:00:00+00:00"))
            conn.commit(); conn.close()
            log = os.path.join(td, "update_log.jsonl")
            ids_path = os.path.join(td, "enumeration.jsonl")
            Path(ids_path).write_text(json.dumps(
                {"bbbs": "bbbs-old", "title": "测试暂行条例",
                 "status_code": 3}, ensure_ascii=False) + "\n",
                encoding="utf-8")
            argv = ["update_snapshot.py", "--db", db, "--ids", ids_path,
                    "--max-new", "0", "--delay", "0", "--log", log]

            def fake_fetch(bbbs):
                if bbbs == "bbbs-new":
                    return {"sxx": 3, "gbrq": "2026-10-17",
                            "sxrq": "2026-12-01", "title": "测试条例"}
                return {"sxx": 1, "gbrq": "2004-06-27", "sxrq": None,
                        "title": "测试暂行条例", "lsyg": None}

            def fake_build(conn, bbbs, title, delay):
                code = 3 if bbbs == "bbbs-new" else 1
                conn.execute(
                    "INSERT OR REPLACE INTO laws VALUES "
                    "(?,?,?,?,?,?,?,?,?,?,?)",
                    (bbbs, title, "", "", "2026-10-17", "", code,
                     "https://example.invalid/x", "[]", 1,
                     "2026-12-17T00:00:00+00:00"))
                conn.commit()
                return {"title": title, "ok": True, "id": bbbs}

            srv = sys.modules["cn_law_verify_server"]
            with mock.patch.object(sys, "argv", argv):
                with mock.patch.object(bs, "build_one_by_id",
                                       side_effect=fake_build):
                    with mock.patch.object(
                            srv, "fetch_law_details",
                            side_effect=fake_fetch):
                        with mock.patch.object(
                                srv, "flk_search_rows",
                                return_value=(1, [{
                                    "bbbs": "bbbs-new",
                                    "title": "测试条例"}])):
                            self.assertEqual(ups.main(), 0)
            summary = json.loads(
                Path(log).read_text(encoding="utf-8").strip()
                .splitlines()[-1])
            conn = sqlite3.connect(db)
            rows = conn.execute(
                "SELECT bbbs,status_code FROM laws ORDER BY bbbs"
            ).fetchall()
            conn.close()
            self.assertEqual(rows, [("bbbs-new", 3), ("bbbs-old", 1)])
            self.assertEqual(
                summary["changes"][0]["renamed_successor"],
                {"bbbs": "bbbs-new", "title": "测试条例"})
            enum = [json.loads(x) for x in
                    Path(ids_path).read_text(encoding="utf-8").splitlines()]
            self.assertIn("bbbs-new", [r["bbbs"] for r in enum])
