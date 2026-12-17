#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""cn-law-verify 快照增量更新器（857 新增，离线运行，非 MCP 工具）。

与全量构建（build_snapshot.py）的分工：构建器负责「从无到有」，
本工具负责「保鲜」——
1. 逐部比对：对库内每部法规拉一次详情页元数据（效力代码/公布日/
   施行日），与库内记录不一致才整部重建（修订法、新效力状态都走
   这条路），一致的零下载、不重切；
2. 新法并入：枚举清单（data/enumeration.jsonl）与库内 bbbs 做差集，
   新公布的法规按 --max-new 限量并入（默认 20 部/次，防止单次
   运行失控），剩余下轮继续。

纪律与构建器同源：串行＋间隔（默认 2 秒）、单部失败不中断、
结果如实落盘（data/update_log.jsonl 逐轮追加＋结尾覆盖 meta）。

用法：
    python3 tools/update_snapshot.py                 # 全量比对＋并入新法
    python3 tools/update_snapshot.py --max-new 0     # 只比对、不并入
    python3 tools/update_snapshot.py --limit-checks 50   # 只比对前 50 部（巡检）
    python3 tools/update_snapshot.py --max-new 0 --offset-checks 50 \
        --limit-checks 50   # 巡检下一片（标题序第 51-100 部，2026-12-14）
"""

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tools"))
sys.path.insert(0, os.path.join(ROOT, "server"))

import build_snapshot as bs  # noqa: E402
import cn_law_verify_server as srv  # noqa: E402

DEFAULT_DB = os.path.join(ROOT, "data", "snapshot.db")
DEFAULT_IDS = os.path.join(ROOT, "data", "enumeration.jsonl")
DEFAULT_LOG = os.path.join(ROOT, "data", "update_log.jsonl")


def find_superseding_version(details, bbbs, title):
    """旧版效力变已修改/已废止时，从详情 lsyg 沿革里找同名现行版。

    2026-12-16 A3 切片实测：《审计法实施条例》2010 版变已修改、
    2026 版已施行，只重建旧 bbbs 会让快照继续供旧版条文。候选须
    同名、非本版，且详情 sxx=3（有效）；多候选取公布日最新者。
    任一候选详情取不到就跳过该候选（不把取不到当证据）。
    返回新版 bbbs 或 None。
    """
    best = None
    for item in details.get("lsyg") or []:
        cand = item.get("bbbs") or ""
        if not cand or cand == bbbs:
            continue
        if srv.clean_title(item.get("title") or "") != title:
            continue
        try:
            cand_details = srv.fetch_law_details(cand)
        except Exception:
            continue
        _zh, _en, cand_code = srv.map_status(cand_details.get("sxx"))
        if cand_code != 3:
            continue
        cand_gbrq = cand_details.get("gbrq") or item.get("gbrq") or ""
        if best is None or cand_gbrq > best[1]:
            best = (cand, cand_gbrq)
    return best[0] if best else None


def renamed_successor_title(title):
    """改名继任候选名：只去掉「暂行／试行」（2026-12-17 A18）。

    《事业单位登记管理暂行条例》废止后继任法去「暂行」，
    lsyg 为空、同名换版够不着。无此词返回 None，不猜其他改名。
    """
    for word in ("暂行", "试行"):
        if word in title:
            cand = title.replace(word, "", 1)
            return cand if cand and cand != title else None
    return None


def find_renamed_successor(title):
    """精确检索改名继任法：标题全等且详情 sxx=3 才认，取公布日最新。

    返回 (bbbs, 候选名) 或 None；检索／详情失败一律跳过，
    不把取不到当证据。
    """
    cand_title = renamed_successor_title(title)
    if not cand_title:
        return None
    try:
        _total, rows = srv.flk_search_rows(
            cand_title, search_type=1, search_range=1, page_size=20)
    except Exception:
        return None
    best = None
    for row in rows or []:
        if srv.clean_title(row.get("title") or "") != cand_title:
            continue
        cand = row.get("bbbs") or ""
        if not cand:
            continue
        try:
            details = srv.fetch_law_details(cand)
        except Exception:
            continue
        _zh, _en, code = srv.map_status(details.get("sxx"))
        if code != 3:
            continue
        gbrq = details.get("gbrq") or row.get("gbrq") or ""
        if best is None or gbrq > best[1]:
            best = (cand, gbrq)
    return (best[0], cand_title) if best else None


def append_enumeration(ids_path, bbbs, title):
    """枚举清单无此 bbbs 时追加一行（改名继任法并入后登记）。"""
    if not os.path.exists(ids_path):
        return False
    with open(ids_path, encoding="utf-8") as fh:
        for line in fh:
            if line.strip() and json.loads(line).get("bbbs") == bbbs:
                return False
    with open(ids_path, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(
            {"bbbs": bbbs, "title": title, "status_code": 3},
            ensure_ascii=False) + "\n")
    return True


def sync_enumeration(ids_path, old_bbbs, new_bbbs):
    """换版成功后把枚举清单该条 bbbs 同步为现行版（2026-12-17）。

    不同步的后果：新法差集按「枚举 bbbs 不在库内」取候选，
    已废止旧版会被当新法重新并入。清单不存在或无此条时返回
    False 且不改文件；命中才整文件重写该一行、其余原样。
    """
    if not os.path.exists(ids_path):
        return False
    with open(ids_path, encoding="utf-8") as fh:
        lines = fh.read().splitlines()
    changed = False
    out = []
    for line in lines:
        if line.strip():
            row = json.loads(line)
            if row.get("bbbs") == old_bbbs:
                row["bbbs"] = new_bbbs
                row["status_code"] = 3
                line = json.dumps(row, ensure_ascii=False)
                changed = True
        out.append(line)
    if changed:
        with open(ids_path, "w", encoding="utf-8") as fh:
            fh.write("\n".join(out) + "\n")
    return changed


def main() -> int:
    ap = argparse.ArgumentParser(description="cn-law-verify 快照增量更新器")
    ap.add_argument("--db", default=DEFAULT_DB)
    ap.add_argument("--ids", default=DEFAULT_IDS,
                    help="枚举清单 JSONL（新法差集来源）")
    ap.add_argument("--max-new", type=int, default=20,
                    help="本轮最多并入的新法部数（默认 20，0=不并入）")
    ap.add_argument("--limit-checks", type=int, default=0,
                    help="只比对 N 部（0=全部）")
    ap.add_argument("--offset-checks", type=int, default=0,
                    help="比对起点偏移（标题序跳过前 N 部，巡检轮转用）")
    ap.add_argument("--delay", type=float, default=2.0)
    ap.add_argument("--log", default=DEFAULT_LOG)
    args = ap.parse_args()

    conn = bs.init_db(args.db)
    rows = conn.execute(
        "SELECT bbbs, title, status_code, promulgated, effective_from "
        "FROM laws ORDER BY title").fetchall()
    if args.offset_checks:
        rows = rows[args.offset_checks:]
    if args.limit_checks:
        rows = rows[:args.limit_checks]
    print(f"增量更新：库内共比对 {len(rows)} 部（偏移 "
          f"{args.offset_checks}）；新法并入上限 "
          f"{args.max_new} 部", flush=True)

    checked = changed = rebuilt = check_failed = 0
    changes = []
    for bbbs, title, code, gbrq, sxrq in rows:
        try:
            details = srv.fetch_law_details(bbbs)
        except Exception as e:  # 单部失败不中断
            check_failed += 1
            changes.append({"bbbs": bbbs, "title": title,
                            "error": f"{type(e).__name__}: {e}"})
            continue
        checked += 1
        _zh, _en, new_code = srv.map_status(details.get("sxx"))
        new_gbrq = details.get("gbrq") or ""
        new_sxrq = details.get("sxrq") or ""
        if (new_code, new_gbrq, new_sxrq) != (code, gbrq or "", sxrq or ""):
            changed += 1
            # 已修改/已废止且有同名现行版：建新版成功后才删旧版，
            # 快照恒供现行版；无现行版或新版建库失败则回退旧版重建。
            superseded_by = None
            renamed_successor = None
            entry = None
            if new_code in (1, 2):
                cand = find_superseding_version(details, bbbs, title)
                if cand:
                    cand_entry = bs.build_one_by_id(
                        conn, cand, title, args.delay)
                    if cand_entry["ok"]:
                        conn.execute(
                            "DELETE FROM articles WHERE bbbs=?", (bbbs,))
                        conn.execute(
                            "DELETE FROM laws WHERE bbbs=?", (bbbs,))
                        conn.commit()
                        superseded_by = cand
                        entry = cand_entry
                        sync_enumeration(args.ids, bbbs, cand)
            if entry is None and new_code in (1, 2):
                # 改名继任（A18）：去暂行/试行的现行法并入，
                # 旧版保留并在下方重建标废止，不删。
                found = find_renamed_successor(title)
                if found:
                    succ_bbbs, succ_title = found
                    exists = conn.execute(
                        "SELECT 1 FROM laws WHERE bbbs=?",
                        (succ_bbbs,)).fetchone()
                    if exists:
                        renamed_successor = {
                            "bbbs": succ_bbbs, "title": succ_title}
                    else:
                        succ_entry = bs.build_one_by_id(
                            conn, succ_bbbs, succ_title, args.delay)
                        if succ_entry["ok"]:
                            renamed_successor = {
                                "bbbs": succ_bbbs, "title": succ_title}
                            append_enumeration(
                                args.ids, succ_bbbs, succ_title)
            if entry is None:
                entry = bs.build_one_by_id(conn, bbbs, title, args.delay)
            if entry["ok"]:
                rebuilt += 1
            change = {
                "bbbs": bbbs, "title": title,
                "from": {"status_code": code, "promulgated": gbrq,
                         "effective_from": sxrq},
                "to": {"status_code": new_code, "promulgated": new_gbrq,
                       "effective_from": new_sxrq},
                "rebuilt": entry["ok"],
                "error": entry.get("error"),
            }
            if superseded_by:
                change["superseded_by"] = superseded_by
            if renamed_successor:
                change["renamed_successor"] = renamed_successor
            changes.append(change)
            print(f"  变化：《{title}》效力/日期有变 → 重建 "
                  f"{'成功' if entry['ok'] else '失败'}"
                  + (f"（已换现行版 {superseded_by}）"
                     if superseded_by else ""), flush=True)
        if args.delay:
            time.sleep(args.delay)

    added = add_failed = 0
    new_laws = []
    new_failed_items = []  # 2026-12-05 第 10 轮：失败只记数不记名已修——逐条留名
    if args.max_new > 0 and os.path.exists(args.ids):
        with open(args.ids, encoding="utf-8") as fh:
            enum_rows = [json.loads(line) for line in fh if line.strip()]
        in_db = bs.existing_ids(conn)
        fresh = [r for r in enum_rows if r["bbbs"] not in in_db]
        for row in fresh[:args.max_new]:
            entry = bs.build_one_by_id(conn, row["bbbs"], row["title"],
                                       args.delay)
            if entry["ok"]:
                added += 1
                new_laws.append(row["title"])
            else:
                add_failed += 1
                new_failed_items.append({
                    "bbbs": row["bbbs"], "title": row["title"],
                    "error": entry.get("error") or ""})

    bs.write_meta(conn, bs.rebuild_coverage(conn))
    total_laws = conn.execute("SELECT COUNT(*) FROM laws").fetchone()[0]
    total_arts = conn.execute("SELECT COUNT(*) FROM articles").fetchone()[0]
    summary = {
        "ran_at": datetime.now(timezone.utc).isoformat(),
        "check_offset": args.offset_checks,
        "check_limit": args.limit_checks,
        "checked": checked, "check_failed": check_failed,
        "changed": changed, "rebuilt": rebuilt,
        "new_added": added, "new_failed": add_failed,
        "new_laws": new_laws, "changes": changes,
        "new_failed_items": new_failed_items,
        "library": {"laws": total_laws, "articles": total_arts},
    }
    with open(args.log, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(summary, ensure_ascii=False) + "\n")
    print(f"完成：比对 {checked} 部（失败 {check_failed}），变化 {changed} 部"
          f"（重建成功 {rebuilt}），新并入 {added} 部（失败 {add_failed}）；"
          f"库内共 {total_laws} 部 / {total_arts} 条")
    for item in new_failed_items:
        print(f"  新法失败：《{item['title']}》{item['error']}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
