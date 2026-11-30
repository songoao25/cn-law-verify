#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""sync_snapshot_to_d1.py — 把本地快照库 snapshot.db 同步到 Cloudflare D1（clv-db）。

884 移植件：云端 Worker（cloud/worker.js）的数据面就是这份 D1。本地
snapshot.db 仍是唯一正本；本脚本负责把正本搬上云并保持增量同步。

用法：
    python3 tools/sync_snapshot_to_d1.py --init          # 建表（幂等，可重复跑）
    python3 tools/sync_snapshot_to_d1.py --full          # 全量导入（清空重灌）
    python3 tools/sync_snapshot_to_d1.py --incremental   # 增量同步（按内容哈希 diff）
    python3 tools/sync_snapshot_to_d1.py --incremental --dry-run  # 只打印计划写量，不写库
    python3 tools/sync_snapshot_to_d1.py --full --limit 300   # 只灌前 300 条（小批验证）
    python3 tools/sync_snapshot_to_d1.py --stats         # 只读：远端行数

通道分工：写走 wrangler d1 execute --remote --file（多语句文件，
meta 计数可回读）；读走 D1 REST 单查（cf.py 的 cf_request）。凭据均
为连接器 surrogate，本脚本不接触、不打印任何真实密钥。

D1 写额度提示：全量约 4.5 万行正本写入＋FTS 索引行，跑 --full 前先
看当日账号 D1 写余量（额度总览）；增量只写有变化的法规，通常几十行级。
增量时 law_names／coverage／meta 只写差量（A7 修，2026-11-30），
不再全量重写两张辅助表；单轮增量写量须 <1000 行，超线先停下汇报。
"""

import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import unicodedata

sys.path.insert(0, "/opt/muse/skills/custom-connector-setup/bin")
sys.path.insert(0, os.path.expanduser(
    "~/workspace/custom-connectors/custom.cloudflare/bin"))
from cf import cf_request  # noqa: E402
from dynamic_credentials import dynamic_credential_entry  # noqa: E402

ACCOUNT_ID = "e21f389344caa38ff8027ebd794865a0"
DB_ID = "f8233a2d-1894-4538-a277-0894b0af285c"  # clv-db
DB_NAME = "clv-db"
ROOT = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(ROOT, "..", "data", "snapshot.db")
CLOUD_DIR = os.path.join(ROOT, "..", "cloud")
WRANGLER = os.path.expanduser(
    "~/workspace/tools/wrangler-pkg/node_modules/.bin/wrangler")
CHUNK_STMTS = 1500  # 每个 SQL 文件的语句上限

# 全部 WITHOUT ROWID：主键即表本身，每行插入只计 1 行写（884 实测：
# rowid 表＋PK 索引＋二级索引时 articles 每行计 3 写，全量会把当日
# 10 万写额度冲爆；WITHOUT ROWID 后全量约 9.3 万行可装下）。
SCHEMA = [
    "CREATE TABLE IF NOT EXISTS laws ("
    " bbbs TEXT PRIMARY KEY, title TEXT, authority TEXT, category TEXT,"
    " promulgated TEXT, effective_from TEXT, status_code INTEGER,"
    " source_url TEXT, toc_json TEXT, article_count INTEGER,"
    " fetched_at TEXT) WITHOUT ROWID",
    "CREATE TABLE IF NOT EXISTS articles ("
    " bbbs TEXT NOT NULL, num INTEGER NOT NULL, sub INTEGER NOT NULL,"
    " heading TEXT, text TEXT, seq INTEGER,"
    " PRIMARY KEY (bbbs, num, sub)) WITHOUT ROWID",
    "CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT)"
    " WITHOUT ROWID",
    "CREATE TABLE IF NOT EXISTS law_names (title TEXT PRIMARY KEY)"
    " WITHOUT ROWID",
    "CREATE TABLE IF NOT EXISTS sync_hashes ("
    " bbbs TEXT PRIMARY KEY, hash TEXT) WITHOUT ROWID",
    # meta.coverage 的 JSON 有 165KB、单语句超 D1 上限（SQLITE_TOOBIG），
    # 故拆独立表；服务端逻辑只用 id→title 两列。
    "CREATE TABLE IF NOT EXISTS coverage ("
    " id TEXT PRIMARY KEY, title TEXT) WITHOUT ROWID",
    # 法名精确查走索引（无索引时全表扫 869 行/次）；laws 仅 869 行，
    # 索引带来的写成本可忽略。articles 不建二级索引（4.4 万行写成本
    # 划不来，其查询全走主键与 FTS）。
    "CREATE INDEX IF NOT EXISTS idx_laws_title ON laws(title)",
    "CREATE VIRTUAL TABLE IF NOT EXISTS articles_fts USING fts5("
    " tok, bbbs UNINDEXED, num UNINDEXED, sub UNINDEXED,"
    " heading UNINDEXED)",
]

_totals = {"rows_written": 0, "rows_read": 0, "files": 0}
_DRY_RUN = False  # --dry-run 时只打印计划写量，不执行任何写操作


def q(v):
    """SQL 字面量转义（SQLite 单引号规则）。"""
    if v is None:
        return "NULL"
    if isinstance(v, (int, float)):
        return str(v)
    return "'" + str(v).replace("'", "''") + "'"


def run_sql_text(sql_text, label=""):
    """把一段 SQL 写临时文件经 wrangler 执行，累计 meta 计数。"""
    fd, path = tempfile.mkstemp(suffix=".sql", prefix="clv-sync-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(sql_text)
        entry = dynamic_credential_entry("custom.cloudflare")
        env = dict(os.environ)
        env["CLOUDFLARE_API_TOKEN"] = entry["surrogate"]
        env["CLOUDFLARE_ACCOUNT_ID"] = ACCOUNT_ID
        env["NODE_USE_ENV_PROXY"] = "1"
        env["CI"] = "true"
        env["WRANGLER_SEND_METRICS"] = "false"
        proc = subprocess.run(
            [WRANGLER, "d1", "execute", DB_NAME, "--remote",
             "--file", path, "--json"],
            env=env, cwd=CLOUD_DIR, capture_output=True, text=True,
            timeout=900)
        if proc.returncode != 0:
            raise RuntimeError(f"wrangler 执行失败（{label}）："
                               f"{proc.stderr[-800:]}")
        start = proc.stdout.find("[")
        results = json.loads(proc.stdout[start:])
        for r in results:
            meta = (r or {}).get("meta") or {}
            _totals["rows_written"] += meta.get("rows_written") or 0
            _totals["rows_read"] += meta.get("rows_read") or 0
        _totals["files"] += 1
    finally:
        os.unlink(path)


def run_stmts(stmts, label=""):
    """语句列表分文件执行（每文件 ≤CHUNK_STMTS 条）。
    dry-run 时只打印计划语句数，不执行。"""
    if _DRY_RUN:
        print(f"  [DRY-RUN {label}] {len(stmts)} stmts planned "
              f"(not executed)", flush=True)
        _totals["rows_written"] += len(stmts)
        return
    for i in range(0, len(stmts), CHUNK_STMTS):
        chunk = stmts[i:i + CHUNK_STMTS]
        run_sql_text(";\n".join(chunk) + ";\n",
                     f"{label}#{i // CHUNK_STMTS}")
        print(f"  [{label}] {min(i + CHUNK_STMTS, len(stmts))}/"
              f"{len(stmts)} stmts, rows_written="
              f"{_totals['rows_written']}", flush=True)


def d1_query(sql, params=()):
    status, resp = cf_request(
        "POST", f"/accounts/{ACCOUNT_ID}/d1/database/{DB_ID}/query",
        body={"sql": sql, "params": list(params)}, timeout=120)
    if status != 200 or not resp.get("success"):
        raise RuntimeError(f"D1 查询失败 HTTP {status}: "
                           f"{json.dumps(resp, ensure_ascii=False)[:400]}")
    result = resp["result"]
    if isinstance(result, list):
        result = result[0] if result else {}
    return result.get("results") or []


def fts_tokens(text):
    """清洗字符流 → 一元组＋二元组 token（空格连接）。

    只保留 Unicode 类别 L/N 与下划线（与 SQLite unicode61 的 token
    字符集对齐）；Worker 侧用同一规则构造查询，分词口径两边一致。
    精确子串语义由 Worker 取回候选后逐字过滤保证，索引只负责收窄。
    """
    chars = [ch for ch in (text or "")
             if unicodedata.category(ch)[0] in ("L", "N") or ch == "_"]
    toks = []
    for i, ch in enumerate(chars):
        toks.append(ch)
        if i + 1 < len(chars):
            toks.append(ch + chars[i + 1])
    return " ".join(toks)


_LAW_KEYS = ("bbbs", "title", "authority", "category", "promulgated",
             "effective_from", "status_code", "source_url", "toc_json",
             "article_count", "fetched_at")
_ART_KEYS = ("bbbs", "num", "sub", "heading", "text")


def law_hash(law, art_rows):
    h = hashlib.sha256()
    h.update(json.dumps([law[k] for k in _LAW_KEYS],
                        ensure_ascii=False).encode("utf-8"))
    for a in art_rows:
        h.update(json.dumps([a[k] for k in _ART_KEYS],
                            ensure_ascii=False).encode("utf-8"))
    return h.hexdigest()


def load_local():
    conn = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    laws = [dict(r) for r in conn.execute("SELECT * FROM laws ORDER BY bbbs")]
    arts = {}
    for r in conn.execute(
            "SELECT rowid AS seq, bbbs, num, sub, heading, text "
            "FROM articles ORDER BY rowid"):
        arts.setdefault(r["bbbs"], []).append(dict(r))
    meta = {r["key"]: r["value"]
            for r in conn.execute("SELECT key, value FROM meta")}
    names = {law["title"] for law in laws}
    data_dir = os.path.dirname(DB_PATH)
    try:
        with open(os.path.join(data_dir, "enumeration.jsonl"),
                  encoding="utf-8") as fh:
            for line in fh:
                if line.strip():
                    t = json.loads(line).get("title")
                    if t:
                        names.add(t)
    except OSError:
        pass
    try:
        with open(os.path.join(data_dir, "moj_index.json"),
                  encoding="utf-8") as fh:
            moj = json.load(fh)
        items = moj.get("items") if isinstance(moj, dict) else moj
        for item in items or []:
            t = item.get("title")
            if t:
                names.add(t)
    except (OSError, ValueError):
        pass
    conn.close()
    return laws, arts, meta, sorted(names)


def law_stmts(law, art_rows):
    stmts = [
        "INSERT OR REPLACE INTO laws (bbbs, title, authority, category,"
        " promulgated, effective_from, status_code, source_url, toc_json,"
        " article_count, fetched_at) VALUES (" +
        ", ".join(q(law[k]) for k in _LAW_KEYS) + ")",
    ]
    for a in art_rows:
        stmts.append(
            "INSERT OR REPLACE INTO articles (bbbs, num, sub, heading,"
            " text, seq) VALUES (" +
            ", ".join([q(a["bbbs"]), q(a["num"]), q(a["sub"]),
                       q(a["heading"]), q(a["text"]), q(a["seq"])]) + ")")
        stmts.append(
            "INSERT INTO articles_fts (tok, bbbs, num, sub, heading)"
            " VALUES (" +
            ", ".join([q(fts_tokens(a["text"])), q(a["bbbs"]), q(a["num"]),
                       q(a["sub"]), q(a["heading"])]) + ")")
    return stmts


def hash_stmt(law, art_rows):
    return ("INSERT OR REPLACE INTO sync_hashes (bbbs, hash) VALUES (" +
            q(law["bbbs"]) + ", " + q(law_hash(law, art_rows)) + ")")


def cmd_init():
    run_stmts(SCHEMA, "schema")
    print("schema ok", _totals)


def cmd_stats():
    for t in ("laws", "articles", "law_names", "meta", "articles_fts"):
        rows = d1_query(f"SELECT COUNT(*) AS n FROM {t}")
        print(t, rows[0]["n"] if rows else "?")


def meta_stmts(meta, law_count=None, art_count=None):
    """meta 写入语句：coverage 不入 meta（拆独立表，见 SCHEMA 注）；
    另把法规/条文计数写进 meta——云端 snapshotInfo 直接读计数，
    免去每次冷启动对 articles 做 4.4 万行 COUNT 全表扫。"""
    stmts = ["INSERT OR REPLACE INTO meta (key, value) VALUES (" +
             q(k) + ", " + q(v) + ")"
             for k, v in meta.items() if k != "coverage"]
    if law_count is not None:
        stmts.append("INSERT OR REPLACE INTO meta (key, value) VALUES "
                     "('law_count', " + q(str(law_count)) + ")")
    if art_count is not None:
        stmts.append("INSERT OR REPLACE INTO meta (key, value) VALUES "
                     "('article_count', " + q(str(art_count)) + ")")
    return stmts


def coverage_stmts(meta):
    try:
        items = json.loads(meta.get("coverage") or "[]")
    except ValueError:
        items = []
    return ["INSERT OR REPLACE INTO coverage (id, title) VALUES (" +
            q(it.get("id")) + ", " + q(it.get("title")) + ")"
            for it in items if it.get("id")]


def cmd_full(limit=None):
    laws, arts, meta, names = load_local()
    run_stmts([f"DELETE FROM {t}" for t in
               ("articles_fts", "articles", "laws", "law_names", "meta",
                "sync_hashes", "coverage")], "clear")
    total_arts = 0
    pending = []
    for law in laws:
        rows = arts.get(law["bbbs"], [])
        if limit is not None:
            if total_arts >= limit:
                break
            rows = rows[:max(0, limit - total_arts)]
        total_arts += len(rows)
        pending += law_stmts(law, rows)
        pending.append(hash_stmt(law, rows))
        if len(pending) >= CHUNK_STMTS * 6:
            run_stmts(pending, "full")
            pending = []
    if pending:
        run_stmts(pending, "full")
    if limit is None:
        run_stmts(["INSERT OR REPLACE INTO law_names (title) VALUES (" +
                   q(n) + ")" for n in names], "names")
        run_stmts(meta_stmts(meta, len(laws),
                             sum(len(v) for v in arts.values())), "meta")
        run_stmts(coverage_stmts(meta), "coverage")
    print(f"full import done: laws<= {len(laws)} articles={total_arts}")
    print(f"D1 totals: {_totals}")


def cmd_incremental(dry_run=False):
    global _DRY_RUN
    _DRY_RUN = dry_run
    laws, arts, meta, names = load_local()
    remote = {r["bbbs"]: r["hash"] for r in
              d1_query("SELECT bbbs, hash FROM sync_hashes")}
    local_ids = set()
    changed = 0
    for law in laws:
        local_ids.add(law["bbbs"])
        rows = arts.get(law["bbbs"], [])
        if remote.get(law["bbbs"]) == law_hash(law, rows):
            continue
        changed += 1
        stmts = ["DELETE FROM articles WHERE bbbs=" + q(law["bbbs"]),
                 "DELETE FROM articles_fts WHERE bbbs=" + q(law["bbbs"])]
        stmts += law_stmts(law, rows)
        stmts.append(hash_stmt(law, rows))
        run_stmts(stmts, f"incr-{law['bbbs'][:8]}")
    for gone in sorted(set(remote) - local_ids):
        run_stmts(["DELETE FROM articles WHERE bbbs=" + q(gone),
                   "DELETE FROM articles_fts WHERE bbbs=" + q(gone),
                   "DELETE FROM laws WHERE bbbs=" + q(gone),
                   "DELETE FROM sync_hashes WHERE bbbs=" + q(gone)],
                  "incr-gone")
        changed += 1
    # A7 修（2026-11-30）：law_names / coverage / meta 只写差量，不再全量
    # 重写。旧版每次增量重写 law_names ~1844 行＋coverage ~872 行，
    # 任意一轮都超 1000 行红线；差量版只写新增／删除／改动的行。
    remote_names = {r["title"] for r in
                    d1_query("SELECT title FROM law_names")}
    add_names = sorted(set(names) - remote_names)
    del_names = sorted(remote_names - set(names))
    if add_names:
        run_stmts(["INSERT OR REPLACE INTO law_names (title) VALUES (" +
                   q(n) + ")" for n in add_names], "names-add")
    if del_names:
        run_stmts(["DELETE FROM law_names WHERE title=" + q(n)
                   for n in del_names], "names-del")
    remote_cov = {r["id"]: r["title"] for r in
                  d1_query("SELECT id, title FROM coverage")}
    local_cov = {it["id"]: it["title"] for it in
                 json.loads(meta.get("coverage") or "[]") if it.get("id")}
    cov_add = sorted(set(local_cov) - set(remote_cov))
    cov_chg = sorted(k for k in set(local_cov) & set(remote_cov)
                     if local_cov[k] != remote_cov[k])
    cov_del = sorted(set(remote_cov) - set(local_cov))
    if cov_add or cov_chg:
        run_stmts(["INSERT OR REPLACE INTO coverage (id, title) VALUES (" +
                   q(i) + ", " + q(local_cov[i]) + ")"
                   for i in cov_add + cov_chg], "coverage-upsert")
    if cov_del:
        run_stmts(["DELETE FROM coverage WHERE id=" + q(i)
                   for i in cov_del], "coverage-del")
    remote_meta = {r["key"]: r["value"] for r in
                   d1_query("SELECT key, value FROM meta")}
    want_meta = {k: v for k, v in meta.items() if k != "coverage"}
    want_meta["law_count"] = str(len(laws))
    want_meta["article_count"] = str(sum(len(v) for v in arts.values()))
    meta_diff = {k: v for k, v in want_meta.items()
                 if remote_meta.get(k) != v}
    if meta_diff:
        run_stmts(["INSERT OR REPLACE INTO meta (key, value) VALUES (" +
                   q(k) + ", " + q(v) + ")" for k, v in
                   sorted(meta_diff.items())], "meta-diff")
    print(f"incremental done: changed_laws={changed} "
          f"names+{len(add_names)}/-{len(del_names)} "
          f"coverage+{len(cov_add) + len(cov_chg)}/-{len(cov_del)} "
          f"meta~{len(meta_diff)} dry_run={dry_run}")
    print(f"D1 totals: {_totals}")


def main(argv):
    limit = None
    if "--limit" in argv:
        limit = int(argv[argv.index("--limit") + 1])
    dry_run = "--dry-run" in argv
    if "--init" in argv:
        cmd_init()
    elif "--stats" in argv:
        cmd_stats()
    elif "--full" in argv:
        cmd_full(limit)
    elif "--incremental" in argv:
        cmd_incremental(dry_run=dry_run)
    else:
        print(__doc__)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
