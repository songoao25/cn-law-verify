#!/usr/bin/env node
/** Worker 端 lookup 精确全名／本法优先开发集运行器（A14，2026-12-10）。
 *
 * 用法：node tools/run_worker_lookup_exact.mjs
 * D1 桩：node:sqlite 只读打开本地 snapshot.db（与 D1 同步后内容一致；Worker 无实时腿，所问法规须已入快照才能答对），
 * law_names 为 TEMP 表（快照标题全集；Worker 代码另行并入简称表目标，
 * 与 lawNameForms 的 D1 行为一致）。toolLookup 走 D1 快照通道，无实时腿。
 * 判定口径与服务端 tests/run_lookup_exact_dev.py 相同：2/2 才算通过。
 */
import { readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { DatabaseSync } from "node:sqlite";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(HERE, "..");
const CASES = readFileSync(path.join(ROOT, "tests/lookup_exact_dev.jsonl"), "utf-8")
  .split("\n").filter(Boolean).map((l) => JSON.parse(l));

const sqlite = new DatabaseSync(path.join(ROOT, "data/snapshot.db"), { readOnly: true });
sqlite.exec("CREATE TEMP TABLE law_names AS SELECT DISTINCT title FROM laws");

function wrap(stmt) {
  return {
    bind(...params) {
      return {
        all: async () => ({ results: stmt.all(...params) }),
        first: async () => stmt.get(...params) ?? null,
      };
    },
    all: async () => ({ results: stmt.all() }),
    first: async () => stmt.get() ?? null,
  };
}
const db = { prepare: (sql) => wrap(sqlite.prepare(sql)) };

const src = readFileSync(path.join(ROOT, "cloud/worker.js"), "utf-8");
const patched = src.replace("export default {", "const __workerDefault = {")
  .replaceAll('"./pinyin.js"', JSON.stringify(path.join(ROOT, "cloud/pinyin.js")))
  .replaceAll('"./aliases.js"', JSON.stringify(path.join(ROOT, "cloud/aliases.js")))
  + "\nexport { toolLookup };\n";
const tmp = path.join(ROOT, ".worker_lookup_harness.mjs");
writeFileSync(tmp, patched, "utf-8");
const { toolLookup } = await import(tmp);

let ok = 0;
for (const row of CASES) {
  try {
    const r = await toolLookup(db, { query: row.query });
    const got = r.machine_conclusion.law;
    const good = got === row.expected_law;
    ok += good ? 1 : 0;
    console.log(`${good ? "PASS" : "FAIL"} ${row.id} [${row.query}] got=${got}`);
    if (!good) console.log(`  MISS expected=${row.expected_law}`);
  } catch (e) {
    console.log(`FAIL ${row.id} [${row.query}] ERROR ${e.message?.slice(0, 80)}`);
  }
}
console.log(`Worker lookup exact 开发集：${ok}/${CASES.length}`);
process.exit(ok === CASES.length ? 0 : 1);
