#!/usr/bin/env node
/** Worker 端 lookup 司法解释落到母法开发集运行器（872 短板 4，2026-12-09）。
 *
 * 与服务端 tests/run_lookup_interp_dev.py 同集同口径，另加解析层断言：
 * Worker 无实时腿，快照未收录的司法解释在端到端会如实报「未检索到」
 * （错误信息须含正确法名，不得静默返回母法条文）；快照已收录的
 * int-003（国务院关于实施《公司法》注册资本登记管理制度的规定）
 * 与全部守卫须端到端定位正确。
 * 判定口径：解析法名与 expected_law 全等、条号与 expected_article
 * 对应，且端到端（成功时 law／article 全等；未收录报错时信息含
 * expected_law）即 pass。14/14 才算通过。
 *
 * 用法：node tools/run_worker_lookup_interp.mjs
 * D1 桩：node:sqlite 只读打开本地 snapshot.db（与 D1 同步后内容一致）。
 */
import { readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { DatabaseSync } from "node:sqlite";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(HERE, "..");
const CASES = readFileSync(path.join(ROOT, "tests/lookup_interp_dev.jsonl"), "utf-8")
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
  + "\nexport { toolLookup, parseLookupQuery, articleHeading, LAW_ALIASES };\n";
const tmp = path.join(ROOT, ".worker_lookup_harness.mjs");
writeFileSync(tmp, patched, "utf-8");
const { toolLookup, parseLookupQuery, articleHeading, LAW_ALIASES } = await import(tmp);

let ok = 0;
for (const row of CASES) {
  let parsedLaw = null;
  let parsedArt = null;
  let parseErr = null;
  try {
    const [lawName, num, sub] = await parseLookupQuery(db, row.query);
    parsedLaw = lawName;
    parsedArt = num === null ? null : articleHeading(num, sub);
  } catch (e) {
    parseErr = e.message?.slice(0, 120);
  }
  const parseOk = (LAW_ALIASES[parsedLaw] || parsedLaw) === row.expected_law
    && (row.expected_article === null || parsedArt === row.expected_article);
  let e2e = "";
  let e2eOk = false;
  try {
    const r = await toolLookup(db, { query: row.query });
    const mc = r.machine_conclusion;
    e2eOk = mc.law === row.expected_law
      && (row.expected_article === null || mc.article === row.expected_article);
    e2e = `law=${mc.law} / ${mc.article ?? ""}`;
  } catch (e) {
    const msg = e.message || "";
    e2eOk = msg.includes(row.expected_law);
    e2e = `ERROR mentions expected=${e2eOk} :: ${msg.slice(0, 90)}`;
  }
  const good = parseOk && e2eOk;
  ok += good ? 1 : 0;
  console.log(`${good ? "PASS" : "FAIL"} ${row.id} [${row.query}] `
    + `parse=${parsedLaw ?? parseErr} / ${parsedArt ?? ""} | ${e2e}`);
  if (!good) console.log(`  MISS expected=${row.expected_law} / ${row.expected_article}`);
}
console.log(`Worker lookup interp 开发集：${ok}/${CASES.length}`);
process.exit(ok === CASES.length ? 0 : 1);
