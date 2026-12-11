#!/usr/bin/env node
/** Worker 端 check_support 开发集运行器（A1 移植验证用）。
 *
 * 用法：
 *   node tools/run_worker_support_dev.mjs [--sets v5,gold,adv,v4]
 *     [--compare /tmp/server_verdicts.json]
 *
 * 加载方式：读 cloud/worker.js 源码，把末尾 `export default {` 改写为
 * 普通 const（不改原文件），追加 `export { toolCheckSupport }` 后动态
 * import；check_support 走 citation_text 路径是纯计算，db 传 null。
 * --compare 给出服务端逐题 verdict（键 `集名|id`）时，逐题比对
 * Worker 与服务端是否一致并列出差异。
 */
import { readFileSync, writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import path from "node:path";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(HERE, "..");

const SETS = {
  v5: "tests/support_v5_dev.jsonl",
  gold: "tests/support_gold.jsonl",
  adv: "tests/support_adversarial_859.jsonl",
  v4: "tests/support_v4_dev.jsonl",
  a8: "tests/support_a8_dev.jsonl",
  v6: "tests/support_v6_dev.jsonl",
  v7: "tests/support_v7_dev.jsonl",
};

function parseArgs(argv) {
  const opts = { sets: Object.keys(SETS), compare: null };
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === "--sets") opts.sets = argv[++i].split(",");
    else if (argv[i] === "--compare") opts.compare = argv[++i];
  }
  return opts;
}

async function loadToolCheckSupport() {
  const src = readFileSync(path.join(ROOT, "cloud/worker.js"), "utf-8");
  if (!src.includes("export default {")) {
    throw new Error("worker.js 末尾 export default 未找到，加载方式失效");
  }
  const patched = src.replace(
    "export default {",
    "const __workerDefault = {",
  ).replaceAll('"./pinyin.js"', JSON.stringify(path.join(ROOT, "cloud/pinyin.js")))
   .replaceAll('"./aliases.js"', JSON.stringify(path.join(ROOT, "cloud/aliases.js")))
   + "\nexport { toolCheckSupport };\n";
  const tmp = "/tmp/worker_support_harness.mjs";
  writeFileSync(tmp, patched, "utf-8");
  const mod = await import(tmp + `?v=${Date.now()}`);
  return mod.toolCheckSupport;
}

function readRows(rel) {
  return readFileSync(path.join(ROOT, rel), "utf-8")
    .split("\n")
    .filter((l) => l.trim())
    .map((l) => JSON.parse(l));
}

const opts = parseArgs(process.argv.slice(2));
const toolCheckSupport = await loadToolCheckSupport();

let compare = null;
if (opts.compare) {
  compare = JSON.parse(readFileSync(opts.compare, "utf-8"));
}

let totalOk = 0;
let totalN = 0;
let exitCode = 0;
const diffs = [];

for (const name of opts.sets) {
  const rows = readRows(SETS[name]);
  const cats = new Map();
  const misses = [];
  for (const row of rows) {
    let out;
    try {
      out = await toolCheckSupport(null, {
        claim: row.claim,
        citation_text: row.citation_text,
      });
    } catch (e) {
      misses.push([row.id, row.category, row.expected, `ERROR:${e.message}`]);
      continue;
    }
    const got = out.verdict;
    const ok = got === row.expected;
    if (!cats.has(row.category)) cats.set(row.category, [0, 0]);
    cats.get(row.category)[1]++;
    if (ok) cats.get(row.category)[0]++;
    else {
      misses.push([row.id, row.category, row.expected, got,
        (out.reasons || []).slice(0, 1), out.clause_coverage || []]);
    }
    if (compare) {
      // 比对键与服务端 verdicts 文件一致：短集名|id（如 v6|v6-001）。
      const prefix = { v5: "v5", gold: "gold", adv: "adv",
                       v4: "v4", a8: "a8", v6: "v6", v7: "v7" }[name];
      const srv = compare[`${prefix}|${row.id}`];
      if (srv !== undefined && srv !== got) {
        diffs.push([name, row.id, row.expected, srv, got]);
      }
    }
  }
  const okN = [...cats.values()].reduce((s, [o]) => s + o, 0);
  totalOk += okN;
  totalN += rows.length;
  if (okN !== rows.length) exitCode = 1;
  const label = { v5: "v5 开发集", gold: "金标集", adv: "对抗集",
                  v4: "v4 开发集", a8: "A8 探针集", v6: "v6 开发集",
                  v7: "v7 开发集" }[name];
  console.log(`${label}（Worker）：${okN}/${rows.length}`);
  for (const cat of [...cats.keys()].sort()) {
    const [o, n] = cats.get(cat);
    console.log(`  ${cat.padEnd(18)} ${o}/${n}`);
  }
  for (const m of misses) {
    console.log(`  MISS ${m[0]} [${m[1]}] expected=${m[2]} got=${m[3]}`);
    if (m[4]) console.log(`       reasons=${JSON.stringify(m[4])} clause_coverage=${JSON.stringify(m[5])}`);
  }
}

console.log(`合计（Worker）：${totalOk}/${totalN}`);
if (compare) {
  console.log(`与服务端不一致：${diffs.length} 题`);
  for (const [set, id, exp, srv, got] of diffs) {
    console.log(`  DIFF ${set} ${id} expected=${exp} server=${srv} worker=${got}`);
  }
}
process.exit(exitCode);
