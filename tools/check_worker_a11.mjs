#!/usr/bin/env node
/** A11 移植核对：Worker 端繁体表／形近表与服务端逐项一致＋纯函数行为一致。
 *
 * 用法：node tools/check_worker_a11.mjs
 * 服务端表由本脚本实时从 server/cn_law_verify_server.py 导出（子进程
 * python3，不读缓存）；Worker 表由加载 cloud/worker.js 取得（改写
 * export default 后动态 import，方式同 tools/run_worker_support_dev.mjs）。
 * 两表任一字符不一致即 FAIL 并列出差异键。
 */
import { execFileSync } from "node:child_process";
import { readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(HERE, "..");

const pyOut = execFileSync("python3", ["-c",
  "import sys, json; sys.path.insert(0, 'server'); "
  + "import cn_law_verify_server as srv; "
  + "print(json.dumps({'trad': srv._TRADITIONAL_TO_SIMPLIFIED, "
  + "'shape': srv._SHAPE_SIMILAR}, ensure_ascii=False))"],
  { cwd: ROOT, encoding: "utf-8" });
const PY = JSON.parse(pyOut);

const src = readFileSync(path.join(ROOT, "cloud/worker.js"), "utf-8");
const patched = src.replace("export default {", "const __workerDefault = {")
  .replaceAll('"./pinyin.js"', JSON.stringify(path.join(ROOT, "cloud/pinyin.js")))
  .replaceAll('"./aliases.js"', JSON.stringify(path.join(ROOT, "cloud/aliases.js")))
  + "\nexport { TRADITIONAL_TO_SIMPLIFIED, SHAPE_SIMILAR, simplifyTraditional, dedupeRepeated, shapeSubstitute, normalizeLawNameCandidates, titleExtraSuffix };\n";
const tmp = path.join(ROOT, ".worker_a11_harness.mjs");
writeFileSync(tmp, patched, "utf-8");
const w = await import(tmp);

let fails = 0;
const check = (label, got, want) => {
  const ok = JSON.stringify(got) === JSON.stringify(want);
  if (!ok) { fails++; console.log(`FAIL ${label}: got=${JSON.stringify(got)} want=${JSON.stringify(want)}`); }
  else console.log(`PASS ${label}`);
};

check("trad table size", Object.keys(w.TRADITIONAL_TO_SIMPLIFIED).length, Object.keys(PY.trad).length);
const tradDiff = Object.keys(PY.trad).filter((k) => w.TRADITIONAL_TO_SIMPLIFIED[k] !== PY.trad[k]);
check("trad table entries", tradDiff, []);
const extraKeys = Object.keys(w.TRADITIONAL_TO_SIMPLIFIED).filter((k) => !(k in PY.trad));
check("trad table no extras", extraKeys, []);
check("shape table", w.SHAPE_SIMILAR, PY.shape);

check("simplify 反不正當競爭法", w.simplifyTraditional("反不正當競爭法"), "反不正当竞争法");
check("simplify 勞動法", w.simplifyTraditional("勞動法"), "劳动法");
check("simplify 中華人民共和國", w.simplifyTraditional("中華人民共和國"), "中华人民共和国");
check("simplify 種籽法", w.simplifyTraditional("種籽法"), "种籽法");
check("dedupe 森森林法", w.dedupeRepeated("森森林法"), "森林法");
check("dedupe 海洋环境保护护法", w.dedupeRepeated("海洋环境保护护法"), "海洋环境保护法");
check("shape 种籽法", w.shapeSubstitute("种籽法"), "种子法");
check("shape 光告法", w.shapeSubstitute("光告法"), "广告法");
check("shape 民诉珐", w.shapeSubstitute("民诉珐"), "民诉法");
check("candidates 反不正當競爭法", w.normalizeLawNameCandidates("反不正當競爭法"), ["反不正當競爭法", "反不正当竞争法"]);
check("candidates 森森林法", w.normalizeLawNameCandidates("森森林法"), ["森森林法", "森林法"]);
check("candidates 種籽法", w.normalizeLawNameCandidates("種籽法"), ["種籽法", "种籽法", "种子法"]);
check("candidates 民法典", w.normalizeLawNameCandidates("中华人民共和国民法典"), ["中华人民共和国民法典"]);
check("titleExtra full", w.titleExtraSuffix("中华人民共和国森林法", "中华人民共和国森林法实施条例"), "实施条例");
check("titleExtra short", w.titleExtraSuffix("森林法", "中华人民共和国森林法实施条例"), "实施条例");
check("titleExtra self", w.titleExtraSuffix("中华人民共和国森林法", "中华人民共和国森林法"), null);
check("titleExtra unrelated", w.titleExtraSuffix("中华人民共和国森林法", "中华人民共和国矿产资源法"), null);

console.log(fails === 0 ? "WORKER A11 PARITY: ALL PASS" : `WORKER A11 PARITY: ${fails} FAILURES`);
process.exit(fails === 0 ? 0 : 1);
