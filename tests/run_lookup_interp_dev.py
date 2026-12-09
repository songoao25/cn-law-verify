#!/usr/bin/env python3
"""lookup 司法解释落到母法探针开发集运行器（872 短板 4，2026-12-09）。

预注册（2026-12-09，改动前冻结，跑后不改）：
- int-001 为 872 正式复评 lookup 唯一司法解释失败（RESULT_872.md：
  lookup-057「最高人民法院关于适用《民法典》婚姻家庭编的解释
  （一）第 80 条」→定位到中华人民共和国民法典），题面逐字照录。
- int-002／int-003／int-004 为 867 同类失败（RESULT_867.md：
  lookup-148 时间效力若干规定被吸到民法典本体、lookup-110 复合名
  被吸到公司法本体、lookup-137 未解析），题面逐字照录。
- int-005／int-006／int-007 为同类新拟：总则编解释（中段＋解释）、
  刑诉法解释（中段仅「的」＋解释）、物权编解释（一）（短内名＋
  （一））。目标法均经 flk 实时腿核实 exact 可命中（2026-12-09
  实测，6 部全 exact）。
- int-c01–c07 为回归守卫：改动前基线实测（2026-12-09）全部 pass，
  期望值即当时实测定位结果，改动后必须逐题不变：山西省实施
  《渔业法》办法复合名仍重构（A12 守卫）；《民法典》577 条／
  民法典 577 条仍定位到民法典本体；公司法第六条仍精确命中；
  「查一下民法典」仍 law_only；志愿服务条例第十九条仍定位到
  无地名条例；《公司法》第三条的规定是什么仍定位到公司法第
  三条（空前缀不触发重构的守卫）。
- 判定口径：tool_lookup 返回 machine_conclusion.law 与 expected_law
  全等、且 expected_article 非空时 machine_conclusion.article 与
  之全等即 pass；tool_error 或定位到他法即 fail。14/14 才算通过。

用法：python3 tests/run_lookup_interp_dev.py
"""
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "server"))
import cn_law_verify_server as srv  # noqa: E402


def main() -> int:
    rows = [json.loads(line) for line in
            (HERE / "lookup_interp_dev.jsonl").read_text(encoding="utf-8")
            .splitlines() if line.strip()]
    ok = 0
    fails = []
    for row in rows:
        try:
            r = srv.tool_lookup({"query": row["query"]})
            mc = r["machine_conclusion"]
            got_law = mc["law"]
            got_art = mc.get("article")
        except Exception as e:  # noqa: BLE001 - 报错即 fail，记原因
            got_law = f"ERROR {type(e).__name__}: {e}"
            got_art = None
        good = got_law == row["expected_law"] and (
            row["expected_article"] is None
            or got_art == row["expected_article"])
        ok += 1 if good else 0
        print(f"{'PASS' if good else 'FAIL'} {row['id']} [{row['query']}] "
              f"got={got_law} / {got_art}")
        if not good:
            fails.append((row["id"], row["query"], row["expected_law"],
                          row["expected_article"], got_law, got_art))
    print(f"lookup interp 开发集：{ok}/{len(rows)}")
    for f in fails:
        print("  MISS", f)
    return 0 if ok == len(rows) else 1


if __name__ == "__main__":
    raise SystemExit(main())
