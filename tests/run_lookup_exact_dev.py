#!/usr/bin/env python3
"""lookup 精确全名／本法优先开发集运行器（A14）。

预注册（2026-12-10，改动前冻结，跑后不改）：
- e01 为 873 正式复评 lookup-031（RESULT_873.md）：输入已是精确全名
  《中华人民共和国国籍法》第六条，旧版因叠字去重把「国国」边界压掉
  （→中华人民共和国籍法）后走进近名纠错梯、以 tie 拒答；改动后必须
  直接定位到国籍法第六条。
- e02 为 873 正式复评 lookup-014：问「渔业法第 8 条」简称命中后，
  旧版快照腿返回山西省实施《中华人民共和国渔业法》办法的第八条
  （内嵌书名号型衍生法规未被 _title_extra_suffix 识别）；改动后
  必须定位到渔业法本身的第八条（服务端走实时通道；快照补库后走快照）。
- 判定口径：tool_lookup 返回 machine_conclusion.law 与 expected_law
  全等即 pass；tool_error 或定位到他法即 fail。2/2 才算通过。

用法：python3 tests/run_lookup_exact_dev.py
"""
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "server"))
import cn_law_verify_server as srv  # noqa: E402


def main() -> int:
    rows = [json.loads(line) for line in
            (HERE / "lookup_exact_dev.jsonl").read_text(encoding="utf-8")
            .splitlines() if line.strip()]
    ok = 0
    fails = []
    for row in rows:
        try:
            r = srv.tool_lookup({"query": row["query"]})
            got = r["machine_conclusion"]["law"]
        except Exception as e:  # noqa: BLE001 - 报错即 fail，记原因
            got = f"ERROR {type(e).__name__}: {e}"
        good = got == row["expected_law"]
        ok += 1 if good else 0
        print(f"{'PASS' if good else 'FAIL'} {row['id']} [{row['query']}] "
              f"got={got}")
        if not good:
            fails.append((row["id"], row["query"], row["expected_law"], got))
    print(f"lookup exact 开发集：{ok}/{len(rows)}")
    for f in fails:
        print("  MISS", f)
    return 0 if ok == len(rows) else 1


if __name__ == "__main__":
    raise SystemExit(main())
