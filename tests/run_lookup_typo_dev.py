#!/usr/bin/env python3
"""lookup 错别字容错归一化开发集运行器（A11）。

预注册（2026-12-06，改动前冻结，跑后不改）：
- t01–t04 为 872 正式复评 4 道 typo 失败（RESULT_872.md 附表，官方真值），
  改动后必须全部翻转为 pass：森森林法→森林法、反不正當競爭法→
  反不正当竞争法、种籽法→种子法、矿产法→矿产资源法。
- t05–t07 为本轮新拟归一化用例（目标法均经 flk 实时腿核实存在）：
  勞動法（繁体 2 字）→劳动法、繁体全名→反不正当竞争法、
  種籽法（繁体＋形近复合）→种子法。
- t08 光告法→广告法：872 计为通过，本轮基线实测连续两次 tool_error
  （形近 光→广 且 flk 分词检索当日未召回，属确定性缺口非 A5 抖动），
  改动后必须回到 pass。
- t09–t18 为回归守卫：改动前基线实测（2026-12-06）全部 pass，
  期望值即当时实测定位结果，改动后必须逐题不变：
  标商法→商标法、动劳合同法→劳动合同法、形法→刑法、
  合伙企亚法→合伙企业法、数据安金法→数据安全法、
  个人企业法→个人独资企业法、司法（缺字）→公司法、
  城市房地產管理法→城市房地产管理法、民诉珐→民事诉讼法、
  海洋环境保护护法→海洋环境保护法。
- 判定口径：tool_lookup 返回 machine_conclusion.law 与 expected_law
  全等即 pass；tool_error 或定位到他法即 fail。18/18 才算通过。

用法：python3 tests/run_lookup_typo_dev.py
"""
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "server"))
import cn_law_verify_server as srv  # noqa: E402


def main() -> int:
    rows = [json.loads(line) for line in
            (HERE / "lookup_typo_dev.jsonl").read_text(encoding="utf-8")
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
    print(f"lookup typo 开发集：{ok}/{len(rows)}")
    for f in fails:
        print("  MISS", f)
    return 0 if ok == len(rows) else 1


if __name__ == "__main__":
    raise SystemExit(main())
