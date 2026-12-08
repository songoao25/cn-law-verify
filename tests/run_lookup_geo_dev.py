#!/usr/bin/env python3
"""lookup 地名丢失探针开发集运行器（A12，2026-12-08）。

预注册（2026-12-08，改动前冻结，跑后不改）：
- geo-001／geo-002 为 872 正式复评 2 道 lookup 地名丢失失败
  （RESULT_872.md 附表，官方真值，题面逐字照录），改动后必须
  全部翻转为 pass：唐山市志愿服务条例第十九条→唐山市志愿服务
  条例、赤峰市优化营商环境条例第四十四条→赤峰市优化营商环境条例。
- geo-003／geo-004 为 867 同类失败（RESULT_867.md：省级前缀被
  同名国家级／通用条例吸走），目标法均经 flk 实时腿核实精确可
  命中（2026-12-08 实测 exact）；geo-005 为同类新拟（河北省志愿
  服务条例，flk exact 已核实）。基线实测（2026-12-08，v0.5.12
  改前）：geo-001／002／003 三道条文问法 FAIL（被吸到无地名条例），
  geo-004／005 两道法规问法 PASS——法规问法走 tool_get_law 实时腿
  精确命中，不经过快照吸附；二者留作 get_law 路径守卫，改动后
  必须保持 pass。
- geo-c01–c06 为回归守卫：改动前基线实测（2026-12-08）全部 pass，
  期望值即当时实测定位结果，改动后必须逐题不变：裸名志愿服务
  条例／优化营商环境条例仍定位到无地名条例本身；民法典短名＋
  条号仍定位到中华人民共和国民法典；全名公司法仍精确命中；
  山西省实施《渔业法》办法复合名仍重构为全名（2026-12-08 实测）。
- 判定口径：tool_lookup 返回 machine_conclusion.law 与 expected_law
  全等即 pass；tool_error 或定位到他法即 fail。11/11 才算通过。

用法：python3 tests/run_lookup_geo_dev.py
"""
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "server"))
import cn_law_verify_server as srv  # noqa: E402


def main() -> int:
    rows = [json.loads(line) for line in
            (HERE / "lookup_geo_dev.jsonl").read_text(encoding="utf-8")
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
    print(f"lookup geo 开发集：{ok}/{len(rows)}")
    for f in fails:
        print("  MISS", f)
    return 0 if ok == len(rows) else 1


if __name__ == "__main__":
    raise SystemExit(main())
