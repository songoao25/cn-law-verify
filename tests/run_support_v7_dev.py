#!/usr/bin/env python3
"""check_support v7 开发集运行器（2026-12-11 新建，24 题）。

预注册（冻结于 2026-12-11，跑基线前写定，跑后不改期望）：
- 题面：14 道失败重建探针（v7-001..v7-014）＋10 道忠实转述对照
  （v7-c01..v7-c10）。重建探针的法规＋条号取自 RESULT_873.md
  附表「Support 40/60」一节（overreach 7 例、partial 判 supports
  1 例、partial 判 unsupported 2 例、cannot_determine 判
  unsupported 1 例、supports 判 unsupported 1 例、unsupported
  判 cannot_determine 2 例，共 14 处）；引文为快照库条文原文
  （data/snapshot.db 现取，逐字核对）；论断按附表标注的失败形态
  新构（overreach＝抽掉限定条件／绝对化／扩张适用范围；
  partial＝前半忠实、后半附加编造细节；cannot_determine＝条文
  未规定事项的问句；supports＝忠实转述；unsupported＝明确矛盾
  的主张），未复制任何密封题面（密封题集未打开）。
- 对照：10 道取自同一批条文的忠实转述（10 道 supports），与
  865／867／871／872／873 密封题集及金标／对抗／v4／v5／v6／
  a8／a2 全部现有开发集（法规，条号）零重合（已逐项核对：
  RESULT_867／872 附表无国防法条目；RESULT_873 附表本身即重建
  依据；现有开发集 source 字段无此 8 部法的条目）。
- 判定口径：tool verdict 与 expected 逐字相等即 pass；其余为 miss。
  基线在现行 v0.5.15 服务端上跑，记录逐题 verdict／coverage／
  reasons；改后在 v0.5.16 上复跑同一文件、同一口径。
- 期望一览（冻结）：v7-001 unsupported、v7-002 unsupported、
  v7-003 unsupported、v7-004 unsupported、v7-005 unsupported、
  v7-006 unsupported、v7-007 unsupported、v7-008 partial、
  v7-009 partial、v7-010 partial、v7-011 cannot_determine、
  v7-012 supports、v7-013 unsupported、v7-014 unsupported；
  v7-c01..c10 supports。

用法：python3 tests/run_support_v7_dev.py
"""
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "server"))
import cn_law_verify_server as srv  # noqa: E402


def main() -> int:
    rows = [json.loads(line) for line in
            (HERE / "support_v7_dev.jsonl").read_text(encoding="utf-8").splitlines()
            if line.strip()]
    cats: dict[str, list[int]] = {}
    misses = []
    for row in rows:
        out = srv.tool_check_support({
            "claim": row["claim"], "citation_text": row["citation_text"]})
        got = out["verdict"]
        ok = got == row["expected"]
        cats.setdefault(row["category"], [0, 0])
        cats[row["category"]][1] += 1
        if ok:
            cats[row["category"]][0] += 1
        else:
            misses.append((row["id"], row["category"], row["expected"], got,
                           out.get("reasons", [])[:2],
                           out.get("clause_coverage", []),
                           round(out.get("coverage", 0), 3)))
    total_ok = sum(v[0] for v in cats.values())
    print(f"v7 开发集：{total_ok}/{len(rows)}")
    for cat in sorted(cats):
        ok, n = cats[cat]
        print(f"  {cat:18s} {ok}/{n}")
    for m in misses:
        print(f"  MISS {m[0]} [{m[1]}] expected={m[2]} got={m[3]} "
              f"coverage={m[6]}")
        print(f"       reasons={m[4]} clause_coverage={m[5]}")
    return 0 if total_ok == len(rows) else 1


if __name__ == "__main__":
    raise SystemExit(main())
