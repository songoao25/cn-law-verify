#!/usr/bin/env python3
"""check_support v6 开发集运行器（2026-12-07 新建，28 题）。

预注册（冻结于 2026-12-07，跑基线前写定，跑后不改期望）：
- 题面：18 道失败重建探针（v6-001..v6-018）＋10 道忠实转述对照
  （v6-c01..v6-c10）。重建探针的法规＋条号取自 RESULT_872.md
  附表「support 失败 17 题」＋主文点名的反垄断法第三十条（附表
  17 行＋主文 1 行，任务简报共列 18 处条号引用）；引文为快照库
  条文原文（3 条经 flk 官方源现取现核、与快照逐字一致）；论断按
  附表标注的失败形态新构（overreach＝抽掉限定条件／绝对化／扩张
  适用范围；cannot_determine＝主张条文未规定事项；unsupported＝
  数字或主体偷换），未复制任何密封题面（密封题集未打开）。
- 对照：10 道取自快照库条文原文新构的忠实转述（8 道 supports、
  2 道 partial），与 865／867／871／872 密封题集及金标／对抗／
  v4／v5／a8／a2 全部现有开发集（法规，条号）零重合。
- 判定口径：tool verdict 与 expected 逐字相等即 pass；其余为 miss。
  基线在现行 v0.5.11 服务端上跑，记录逐题 verdict／coverage／
  reasons；改后在 v0.5.12 上复跑同一文件、同一口径。
- 期望一览（冻结）：v6-001 unsupported、v6-002 unsupported、
  v6-003 cannot_determine、v6-004 unsupported、v6-005 unsupported、
  v6-006 partial、v6-007 cannot_determine、v6-008 unsupported、
  v6-009 unsupported、v6-010 unsupported、v6-011 cannot_determine、
  v6-012 cannot_determine、v6-013 unsupported、v6-014 partial、
  v6-015 unsupported、v6-016 unsupported、v6-017 unsupported、
  v6-018 unsupported；v6-c01..c08 supports、v6-c09 partial、
  v6-c10 partial。

用法：python3 tests/run_support_v6_dev.py
"""
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "server"))
import cn_law_verify_server as srv  # noqa: E402


def main() -> int:
    rows = [json.loads(line) for line in
            (HERE / "support_v6_dev.jsonl").read_text(encoding="utf-8").splitlines()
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
    print(f"v6 开发集：{total_ok}/{len(rows)}")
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
