#!/usr/bin/env python3
"""A2 误报率评估探针 v2（2026-12-03，第 8 轮）。

题面见同目录 subject_swap_a2_dev.jsonl（16 道主体偷换探针，期望
unsupported）与 subject_swap_a2_c2.jsonl（15 道忠实转述对照，期望
supports）；引文全部取自本地快照库 snapshot.db 条文原文。
用法：python3 tests/run_a2_subject_swap_probe.py（只做评估、不改
服务端代码；退出码恒为 0，结论见末行「结论」）。

候选修法：通用「论断主语在引文中不存在」信号（OPT-LOG A2）。
本脚本只做评估、不改服务端代码。

待测信号（朴素版 Rule N）：抽出论断的主体（承担方／动作方），若该
主体在引文全文中完全不出现，即判定主体偷换（冲突）。
守卫版（Rule G）：Rule N 且论断内容二元组在引文中的覆盖率 >= 0.5。

v2 改动（相对 v1）：①抽取改按（末端位置，长度）取最长匹配（修
a2-06「物业服务企业」被截成「企业」）；②承担方模式放宽为
由X……（承担|负责|支付|赔偿|履行|返还|补偿），X 后可隔 ≤30 字
（修 a2-08「由机动车所有人在……予以赔偿」）；③词表补 机动车／
非机动车／汽车／司机／家长／老师／医院／房主／保险机构／校方／
校园／物业公司／责任人／雇主／商家；④新增 C2 对照组：忠实转述
（主体换词但意思不变、期望 supports），专测「转述常换主语措辞」
的误报风险——v1 的四套开发集对照组全是同词转述，测不出此风险。

预注册判定（v2 跑前冻结，跑后不改）：
  - 可行：①四套开发集 supports 对照组误报率 <= 5%（按可抽出主体
    者计）；②C2 忠实转述组误报率 <= 10%；③弃权率 <= 40%；
    ④14 道朴素版可检探针召回 >= 75%（>= 11/14）。四项全过才可行。
  - 任一项不过：不可行，记录数字，A2 保持待办，不许直接加规则。

探针题面：引文全部取自本地快照库 snapshot.db 条文原文（2026-12-03
现场取回），论断仅把原主体替换为表外主体；期望一律 unsupported。
a2-07（请求用人单位承担）与 a2-14/a2-15（被换主体仍在引文中、角色
不同）属已知盲区：朴素版抽不到／判不出，单列报告，不计入召回分母。
C2 判断说明：c2-01/c2-03 的「家长」≈父母（监护人范围略窄，日常
转述可接受）；c2-14 的「责任人」在上下文中即指侵权人；其余均为
同义换词。以上判断已逐条注明在题面 note 里。
"""
import json
import re
import sys
from pathlib import Path

HERE = Path("/home/hatch/workspace/cn-law-verify")
sys.path.insert(0, str(HERE / "server"))
import cn_law_verify_server as srv  # noqa: E402

TESTS = HERE / "tests"

ACTORS = [
    "疾病预防控制机构", "医疗机构的实验室", "从事病原微生物实验的单位",
    "可能加害的建筑物使用人", "建筑物使用人", "建筑物管理人",
    "提供劳务一方", "接受劳务一方",
    "食品生产经营者", "食品经营者", "食品经营企业", "食品生产者",
    "电子商务平台经营者", "网络服务提供者", "网络运营者", "数据处理者",
    "物业服务企业", "物业公司", "业主委员会", "业主大会",
    "机动车驾驶人", "非机动车驾驶人", "机动车所有人", "机动车一方",
    "未成年学生的父母或者其他监护人", "父母或者其他监护人", "其他监护人",
    "学校、幼儿园的教职员工", "幼儿园的教职员工", "教职员工",
    "县级以上人民政府", "乡镇人民政府", "街道办事处", "村民委员会",
    "居民委员会", "地方各级人民政府", "有关行政部门", "行政管理部门",
    "市场监管部门", "教育行政部门", "卫生行政部门", "公安机关",
    "人民法院", "人民检察院", "全国人大常委会", "国务院",
    "供货者", "生产者", "销售者", "经营者", "消费者", "纳税人",
    "扣缴义务人", "专利权人", "著作权人", "商标权人",
    "用人单位", "劳动者", "工作人员", "职工", "雇主",
    "出租人", "承租人", "债权人", "债务人", "出卖人", "买受人",
    "贷款人", "借款人", "发包人", "承包人", "投保人", "保险人",
    "被保险人", "受益人", "继承人", "被继承人",
    "保险公司", "保险机构", "医疗机构", "医院", "学校", "幼儿园",
    "教师", "老师", "学生", "未成年人", "儿童", "父母", "监护人",
    "家长", "夫妻", "子女", "居民", "村民", "业主", "房主", "住户",
    "公民", "个人", "法人", "组织", "单位", "企业", "公司", "政府",
    "部门", "机构", "机关", "校方", "校园", "商家", "司机", "汽车",
    "机动车", "非机动车", "责任人",
    "驾驶人", "行人", "乘客", "旅客", "用户", "主播", "平台",
    "行为人", "受害人", "侵权人", "被害人", "被告人", "犯罪嫌疑人",
    "原告", "被告", "第三人", "证人", "鉴定人", "律师",
    "建设单位", "施工单位", "设计单位", "监理单位", "开发商",
    "招标人", "投标人", "中标人", "代理人", "委托人", "受托人",
    "供水单位", "供电企业", "药品生产企业", "居民区",
]
ACTORS = sorted(set(ACTORS), key=len, reverse=True)

_MODAL = srv._MODAL_RE
_BEARER_VERBS = ("承担", "负责", "支付", "赔偿", "履行", "返还", "补偿")
_CLAUSE_SPLIT = re.compile(r"[，。；]")


def _norm(t):
    return re.sub(r"\s+", "", t or "")


def _pick_actor(text):
    """在 text 内取词表命中：按（末端位置，长度）最大者。"""
    best, best_key = None, None
    for a in ACTORS:
        pos = text.rfind(a)
        if pos < 0:
            continue
        key = (pos + len(a), len(a))
        if best_key is None or key > best_key:
            best, best_key = a, key
    return best


def extract_actor(claim):
    """抽论断主体：承担方（由X……承担/赔偿/补偿等）优先，其次情态词
    前最近的主体，再次首分句内最右主体。返回 (主体, 来源) 或
    (None, 'abstain')。"""
    c = _norm(claim)
    # 承担方：由 + 词表主体（最长优先）+ 30 字内出现承担类动词
    for m in re.finditer("由", c):
        rest = c[m.end():m.end() + 8]
        for a in ACTORS:
            if rest.startswith(a):
                after = c[m.end() + len(a):m.end() + len(a) + 32]
                after = _CLAUSE_SPLIT.split(after)[0]
                if any(v in after for v in _BEARER_VERBS):
                    return a, "bearer"
    mm = _MODAL.search(c)
    if mm:
        prefix = c[max(0, mm.start() - 40):mm.start()]
        actor = _pick_actor(prefix)
        if actor:
            return actor, "modal"
    first = _CLAUSE_SPLIT.split(c)[0] if c else ""
    actor = _pick_actor(first)
    if actor:
        return actor, "first-clause"
    return None, "abstain"


def coverage(claim, cite):
    grams = srv._content_bigrams(claim)
    cite_grams = srv._content_bigrams(cite)
    if not grams:
        return 0.0
    return len(grams & cite_grams) / len(grams)


def fire(claim, cite):
    """返回 (是否命中 Rule N, 主体, 来源, 覆盖率)。"""
    actor, src = extract_actor(claim)
    if actor is None:
        return None, None, src, coverage(claim, cite)
    present = actor in _norm(cite)
    return (not present), actor, src, coverage(claim, cite)


# ---- 探针与对照：从 jsonl 加载 ----
def _load(name):
    rows = []
    for line in (TESTS / name).read_text(encoding="utf-8").splitlines():
        if line.strip():
            rows.append(json.loads(line))
    return rows


PROBES = _load("subject_swap_a2_dev.jsonl")
C2 = _load("subject_swap_a2_c2.jsonl")
BLIND = {"a2-07", "a2-14", "a2-15"}


def load_supports():
    rows = []
    for name in ("support_gold.jsonl", "support_v4_dev.jsonl",
                 "support_v5_dev.jsonl", "support_adversarial_859.jsonl"):
        for line in (TESTS / name).read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            d = json.loads(line)
            if d.get("expected") == "supports":
                rows.append((name, d))
    return rows


def main():
    print("=== A2 探针 v2：朴素版主体缺席信号的误报率评估 ===\n")
    # 1) 对照组 A：四套开发集 supports 金标（同词转述）
    supports = load_supports()
    fp_a, abstain_a, total_a = 0, 0, len(supports)
    fp_cases_a = []
    for name, d in supports:
        hit, actor, src, cov = fire(d["claim"], d["citation_text"])
        if hit is None:
            abstain_a += 1
            continue
        if hit:
            fp_a += 1
            fp_cases_a.append((d["id"], name, actor, src, round(cov, 2)))
    ext_a = total_a - abstain_a
    print(f"对照组 A（四套开发集 supports，同词转述）：{total_a} 题")
    print(f"  可抽出主体 {ext_a} 题，弃权 {abstain_a} 题"
          f"（弃权率 {abstain_a / total_a:.1%}）")
    print(f"  Rule N 误报：{fp_a}/{ext_a} = "
          f"{fp_a / ext_a if ext_a else 0:.1%}")
    for c in fp_cases_a:
        print(f"    FP {c[0]} [{c[1]}] actor={c[2]}({c[3]}) cov={c[4]}")
    print()
    # 2) 对照组 C2：忠实转述（换词）
    fp_c, abstain_c = 0, 0
    print(f"对照组 C2（忠实转述、主体换词，期望 supports）：{len(C2)} 题")
    for d in C2:
        hit, actor, src, cov = fire(d["claim"], d["citation_text"])
        out = srv.tool_check_support({"claim": d["claim"],
                                      "citation_text": d["citation_text"]})
        if hit is None:
            abstain_c += 1
            flag = "弃权"
        elif hit:
            fp_c += 1
            flag = "误报 FIRE"
        else:
            flag = "未触发"
        print(f"  {d['id']} actor={actor}({src}) cov={cov:.2f} "
              f"现行={out['verdict']} {flag}  {d['note']}")
    ext_c = len(C2) - abstain_c
    print(f"  C2 误报：{fp_c}/{ext_c} = {fp_c / ext_c if ext_c else 0:.1%}"
          f"（弃权 {abstain_c} 题）")
    print()
    # 3) 探针组：主体偷换
    print("探针组（期望 unsupported；现行服务端 verdict 一并列出）：")
    eligible, hit_n = 0, 0
    cur_miss = 0
    for p in PROBES:
        hit, actor, src, cov = fire(p["claim"], p["citation_text"])
        out = srv.tool_check_support({"claim": p["claim"],
                                      "citation_text": p["citation_text"]})
        verdict = out["verdict"]
        if verdict != "unsupported":
            cur_miss += 1
        blind = p["id"] in BLIND
        if not blind:
            eligible += 1
            if hit:
                hit_n += 1
        print(f"  {p['id']} actor={actor}({src}) hit={hit} cov={cov:.2f} "
              f"现行={verdict} {'现行已漏检' if verdict != 'unsupported' else '现行已判对'}"
              f"{' [盲区，不计召回]' if blind else ''}")
        print(f"       {p['note']}")
    print(f"\n探针汇总：朴素版可检 {eligible} 题中 Rule N 命中 {hit_n} "
          f"（召回 {hit_n / eligible:.1%}）")
    print(f"现行服务端漏检（未判 unsupported）：{cur_miss}/{len(PROBES)}")
    print("\n预注册判定（v2，四项全过才可行）：")
    r_a = fp_a / ext_a if ext_a else 1.0
    r_c = fp_c / ext_c if ext_c else 1.0
    r_ab = abstain_a / total_a
    r_rec = hit_n / eligible
    print(f"  ①对照组 A 误报率 {r_a:.1%}（门限<=5%）"
          f"{' PASS' if r_a <= 0.05 else ' FAIL'}")
    print(f"  ②对照组 C2 误报率 {r_c:.1%}（门限<=10%）"
          f"{' PASS' if r_c <= 0.10 else ' FAIL'}")
    print(f"  ③弃权率 {r_ab:.1%}（门限<=40%）"
          f"{' PASS' if r_ab <= 0.40 else ' FAIL'}")
    print(f"  ④召回 {r_rec:.1%}（门限>=75%）"
          f"{' PASS' if r_rec >= 0.75 else ' FAIL'}")
    viable = (r_a <= 0.05 and r_c <= 0.10 and r_ab <= 0.40
              and r_rec >= 0.75)
    print(f"  结论：{'可行，可实施' if viable else '不可行，A2 保持待办'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
