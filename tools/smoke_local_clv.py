#!/usr/bin/env python3
"""CLV 本地 8 工具冒烟（stdio MCP 实调）。用法：python3 tools/smoke_local_clv.py。
2026-12-04 第 9 轮由研究笔记 .1204work/smoke_local_clv.py 移入仓库，
以免 /tmp 易失导致每轮重建。
8 工具：get_law / get_article / search_articles / verify_citation /
lookup / check_citations_in_text / check_support / flk_search。
每个工具断言返回结构关键字段；任一失败即退出码 1 并打印明细。"""
import json
import subprocess
import sys

SERVER = "/home/hatch/workspace/cn-law-verify/server/cn_law_verify_server.py"
ART_577 = ("当事人一方不履行合同义务或者履行合同义务不符合约定的，"
           "应当承担继续履行、采取补救措施或者赔偿损失等违约责任。")


class Mcp:
    def __init__(self):
        self.p = subprocess.Popen(
            [sys.executable, SERVER], stdin=subprocess.PIPE,
            stdout=subprocess.PIPE, text=True, encoding="utf-8")
        self._id = 0
        self.rpc("initialize", {"protocolVersion": "2025-03-26",
                                "capabilities": {},
                                "clientInfo": {"name": "smoke", "version": "0"}})
        self.p.stdin.write(json.dumps(
            {"jsonrpc": "2.0", "method": "notifications/initialized"}) + "\n")
        self.p.stdin.flush()

    def rpc(self, method, params=None):
        self._id += 1
        msg = {"jsonrpc": "2.0", "id": self._id, "method": method}
        if params is not None:
            msg["params"] = params
        self.p.stdin.write(json.dumps(msg) + "\n")
        self.p.stdin.flush()
        return json.loads(self.p.stdout.readline())

    def call(self, name, args):
        resp = self.rpc("tools/call", {"name": name, "arguments": args})
        result = resp["result"]
        text = result["content"][0]["text"]
        if result.get("isError"):
            raise AssertionError(f"{name} 返回错误：{text[:300]}")
        return json.loads(text)

    def close(self):
        self.p.stdin.close()
        self.p.wait(timeout=10)


def main():
    m = Mcp()
    ok = 0
    try:
        init = m.rpc("tools/list")
        names = [t["name"] for t in init["result"]["tools"]]
        print(f"tools/list: {len(names)} 工具 {names}")
        assert len(names) == 8, f"期望 8 工具，实得 {len(names)}"

        o = m.call("get_law", {"law": "中华人民共和国民法典"})
        assert o["law"]["title"] == "中华人民共和国民法典"
        assert o["law"]["status"] == "有效" and o["article_count"] == 1260
        print("1 get_law OK（民法典，有效，1260 条）"); ok += 1

        o = m.call("get_article", {"law": "中华人民共和国民法典",
                                    "article": "第五百七十七条"})
        assert o["text"] == ART_577, o.get("text", "")[:60]
        print("2 get_article OK（577 条逐字原文一致）"); ok += 1

        o = m.call("search_articles", {"keywords": "违约责任"})
        assert o["results"] and any(
            r["law_title"] == "中华人民共和国民法典" for r in o["results"])
        print(f"3 search_articles OK（{len(o['results'])} 条，含民法典）"); ok += 1

        o = m.call("verify_citation", {
            "law": "中华人民共和国民法典", "article": "第五百七十七条",
            "citation_text": ART_577})
        assert o["verdict"] == "verified"
        assert o["checks"]["text"]["exact_match"] is True
        print("4 verify_citation OK（577 条 verified，exact_match）"); ok += 1

        o = m.call("lookup", {"query": "民法典577条"})
        assert o["machine_conclusion"]["kind"] == "article"
        assert o["machine_conclusion"]["text"] == ART_577
        print("5 lookup OK（民法典577条直达原文）"); ok += 1

        o = m.call("check_citations_in_text", {"text":
            "依据《中华人民共和国民法典》第五百七十七条处理；"
            "另见《中华人民共和国太空旅游法》第三条与"
            "《中华人民共和国国歌法》第五十条。"})
        assert o["total_found"] == 3 and o["summary"].get("verified") == 1
        print("6 check_citations_in_text OK（3 条，verified 1）"); ok += 1

        o = m.call("check_support", {
            "claim": "当事人一方不履行合同义务的，应当承担继续履行、"
                     "采取补救措施或者赔偿损失等违约责任",
            "law": "中华人民共和国民法典", "article": "第五百七十七条"})
        assert o["verdict"] == "supports"
        print("7 check_support OK（577 条 supports）"); ok += 1

        o = m.call("flk_search", {"query": "民法典", "limit": 3})
        assert o.get("results"), "flk_search 无结果"
        print(f"8 flk_search OK（{len(o['results'])} 条结果）"); ok += 1
    finally:
        m.close()
    print(f"本地冒烟：{ok}/8")
    return 0 if ok == 8 else 1


if __name__ == "__main__":
    raise SystemExit(main())
