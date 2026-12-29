# CLV · cn-law-verify

[![License: MITNC-1.0](https://img.shields.io/badge/License-MITNC--1.0-red.svg)](LICENSE)
[![GitHub stars](https://img.shields.io/github/stars/songoao25/cn-law-verify)](https://github.com/songoao25/cn-law-verify/stargazers)
[![GitHub forks](https://img.shields.io/github/forks/songoao25/cn-law-verify)](https://github.com/songoao25/cn-law-verify/forks)
[![Last commit](https://img.shields.io/github/last-commit/songoao25/cn-law-verify)](https://github.com/songoao25/cn-law-verify/commits)
[![Issues](https://img.shields.io/github/issues/songoao25/cn-law-verify)](https://github.com/songoao25/cn-law-verify/issues)

**English** | [简体中文](README.zh-CN.md)

**Make AI look up the law first, quote it verbatim, and re-check every citation — a Chinese-law citation verification MCP.**

CLV is an MCP server plus a companion Skill for verifying citations to Chinese laws and regulations. The main scenario is not looking up one article by hand: when you ask an AI to write legal analysis or draft documents, the AI finds the right provisions during writing, quotes the official text, and re-checks the draft before delivering it.

Verification is done by code, not by the model's memory: every citation is checked against official sources for existence, verbatim text, and validity status.

## The problem

When models cite Chinese law, the dangerous errors are in the provisions themselves: wrong law or article number, text quoted from memory with words changed, or a repealed law cited as current. CLV moves that checking into code.

## Use it

Fastest path: send this repository link to your AI assistant and let it connect CLV for you.

Manual MCP setup (zero dependencies, Python 3.10+):

```bash
git clone https://github.com/songoao25/cn-law-verify.git
cd cn-law-verify
python3 server/cn_law_verify_server.py --version
```

Register it over stdio (see `.mcp.json`), or run it over Streamable HTTP:

```bash
python3 server/cn_law_verify_server.py --http --port 8765
```

## Eight read-only tools

`lookup`, `flk_search`, `get_law`, `get_article`, `search_articles`, `verify_citation`, `check_citations_in_text`, and `check_support`. Every result carries its data source and retrieval time. Verdicts are three-state: verified, exists only, or not verified.

Full documentation, evaluation results, boundaries, and data policy are in the [Chinese README](README.zh-CN.md).

## Community contributions

<!-- COMMUNITY-CREDITS:START -->

Thank you to everyone who has helped through code, reports, testing, ideas and thoughtful questions. Useful work can be recognized even when the original PR was not merged; these are not Git commit-author statistics.

No external contribution credits have been verified for this record yet. Useful issues and pull requests are welcome.

[Contribution records & evidence](CONTRIBUTORS.md) · [Contributing guide](CONTRIBUTING.md)

<!-- COMMUNITY-CREDITS:END -->

## License

Licensed under [MITNC-1.0](LICENSE) (MIT + No Claude): MIT-style terms for everyone except Anthropic, PBC and its affiliates.
