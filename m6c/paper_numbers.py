#!/usr/bin/env python3
# ============================================================================
# m6c/paper_numbers.py
# 论文实验章节 6.4 末尾总表的数字（论文写作计划第二版第三节）：开环、第二批配置（链式甲，与 D7K 相同）、第三批配置（链式丁）三档并排，
# 全部从入库的链式输出重算。口径与第二批链式报告（m6b/chain_report.py）相同：告警按「设备、小时」取标签，没有告警的小时记「无告警」；
# 十四段注入按所覆盖的设备小时计（注入清单 docs/m3_a4/full_fix/inject-truth.csv）；四月五个时段按 m7/report_tables.py 的 APRIL 定义的
# 当地小时窗口。只计数，不下结论。
# Numbers for the summary table at the end of paper section 6.4, recomputed from the committed chain outputs.
#
# ---------------------------- 脚本交付五要素 -------------------------------
# 1. 执行环境 / Environment: 开发机或本地 Mac，仓库根目录，python3.9+（只用标准库）。
# 2. 调用命令 / Invocation: python3 m6c/paper_numbers.py [--out docs/paper/summary_numbers.md]
# 3. 前置条件 / Preconditions: docs/m6b/chain/open、docs/m6c/chain/off、docs/m6c/chain/ding 三档输出已入库。
# 4. 期望产出 / Expected output: --out 处的 Markdown 表格；终端打印同样内容。
# 5. 失败兜底 / Failure fallback: 缺少某一档时退出码 2。
# ============================================================================
import argparse
import collections
import csv
import os
import statistics
import sys

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(HERE, "m7"))
import decide as D                       # noqa: E402
from report_tables import APRIL, SHORT   # noqa: E402

ARMS = [("open", "docs/m6b/chain/open", "开环（命令只发出不执行）"),
        ("off", "docs/m6c/chain/off", "第二批配置（链式甲，生效前七天）"),
        ("ding", "docs/m6c/chain/ding", "第三批配置（链式丁，推迟生效）")]


def read(path):
    with open(path, encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def fmt(counter):
    return "；".join("%s %d" % (SHORT.get(k, k), n) for k, n in counter.most_common())


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="docs/paper/summary_numbers.md")
    ap.add_argument("--inject", default="docs/m3_a4/full_fix/inject-truth.csv")
    a = ap.parse_args()
    inj = read(a.inject)
    rows = []
    for key, d, name in ARMS:
        if not os.path.exists(os.path.join(d, "alerts.csv")):
            print("ERROR: 缺少 %s" % d, file=sys.stderr)
            return 2
        alerts = read(os.path.join(d, "alerts.csv"))
        cmds = read(os.path.join(d, "commands.csv"))
        review = read(os.path.join(d, "review.csv"))
        lab = {(x["device"], int(x["hour_start"])): x["label"] for x in alerts}
        by = collections.Counter(x["label"] for x in alerts)
        injc = collections.Counter()
        for r in inj:
            for hs in range(int(r["start_ts"]) // 3600 * 3600, int(r["end_ts"]), 3600):
                injc[lab.get((r["device"], hs), "无告警")] += 1
        apr = collections.Counter()
        for x in alerts:
            for _, lo, hi, _days in APRIL:
                if lo <= x["local_hour"][:13] <= hi:
                    apr[x["label"]] += 1
                    break
        cancel = sum(1 for r in review if r["kind"] == "零级撤销：生效前回落")
        rows.append((name, len(cmds), cancel, by.get(D.DRIFT, 0), len(alerts), fmt(injc), apr.get(D.DRIFT, 0), fmt(apr)))
    head = ["配置", "命令", "生效前撤销", "漂移告警小时", "全部告警小时", "十四段注入（E，44 个设备小时）", "四月五时段漂移小时",
            "四月五时段按归因"]
    out = ["# 论文 6.4 总表的数字（m6c/paper_numbers.py 生成，从入库的链式输出重算）\n\n",
           "| " + " | ".join(head) + " |\n| " + " | ".join("---" for _ in head) + " |\n"]
    for r in rows:
        out.append("| " + " | ".join(str(c) for c in r) + " |\n")
    out.append("\n口径：告警按设备小时取标签；开环的命令只发出、不执行；典型延迟（生效减最早进入之日零点的中位数）第二批 72 小时、"
               "第三批 168 小时，见 docs/m6c/chain/anchor_check.md。\n")
    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    with open(a.out, "w", encoding="utf-8") as fh:
        fh.write("".join(out))
    print("".join(out))
    return 0


if __name__ == "__main__":
    sys.exit(main())
