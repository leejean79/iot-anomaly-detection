#!/usr/bin/env python3
# ============================================================================
# m6c/ckpt_breakdown.py
# 论文 6.5 系统性能条目的检查点数字（论文数字裁决第四节第一条、第五节第一条）：从一次运行的检查点采样（syn-m3-watch.sh 取回的
# ckpt_sizes.csv、ckpt_history.csv）算出整次检查点体积最大的那一次的分算子构成（每个算子的状态体积与最大子任务），以及检查点
# 端到端时长的中位数与最大值。不需要集群上的检查点目录。只计数，不下结论。
# 另列每个算子在全程任一检查点上的最大体积（各算子达到最大的时刻不同，与最大那次的构成不是同一个口径）。
# Per-operator composition of the largest checkpoint, each operator's own maximum over the run, and end-to-end durations.
#
# ---------------------------- 脚本交付五要素 -------------------------------
# 1. 执行环境 / Environment: 开发机或本地 Mac，仓库根目录，python3.9+（只用标准库）。
# 2. 调用命令 / Invocation: python3 m6c/ckpt_breakdown.py <运行目录> [<运行目录> ...] [--out docs/paper/ckpt_breakdown.md]
#    例：python3 m6c/ckpt_breakdown.py docs/m6b/full/a docs/m6b/full/b docs/m6c/full/a docs/m6c/full/b
# 3. 前置条件 / Preconditions: 每个运行目录下有 ckpt_sizes.csv（列 wall_clock,ckpt_id,ckpt_status,operator,state_size_bytes,...,
#    max_subtask_bytes,...）；ckpt_history.csv（列 id,status,trigger_time,latest_ack_time,end_to_end_sec）可缺。
# 4. 期望产出 / Expected output: --out 处的 Markdown；终端打印同样内容。
# 5. 失败兜底 / Failure fallback: 某个目录缺 ckpt_sizes.csv 时跳过并在表里写明；全部缺失时退出码 2。
# ============================================================================
import argparse
import collections
import csv
import os
import statistics
import sys

SHORT = [("M3-LSTM-AE", "上下文模块"), ("Pmcod", "点通道"), ("RobustScaler", "标准化（含紧凑缓存）"),
         ("AdaptiveScaler", "标准化（含紧凑缓存）"), ("RawCache", "原始缓存与守卫"), ("M5b", "性能层"), ("M5a", "数据层"),
         ("M7", "聚合模块"), ("Fleet", "聚合模块"), ("RoundAssembler", "成轮"), ("MonitoringAggregator", "监测汇总"),
         ("Source", "数据源")]


def short(op):
    for k, v in SHORT:
        if k in op:
            return v
    return op.split(" -> ")[0][:40]


def mb(b):
    return "%.1f MB" % (b / 1e6)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("dirs", nargs="+")
    ap.add_argument("--out", default="docs/paper/ckpt_breakdown.md")
    a = ap.parse_args()
    out = ["# 检查点的分算子构成与端到端时长（m6c/ckpt_breakdown.py 生成）\n\n"]
    any_ok = False
    for d in a.dirs:
        p = os.path.join(d, "ckpt_sizes.csv")
        if not os.path.exists(p):
            out.append("## %s\n\n缺少 ckpt_sizes.csv，跳过。\n\n" % d)
            continue
        any_ok = True
        rows = [r for r in csv.DictReader(open(p, encoding="utf-8")) if r.get("ckpt_status", "COMPLETED") == "COMPLETED"]
        tot = collections.Counter()
        for r in rows:
            tot[r["ckpt_id"]] += int(r["state_size_bytes"] or 0)
        cid, big = max(tot.items(), key=lambda x: (x[1], int(x[0])))
        last = max(tot, key=int)
        per = collections.defaultdict(lambda: [0, 0])
        runmax = collections.Counter()              # 各算子在全程任一检查点上的最大体积 / per-operator maximum over the run
        perck = collections.Counter()
        for r in rows:
            perck[(r["ckpt_id"], short(r["operator"]))] += int(r["state_size_bytes"] or 0)
        for (c, name), b in perck.items():
            runmax[name] = max(runmax[name], b)
        for r in rows:
            if r["ckpt_id"] == cid:
                v = per[short(r["operator"])]
                v[0] += int(r["state_size_bytes"] or 0)
                v[1] = max(v[1], int(r.get("max_subtask_bytes") or 0))
        out.append("## %s\n\n最大的一次：第 %s 个检查点，合计 %s；最后一次（第 %s 个）合计 %s；采样到的检查点 %d 个。\n\n"
                   % (d, cid, mb(big), last, mb(tot[last]), len(tot)))
        out.append("| 算子 | 状态体积（最大那次） | 占比 | 最大子任务（最大那次） | 该算子全程最大 |\n| --- | --- | --- | --- | --- |\n")
        for name, (b, m) in sorted(per.items(), key=lambda x: -x[1][0]):
            out.append("| %s | %s | %.0f%% | %s | %s |\n" % (name, mb(b), 100.0 * b / big if big else 0, mb(m), mb(runmax[name])))
        h = os.path.join(d, "ckpt_history.csv")
        if os.path.exists(h):
            e2e = [float(r["end_to_end_sec"]) for r in csv.DictReader(open(h, encoding="utf-8"))
                   if r.get("status") == "COMPLETED" and r.get("end_to_end_sec")]
            if e2e:
                out.append("\n检查点端到端时长：%d 个，中位数 %.3f 秒，最大 %.3f 秒。\n\n"
                           % (len(e2e), statistics.median(e2e), max(e2e)))
        else:
            out.append("\n缺少 ckpt_history.csv，端到端时长不可得。\n\n")
    if not any_ok:
        print("ERROR: 所有目录都缺少 ckpt_sizes.csv", file=sys.stderr)
        return 2
    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    with open(a.out, "w", encoding="utf-8") as fh:
        fh.write("".join(out))
    print("".join(out))
    return 0


if __name__ == "__main__":
    sys.exit(main())
