#!/usr/bin/env python3
# ============================================================================
# m6c/paper_figs.py
# 论文图 2、3、4 的正式图（1.72 版日志第三点：设计会话的草图入库，正式图由脚本重出）。全部从入库的链式输出重算，
# 口径与 m6c/paper_numbers.py、m6c/chain_anchor_report.py 相同，并把作图用的数字写成一份 Markdown，供与草图和正文核对。
# Final figures 2-4 of the paper, regenerated from the committed chain outputs; the plotted numbers are written alongside.
#
#   图 2 fig_timeline_loops：比较期（03-08 至 04-30 当地日）每日「漂移」设备小时，开环（docs/m6b/chain/open）对默认配置
#        （anchored-period，docs/m6c/chain/ding），轴下标出默认配置零级命令的生效当地日（每条一格）。
#   图 3 fig_april_labels：四月五个共模时段（m7/report_tables.py 的 APRIL 当地小时窗口）内告警设备小时按归因的堆叠柱。
#   图 4 fig_tradeoff：trailing-period（docs/m6c/chain/off）对 anchored-period 五项指标：命令条数、典型延迟（生效减最早进入之日
#        零点的中位数）、漂移设备小时、七天内丙型实例（reversal pairs）、非触发通道连带偏离日数。
#   level0 参数文件没有入库，「已执行」取 commands.csv 的全部命令（链式输出中撤销的命令不在 commands.csv，而在 review.csv）；
#   脚本把重算的 364 / 165、72 / 168、11 / 5 与 docs/m6c/chain/anchor_check.md 的数字对照打印。
#
# ---------------------------- 脚本交付五要素 -------------------------------
# 1. 执行环境 / Environment: 开发机或本地 Mac，仓库根目录，python3.9+，需要 matplotlib（pip install matplotlib）。
# 2. 调用命令 / Invocation: python3 m6c/paper_figs.py [--out-dir docs/paper/figs]
# 3. 前置条件 / Preconditions: docs/m6b/chain/open、docs/m6c/chain/off、docs/m6c/chain/ding 三档输出已入库。
# 4. 期望产出 / Expected output: --out-dir 下三张图各一份 PDF 与 PNG（300 dpi），以及 fig_numbers.md（作图数字）。
# 5. 失败兜底 / Failure fallback: 缺少某一档时退出码 2；重算的三对数字与 anchor_check.md 不一致时退出码 3（图仍输出）。
# ============================================================================
import argparse
import collections
import os
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt          # noqa: E402
import matplotlib.dates as mdates        # noqa: E402
import datetime as dt                    # noqa: E402

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(HERE, "m6b"))
sys.path.insert(0, os.path.join(HERE, "m6c"))
sys.path.insert(0, os.path.join(HERE, "m7"))
import chain_report as CR                # noqa: E402
import chain_anchor_report as AR         # noqa: E402
import decide as D                       # noqa: E402
from report_tables import APRIL          # noqa: E402

# 归因的英文名取术语对照表 docs/paper/terminology_en.md / English label names from the terminology table
LABELS = [(D.DRIFT, "“drift”", "#1f4e79"),
          (D.TRANSIENT, "“transient event”", "#f2c14e"),
          (D.ENVIRONMENT, "“fleet-wide transient”", "#c98a1b"),
          (D.SITE, "“site condition”", "#6a9a4c"),
          (D.SWITCH, "“distribution switch”", "#8c7ac8"),
          (D.QUALITY, "“quality problem”", "#9aa3ad"),
          (D.ANOMALY, "“anomaly”", "#8b1a1a")]
GREY, BLUE, RED = "#9aa3ad", "#1f4e79", "#8b1a1a"
# anchor_check.md 中的已发布数字（甲 = off，丁 = ding）/ archived numbers to reproduce
ARCHIVED = {"off": dict(lat=72.0, near=11, coll=364), "ding": dict(lat=168.0, near=5, coll=165)}


class Run(CR.Run):
    """level0 目录不在库中：已执行取 commands.csv 的全部命令 / executed = every command in commands.csv."""

    def __init__(self, d):
        self.alerts = CR.read(os.path.join(d, "alerts.csv"))
        self.commands = CR.read(os.path.join(d, "commands.csv"))
        self.review = CR.read(os.path.join(d, "review.csv"))
        self.days = {(r["device"], r["day"], r["channel"]): r for r in CR.read(os.path.join(d, "data_days.csv"))}
        self.executed = {"%s_%s" % (c["device"], c["seq"]) for c in self.commands}


def comparison_days():
    d, out = "2022-03-08", []
    while d <= "2022-04-30":
        out.append(d)
        d = D.add_days(d, 1)
    return out


def drift_per_day(run):
    c = collections.Counter(x["local_hour"][:10] for x in run.alerts if x["label"] == D.DRIFT)
    return [c.get(d, 0) for d in comparison_days()]


def april_labels(run):
    c = collections.Counter()
    for x in run.alerts:
        if any(lo <= x["local_hour"][:13] <= hi for _, lo, hi, _ in APRIL):
            c[x["label"]] += 1
    return c


def style():
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 8, "axes.spines.top": False,
                         "axes.spines.right": False, "axes.linewidth": 0.6, "xtick.major.width": 0.6,
                         "ytick.major.width": 0.6, "legend.frameon": False, "pdf.fonttype": 42})


def save(fig, out_dir, name):
    for ext in ("pdf", "png"):
        fig.savefig(os.path.join(out_dir, "%s.%s" % (name, ext)), dpi=300, bbox_inches="tight",
                    metadata={"CreationDate": None} if ext == "pdf" else None)
    plt.close(fig)


def fig_timeline(out_dir, open_, ding, eff):
    days = [dt.date.fromisoformat(d) for d in comparison_days()]
    fig, (ax, rug) = plt.subplots(2, 1, figsize=(7.2, 2.9), sharex=True,
                                  gridspec_kw=dict(height_ratios=[5, 0.7], hspace=0.08))
    ax.plot(days, open_, color=GREY, lw=1.6, label="open-loop run")
    ax.plot(days, ding, color=BLUE, lw=1.6, label="closed loop (anchored-period configuration)")
    ax.set_ylabel("“drift” device-hours\nper local day")
    ax.set_ylim(0, 200)
    ax.grid(axis="y", lw=0.4, color="#e3e3e3")
    ax.legend(loc="lower left", bbox_to_anchor=(0.0, 1.0), ncol=2)
    ax.tick_params(axis="x", length=0)
    cnt = collections.Counter(eff)
    for d, n in cnt.items():
        x = dt.date.fromisoformat(d)
        rug.bar(x, n, width=0.7, color=RED)
    rug.set_ylim(0, max(cnt.values()) + 0.5)
    rug.set_yticks(range(1, max(cnt.values()) + 1))
    rug.tick_params(axis="y", labelsize=6)
    rug.set_ylabel("commands\ntaking effect", rotation=0, ha="right", va="center", fontsize=7)
    rug.xaxis.set_major_locator(mdates.WeekdayLocator(byweekday=mdates.TU))
    rug.xaxis.set_major_formatter(mdates.DateFormatter("%-d %b"))
    rug.set_xlim(days[0] - dt.timedelta(days=0.6), days[-1] + dt.timedelta(days=0.6))
    save(fig, out_dir, "fig_timeline_loops")


def fig_april(out_dir, arms):
    fig, ax = plt.subplots(figsize=(3.4, 2.8))
    names = ["Open-loop run", "Closed loop\n(anchored-period)"]
    for i, c in enumerate(arms):
        bottom = 0
        for key, lab, col in LABELS:
            v = c.get(key, 0)
            ax.bar(i, v, bottom=bottom, width=0.55, color=col, edgecolor="white", lw=0.5, label=lab if i == 0 else None)
            bottom += v
        ax.text(i, bottom + 8, "{:,}".format(bottom), ha="center", va="bottom", fontsize=7)
    ax.set_xticks(range(len(arms)))
    ax.set_xticklabels(names)
    ax.set_xlim(-0.5, len(arms) - 0.5)
    ax.set_ylabel("device-hours in the five April episodes")
    ax.legend(loc="upper left", bbox_to_anchor=(1.0, 1.0), fontsize=7, reverse=True)
    save(fig, out_dir, "fig_april_labels")


def fig_tradeoff(out_dir, m):
    keys = [("cmds", "Re-scaling\ncommands", "{:d}"), ("lat", "Typical\nlatency (h)", "{:.0f}"),
            ("drift", "“Drift”\ndevice-hours", "{:,}"), ("near", "Reversal pairs\n(within 7 days)", "{:d}"),
            ("coll", "Co-rescaled\ndeviation days", "{:d}")]
    fig, axs = plt.subplots(1, len(keys), figsize=(7.2, 1.9))
    for ax, (k, title, f) in zip(axs, keys):
        vals = [m["off"][k], m["ding"][k]]
        ax.bar([0, 1], vals, width=0.6, color=[GREY, BLUE])
        for i, v in enumerate(vals):
            ax.text(i, v, f.format(int(v) if f != "{:.0f}" else v), ha="center", va="bottom", fontsize=7)
        ax.set_title(title, fontsize=8)
        ax.set_xticks([])
        ax.set_xlim(-0.6, 1.6)
        ax.set_ylim(0, max(vals) * 1.2)
        ax.tick_params(axis="y", labelsize=7)
    fig.subplots_adjust(wspace=0.7)
    handles = [plt.Rectangle((0, 0), 1, 1, color=c) for c in (GREY, BLUE)]
    fig.legend(handles, ["trailing-period configuration", "anchored-period configuration (default)"],
               loc="lower center", bbox_to_anchor=(0.5, -0.08), ncol=2)
    save(fig, out_dir, "fig_tradeoff")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-dir", default="docs/paper/figs")
    a = ap.parse_args()
    dirs = {"open": "docs/m6b/chain/open", "off": "docs/m6c/chain/off", "ding": "docs/m6c/chain/ding"}
    for d in dirs.values():
        if not os.path.exists(os.path.join(d, "commands.csv")):
            print("ERROR: 缺少 %s" % d, file=sys.stderr)
            return 2
    R = {k: Run(d) for k, d in dirs.items()}
    os.makedirs(a.out_dir, exist_ok=True)
    style()

    # 图 2 / figure 2
    s_open, s_ding = drift_per_day(R["open"]), drift_per_day(R["ding"])
    eff = sorted(CR.lday(c["effective_at"]) for c in R["ding"].commands)
    fig_timeline(a.out_dir, s_open, s_ding, eff)
    # 图 3 / figure 3
    apr = [april_labels(R["open"]), april_labels(R["ding"])]
    fig_april(a.out_dir, apr)
    # 图 4 / figure 4
    m = {}
    for k in ("off", "ding"):
        run = R[k]
        m[k] = dict(cmds=len(run.commands), lat=AR.median(AR.entry_delays(run)),
                    drift=sum(1 for x in run.alerts if x["label"] == D.DRIFT),
                    near=sum(1 for _, _, x, _, _, y, _ in CR.type_c(run) if AR.gap(x, y) <= 7),
                    coll=AR.collateral(run))
    fig_tradeoff(a.out_dir, m)

    # 作图数字 / plotted numbers
    w = ["# 论文图 2、3、4 的作图数字（m6c/paper_figs.py 生成）\n\n"]
    w.append("## 图 2：每日「漂移」设备小时与默认配置零级命令的生效日\n\n| 当地日 | 开环 | 默认配置 | 生效命令 |\n| --- | --- | --- | --- |\n")
    ec = collections.Counter(eff)
    for d, x, y in zip(comparison_days(), s_open, s_ding):
        w.append("| %s | %d | %d | %s |\n" % (d[5:], x, y, ec.get(d, "")))
    w.append("| 合计 | %d | %d | %d |\n\n" % (sum(s_open), sum(s_ding), len(eff)))
    w.append("## 图 3：四月五个时段的告警设备小时按归因\n\n| 归因 | 开环 | 默认配置 |\n| --- | --- | --- |\n")
    for key, lab, _ in LABELS:
        w.append("| %s | %d | %d |\n" % (lab.strip("“”"), apr[0].get(key, 0), apr[1].get(key, 0)))
    w.append("| 合计 | %d | %d |\n\n" % (sum(apr[0].values()), sum(apr[1].values())))
    w.append("## 图 4：两种闭环配置的五项指标\n\n| 指标 | trailing（off） | anchored（ding） | anchor_check.md |\n| --- | --- | --- | --- |\n")
    bad = 0
    for k, name in (("cmds", "命令条数"), ("lat", "典型延迟（小时）"), ("drift", "漂移设备小时"),
                    ("near", "七天内丙型实例"), ("coll", "非触发通道连带偏离日数")):
        arch = ""
        if k in ARCHIVED["off"]:
            ok = all(m[v][k] == ARCHIVED[v][k] for v in ("off", "ding"))
            bad += 0 if ok else 1
            arch = "%s / %s（%s）" % (ARCHIVED["off"][k], ARCHIVED["ding"][k], "一致" if ok else "不一致")
        w.append("| %s | %s | %s | %s |\n" % (name, m["off"][k], m["ding"][k], arch))
    with open(os.path.join(a.out_dir, "fig_numbers.md"), "w", encoding="utf-8") as fh:
        fh.write("".join(w))
    print("".join(w))
    return 3 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
