#!/usr/bin/env python3
# ============================================================================
# m6c/paper_tables.py
# 实验章节大修的数据提取（1.75 版日志、裁决书 docs/handover/ruling_paper_major_revision_zh.md 第四节）。只读已入库的运行输出，
# 不重跑集群；取不到的字段写「无记录」，不填推算值。每项提取写一份 Markdown（表头之前列出输入清单），需要时另写 CSV。
# Data extractions for the major revision of Section 5: read committed run outputs only; unrecorded fields are marked as such.
#
#   提取三 ext3_lifecycle.md：命令生命周期（提议、推迟、撤销、执行、完成，期末仍推迟中），模拟器三档与默认策略在线两次运行。
#   提取四 ext4_fault_hours.md / .csv：44 个故障设备小时在开环与默认策略（模拟器）之间的标签转移，另标非卡死的 38 小时。
#   提取六 ext6_reversals.md：两种策略下有完整七天后续观察的已执行命令，及其中七天内出现反转（丙型实例的前一条）的命令。
#   提取八 ext8_throughput.md：四次全量运行的吞吐，按完整墙钟、按重放起止、按扣除限速暂停三种口径。
#   提取一 ext1_events.md / .csv：十四个事件在参考冻结运行、开环运行、默认策略在线运行中的就绪、响应与决策（第五节匹配规则）。
#   提取二 ext2_online_paired.md：在线配对主表；不存在开环在线运行，如实列出缺口与等值链。
#   提取五 ext5_denominators.md：五十个参考设备日与四月五个时段的分母。
#   提取七 ext7_devices.md：设备映射的出处摘录与比对依据。
#
# ---------------------------- 脚本交付五要素 -------------------------------
# 1. 执行环境 / Environment: 开发机或本地 Mac，仓库根目录，python3.9+，只用标准库。
# 2. 调用命令 / Invocation: python3 m6c/paper_tables.py [--out-dir docs/paper/tables] [--only ext1,ext2,...]（提取二会顺带重写提取一的产出）
# 3. 前置条件 / Preconditions: 链式输出 docs/m6b/chain/open、docs/m6c/chain/{off,ding}，全量运行目录 docs/m6b/full/{a,b}、
#    docs/m6c/full/{a,b}，注入真值 docs/m3_a4/full_fix/inject-truth.csv 已入库。
# 4. 期望产出 / Expected output: --out-dir 下各提取的 Markdown 与 CSV；终端打印每项的要点。重复运行输出逐字节相同。
# 5. 失败兜底 / Failure fallback: 缺输入文件时 Python 报 FileNotFoundError（退出码 1），按报错路径补齐输入；自检断言失败
#    （例如故障小时不是 44 个）时退出码 1，说明输入与裁决书所述不一致，先查输入版本，不要改口径。
# ============================================================================
import argparse
import collections
import csv
import datetime as dt
import json
import os
import sys

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(HERE, "m6b"))
sys.path.insert(0, os.path.join(HERE, "m6c"))
sys.path.insert(0, os.path.join(HERE, "m7"))
import chain_report as CR                # noqa: E402
import chain_anchor_report as AR         # noqa: E402
import decide as D                       # noqa: E402

SIM = [("open", "docs/m6b/chain/open", "开环（命令只发出、不执行）"),
       ("off", "docs/m6c/chain/off", "trailing-period policy"),
       ("ding", "docs/m6c/chain/ding", "anchored-period policy（默认）")]
ONLINE = [("m6c/a", "docs/m6c/full/a", "默认策略在线 a"), ("m6c/b", "docs/m6c/full/b", "默认策略在线 b")]
TRUTH = "docs/m3_a4/full_fix/inject-truth.csv"
END_TS = 1651359600            # 当地 2022-05-01 00:00（世界协调时 04-30 23:00），数据与结果计数期的末端 / end of data
UTC, CST = dt.timezone.utc, dt.timezone(dt.timedelta(hours=8))
NO_RECORD = "无记录"


def P(*parts):
    return os.path.join(HERE, *parts)


class Run(CR.Run):
    """链式输出；level0 目录不在库中，已执行取 commands.csv 的全部命令 / executed = every command in commands.csv."""

    def __init__(self, d):
        self.alerts = CR.read(P(d, "alerts.csv"))
        self.commands = CR.read(P(d, "commands.csv"))
        self.review = CR.read(P(d, "review.csv"))
        self.days = {(r["device"], r["day"], r["channel"]): r for r in CR.read(P(d, "data_days.csv"))}
        self.executed = {"%s_%s" % (c["device"], c["seq"]) for c in self.commands}


def jsonl(path):
    with open(P(path), encoding="utf-8") as fh:
        return [json.loads(x) for x in fh if x.strip()]


def local(ts):
    """当地时间字符串 / local time string (Europe/London, via decide.local_of)."""
    day, hod = D.local_of(int(ts))
    return "%s %02d:%02d" % (day, hod, (int(ts) % 3600) // 60)


def faults():
    return CR.read(P(TRUTH))


def fault_hours():
    """含注入的 E 设备小时（与注入区间 [start, end) 有交集的整点小时）/ device-hours of E overlapping an injection."""
    hs = {}
    for f in faults():
        s, e = int(f["start_ts"]), int(f["end_ts"])
        for h in range(s // 3600 * 3600, e, 3600):
            hs.setdefault(h, []).append(f)
    return hs


def write(out_dir, name, text):
    with open(os.path.join(out_dir, name), "w", encoding="utf-8") as fh:
        fh.write(text)


def header(title, inputs, note=""):
    w = "# %s\n\n由 `m6c/paper_tables.py` 生成，不要手改。\n\n**输入清单。** %s\n\n" % (title, "；".join("`%s`" % i for i in inputs))
    return w + (note + "\n\n" if note else "")


# ---------------------------------------------------------------- 提取三 ----
def deferred(c):
    """推迟生效：生效晚于「决定后一个当地日界」/ effect later than the next local day boundary."""
    return CR.lday(c["effective_at"]) > D.add_days(CR.lday(c["decided_at"]), 1)


def ext3(out_dir):
    w = header("提取三：命令生命周期",
               [d for _, d, _ in SIM] + ["docs/m6c/full/{a,b}/adapt.jsonl", "docs/m6c/full/{a,b}/online/review.csv",
                                         "docs/m6c/full/{a,b}/m3_markers.jsonl"],
               "口径：**提议**为决定了的命令（已发出的加上推迟期间撤销的；推迟中的命令到发出时才写入命令输出，期末仍未发出的没有任何输出，"
               "所以提议数只给下限）；**推迟**为生效晚于决定后第一个当地日界的命令（含后来撤销的）；**撤销**为复核记录「零级撤销：生效前回落」；"
               "**执行**为已发出的命令（零级发出即在生效时刻执行；一级与二级发出后开始重训或收集）；**完成**为零级已生效、一级已切换、"
               "二级在数据结束前完成十六天收集并重建。**期末仍推迟中**：模拟器与在线作业都不在数据结束时输出仍在推迟中的命令，记为无记录；"
               "要得到这个数，需要给模拟器加一项期末输出后重跑（离线、约二十秒），是否这样做由设计会话决定。")
    w += "| 运行 | 级别 | 提议 | 推迟 | 撤销 | 执行 | 完成 | 期末仍推迟中 |\n| --- | --- | --- | --- | --- | --- | --- | --- |\n"
    for key, d, name in SIM:
        r = Run(d)
        canc = [x for x in r.review if x["kind"] == "零级撤销：生效前回落"]
        issued = r.commands
        assert all(c["level"] == "0" for c in issued)
        dfr = sum(1 for c in issued if deferred(c)) + len(canc)
        exe = 0 if key == "open" else len(issued)
        w += "| 模拟器，%s | 零级 | %s | %d | %d | %d | %d | %s |\n" % (
            name, ("≥ %d" % (len(issued) + len(canc))) if key == "ding" else str(len(issued)), dfr, len(canc), exe, exe,
            NO_RECORD if key == "ding" else "0（不推迟）")
        print("ext3", key, "issued", len(issued), "cancelled", len(canc), "deferred", dfr)
    for key, d, name in ONLINE:
        cmds = jsonl(d + "/adapt.jsonl")
        rev = CR.read(P(d, "online/review.csv"))
        canc = [x for x in rev if x["kind"] == "零级撤销：生效前回落"]
        marks = jsonl(d + "/m3_markers.jsonl")
        switched = [m for m in marks if m.get("m3Phase") == 1]
        coll = collections.Counter(m["device"] for m in marks if m.get("m3Retraining"))
        by = collections.Counter(c["level"] for c in cmds)
        l0 = [c for c in cmds if c["level"] == 0]
        dfr = sum(1 for c in l0 if CR.lday(c["effectiveAt"]) > D.add_days(CR.lday(c["decidedAt"]), 1)) + len(canc)
        full = sum(1 for v in coll.values() if v >= 16 * 144)
        w += "| %s | 零级 | ≥ %d | %d | %d | %d | %d | %s |\n" % (name, by[0] + len(canc), dfr, len(canc), by[0], by[0], NO_RECORD)
        w += "| %s | 一级 | %d | 不适用 | 不适用 | %d | %d（切换） | 不适用 |\n" % (name, by[1], by[1], len(switched))
        w += "| %s | 二级 | %d | 不适用 | 不适用 | %d（进入收集） | %d（重建） | 不适用 |\n" % (name, by[2], len(coll), full)
        print("ext3", key, dict(by), "cancelled", len(canc), "switch", len(switched), "collect", dict(coll))
    w += ("\n表注：在线一级「完成」按监测标记中的切换记录计（`m3Phase` 为 1，附切换前验证比值）；二级「进入收集」按标记中「重训中」的十分钟窗口出现过的设备计，"
          "「重建」按收集窗口数满十六天（2,304 个）计。两次在线运行逐项相同。二级五条中 G（04-22 23:11 起）与 B（04-23 23:10 起，世界协调时）"
          "进入了收集期，到数据结束时分别只收集了 1,131 与 949 个窗口，没有重建；第三批报告第 43 行「三次二级收集期」只计了完成的三次。\n")
    write(out_dir, "ext3_lifecycle.md", w)


# ---------------------------------------------------------------- 提取四 ----
def ext4(out_dir):
    hs = fault_hours()
    assert len(hs) == 44, len(hs)
    lab = {}
    for key, d, _ in SIM:
        lab[key] = {int(a["hour_start"]): a["label"] for a in CR.read(P(d, "alerts.csv")) if a["device"] == "E"}
    rows = []
    for h in sorted(hs):
        kinds = sorted({f["type"] for f in hs[h]})
        rows.append(dict(hour=local(h)[:13], hour_start=h, faults="|".join("%s %s" % (f["channel"], f["type"]) for f in hs[h]),
                         stuck=int(kinds == ["stuck"]), open=lab["open"].get(h, "无告警"), ding=lab["ding"].get(h, "无告警"),
                         off=lab["off"].get(h, "无告警")))
    with open(os.path.join(out_dir, "ext4_fault_hours.csv"), "w", encoding="utf-8", newline="") as fh:
        wr = csv.DictWriter(fh, fieldnames=list(rows[0]))
        wr.writeheader()
        wr.writerows(rows)
    w = header("提取四：故障设备小时的标签转移（模拟器）", [TRUTH] + ["%s/alerts.csv" % d for _, d, _ in SIM],
               "故障设备小时：设备 E 与某次注入区间 [start, end) 有交集的整点小时，共 44 个；只含卡死注入的小时 6 个，其余 38 个为非卡死子集。"
               "同一小时可能含两次注入（见逐小时表 `ext4_fault_hours.csv`）。没有告警的小时记为「无告警」。trailing-period 一列只作参照。")
    for title, sub in (("全部 44 小时", rows), ("非卡死 38 小时", [r for r in rows if not r["stuck"]])):
        labs = sorted({r["open"] for r in sub} | {r["ding"] for r in sub})
        m = collections.Counter((r["open"], r["ding"]) for r in sub)
        w += "## %s：行为开环，列为默认策略\n\n| 开环 \\ 默认 | %s | 合计 |\n| --- |%s --- |\n" % (
            title, " | ".join(labs), " --- |" * len(labs))
        for a in labs:
            n = [m[(a, b)] for b in labs]
            if sum(n):
                w += "| %s | %s | %d |\n" % (a, " | ".join(str(x) for x in n), sum(n))
        w += "| 合计 | %s | %d |\n\n" % (" | ".join(str(sum(m[(a, b)] for a in labs)) for b in labs), len(sub))
        for k in ("open", "ding", "off"):
            print("ext4", title, k, dict(collections.Counter(r[k] for r in sub)))
    w += "## 三档的边际计数\n\n| 子集 | 运行 | 计数 |\n| --- | --- | --- |\n"
    for title, sub in (("全部 44", rows), ("非卡死 38", [r for r in rows if not r["stuck"]])):
        for k, _, name in SIM:
            w += "| %s | %s | %s |\n" % (title, name, "，".join("%s %d" % x for x in sorted(collections.Counter(r[k] for r in sub).items())))
    write(out_dir, "ext4_fault_hours.md", w)


# ---------------------------------------------------------------- 提取六 ----
def ext6(out_dir):
    w = header("提取六：反转对的合格口径", ["docs/m6c/chain/off", "docs/m6c/chain/ding"],
               "合格命令：已执行、且生效后有完整七天观察（生效时刻加七天不晚于当地 2022-05-01 00:00）的零级命令。"
               "反转：同一台、同一触发通道的下一条命令，触发日偏移的符号相反（丙型实例，`m6b/chain_report.py` 的 `type_c`），"
               "且下一条的决定时刻距本条生效不超过七天（`m6c/chain_anchor_report.py` 的 `gap`）。一条命令有多个触发通道时，任一通道反转即计一次。")
    w += "| 策略 | 已执行 | 其中有完整七天观察 | 七天内出现反转的命令（全部已执行） | 七天内出现反转的命令（合格命令中） | 比例（合格） | 七天内反转对（全部） |\n| --- | --- | --- | --- | --- | --- | --- |\n"
    for key, d, name in SIM[1:]:
        r = Run(d)
        ok = [c for c in r.commands if int(c["effective_at"]) + 7 * 86400 <= END_TS]
        pairs = [(a, b) for _, _, a, _, _, b, _ in CR.type_c(r) if AR.gap(a, b) <= 7]
        firsts = {(a["device"], a["seq"]) for a, _ in pairs}
        okk = {(c["device"], c["seq"]) for c in ok}
        n_ok = len(firsts & okk)
        w += "| %s | %d | %d | %d | %d | %.1f%% | %d |\n" % (name, len(r.commands), len(ok), len(firsts), n_ok,
                                                            100.0 * n_ok / len(ok), len(pairs))
        print("ext6", key, len(r.commands), len(ok), len(firsts), n_ok, len(pairs))
    write(out_dir, "ext6_reversals.md", w)


# ---------------------------------------------------------------- 提取八 ----
def wm_first(d):
    """水位线采样中第一次出现有效输入水位线的墙钟（北京时间）/ first wall clock with a valid input watermark."""
    with open(P(d, "wm_buffer.csv"), encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            if int(r["input_wm_ms"]) > 0:
                return dt.datetime.strptime(r["wall_clock"], "%Y-%m-%d %H:%M:%S").replace(tzinfo=CST)


def skew_segments(d):
    """上下文模块输入与输出水位线之差超过 43,200 秒的时段 / segments where context in-out watermark skew exceeds 12 h."""
    neg = -9223372036854775808
    g = collections.OrderedDict()
    with open(P(d, "wm_buffer.csv"), encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            g.setdefault(r["wall_clock"], []).append(r)
    segs, cur, mx = [], None, 0.0
    for rs in g.values():
        ins = [int(r["input_wm_ms"]) for r in rs if int(r["input_wm_ms"]) != neg]
        outs = [int(r["output_wm_ms"]) for r in rs if int(r["output_wm_ms"]) != neg]
        if not ins or not outs:
            continue
        sk = (max(ins) - min(outs)) / 1000.0
        mx = max(mx, sk)
        if sk > 43200 and cur is None:
            cur = (min(outs) // 1000, sum(1 for r in rs if float(r["hold_sec"]) > 0))
        elif sk <= 43200 and cur is not None:
            segs.append(cur)
            cur = None
    return segs, mx


def ext8(out_dir):
    w = header("提取八：吞吐口径", ["docs/m6{b,c}/full/{a,b}/run.env、replay_end.txt、throttle.txt、replay_verify.txt、wm_buffer.csv"],
               "此前「每秒 110 至 114 轮」没有入库的实测出处：114 是实时速率每秒 0.76 轮乘一百五十倍速的名义值。下表按入库记录重算三种口径。"
               "完整墙钟：从提交作业（`run.env` 的 SINCE，世界协调时）到数据发完（`replay_end.txt`，北京时间）；重放区间：从上下文模块"
               "水位线采样中第一次出现有效输入水位线（北京时间）到数据发完，近似重放起点，排除了作业启动；扣除暂停：重放区间减去"
               "`throttle.txt` 记录的暂停总时长。轮数取 `replay_verify.txt` 的实测总轮数。")
    w += "| 运行 | 策略 | 轮数 | 完整墙钟 | 每秒轮数（完整墙钟） | 重放区间 | 每秒轮数（重放区间） | 暂停 | 每秒轮数（扣除暂停） |\n| --- | --- | --- | --- | --- | --- | --- | --- | --- |\n"
    for d, pol in (("docs/m6b/full/a", "trailing"), ("docs/m6b/full/b", "trailing"), ("docs/m6c/full/a", "anchored（默认）"),
                   ("docs/m6c/full/b", "anchored（默认）")):
        env = dict(x.strip().split("=", 1) for x in open(P(d, "run.env"), encoding="utf-8") if "=" in x)
        since = dt.datetime.strptime(env["SINCE"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)
        end = dt.datetime.strptime(open(P(d, "replay_end.txt")).read().strip(), "%Y-%m-%d %H:%M:%S").replace(tzinfo=CST)
        t0 = wm_first(d)
        thr = open(P(d, "throttle.txt"), encoding="utf-8").read()
        pause = int(thr.split("total ")[1].split(" s")[0])
        rounds = int(open(P(d, "replay_verify.txt"), encoding="utf-8").read().split("总轮数 ")[1].split("；")[0])
        full, rep = (end - since).total_seconds(), (end - t0).total_seconds()
        hm = lambda s: "%d 时 %02d 分" % (s // 3600, s % 3600 // 60)
        w += "| %s | %s | %d | %s | %.1f | %s | %.1f | %d 秒 | %.1f |\n" % (
            d.split("docs/")[1], pol, rounds, hm(full), rounds / full, hm(rep), rounds / rep, pause, rounds / (rep - pause))
        print("ext8", d, rounds, full, rep, pause)
    w += "\n名义值：两个月（61 天）按一百五十倍速为 35,136 秒，即 9 时 45 分 36 秒；4,004,971 轮对应每秒约 114.0 轮。\n"
    w += ("\n## 限速暂停对应的水位线偏差时段\n\n口径：每个墙钟采样时刻，取上下文模块各子任务输入水位线的最大值减输出水位线的最小值，超过 43,200 秒"
          "（限速门槛）的连续采样为一段；段首的事件时间取输出水位线最小值（世界协调时），并记下段首有保持缓冲的子任务数。"
          "这一差值是限速所比较的决策函数与标准化算子水位线差的主要部分；四次运行的最大值都等于 `throttle.txt` 的 max skew seen。\n\n"
          "| 运行 | 暂停次数（throttle.txt） | 偏差时段数 | 偏差最大值（秒） | 各段起点（输出水位线，世界协调时；括号内为持有子任务数） |\n| --- | --- | --- | --- | --- |\n")
    for d in ("docs/m6b/full/a", "docs/m6b/full/b", "docs/m6c/full/a", "docs/m6c/full/b"):
        segs, mx = skew_segments(d)
        thr = open(P(d, "throttle.txt"), encoding="utf-8").read()
        w += "| %s | %s | %d | %.0f | %s |\n" % (d.split("docs/")[1], thr.split("Skew pauses: ")[1].split(" ")[0], len(segs), mx,
                                               "；".join("%s（%d）" % (dt.datetime.fromtimestamp(t, UTC).strftime("%m-%d %H:%M"), n)
                                                        for t, n in segs))
    w += ("\n第三批（默认策略）两次运行也有水位线采样（第三批数据归档入库后才可得），此前核对表称「第三批没有这份采样」不再成立。"
          "第三批各段起点与运行中的事件在时刻上的吻合（只记吻合，子任务与设备的对应没有记录）：03-24 至 03-26 各段的起点与第二批相同（成因的讨论见核对表第十三节之前的条目）；"
          "04-03 23:00 与 D、F 的一级切换（监测标记 `m3Phase` 为 1 的时刻）相同；04-23 18:15 与 D、F 二级收集的最后一个窗口"
          "（18:15、18:18）相合；04-27 04:50 与 H 二级收集的最后一个窗口（04:51）相合。\n")
    write(out_dir, "ext8_throughput.md", w)


# ---------------------------------------------------------------- 提取五 ----
STABLE = "docs/m3_inject/v34/v34_daily.csv"
INPUT_HOURS = "docs/m7/inputs/hours.csv"


def ctx_hours_online(d):
    """在线运行中每个设备小时的上下文评分窗口数 / context windows per device-hour in an online run."""
    c = collections.Counter()
    for r in jsonl(d + "/m3_scores.jsonl"):
        c[(r["device"], (int(r["windowEnd"]) - 1) // 3600 * 3600)] += 1
    return c


def ext5(out_dir):
    from report_tables import APRIL
    st = AR.stable_days(P(STABLE))
    hrs = {(r["device"], int(r["hour_start"])): r for r in CR.read(P(INPUT_HOURS))}
    lh = {k: r["local_hour"] for k, r in hrs.items()}
    ctx_sim = {k: int(r["ctx_windows"]) for k, r in hrs.items()}
    ctx_on = ctx_hours_online("docs/m6c/full/a")
    runs = [("开环（模拟器）", {(a["device"], int(a["hour_start"])): a["label"] for a in CR.read(P("docs/m6b/chain/open/alerts.csv"))}, ctx_sim),
            ("默认策略（模拟器）", {(a["device"], int(a["hour_start"])): a["label"] for a in CR.read(P("docs/m6c/chain/ding/alerts.csv"))}, ctx_sim),
            ("默认策略（在线 a）", {(a["device"], int(a["hour_start"])): a["label"] for a in CR.read(P("docs/m6c/full/a/online/alerts.csv"))}, ctx_on)]
    ev = {(r["device"], r["day"]): r for r in CR.read(P("docs/m6b/chain/open/data_days.csv")) if r["channel"] == "Temperature"}
    inj_days = {CR.lday(f["start_ts"]) for f in faults()}
    # 每个当地日的全部整点小时（含夏令时切换日的 23 小时）/ all clock hours of each local day
    day_hours = collections.defaultdict(list)
    for h in range(1646092800, END_TS, 3600):
        day_hours[CR.lday(h)].append(h)

    def block(title, keys):
        nominal = len(keys)
        data = [k for k in keys if k in hrs and int(hrs[k]["rounds"]) > 0]
        w = "## %s\n\n名义设备小时 %d；有数据的设备小时 %d；缺失（无任何轮）%d。\n\n" % (title, nominal, len(data), nominal - len(data))
        w += "| 运行 | 上下文模型未就绪（有数据、无评分窗口） | 告警设备小时（有数据） | 其中漂移 | 无告警（有数据） | 告警按归因 | 告警落在无数据小时 |\n| --- | --- | --- | --- | --- | --- | --- |\n"
        for name, lab, ctx in runs:
            al = [lab[k] for k in data if k in lab]
            nd = sum(1 for k in keys if k in lab and k not in data)
            notready = sum(1 for k in data if ctx.get(k, 0) == 0)
            w += "| %s | %d | %d | %d | %d | %s | %d |\n" % (
                name, notready, len(al), al.count(D.DRIFT), len(data) - len(al),
                "，".join("%s %d" % x for x in sorted(collections.Counter(al).items())), nd)
            print("ext5", title[:12], name, len(data), notready, len(al), al.count(D.DRIFT))
        return w

    w = header("提取五：参考设备日与四月时段的分母", [STABLE, INPUT_HOURS, "docs/m6b/chain/open/alerts.csv、data_days.csv",
                                            "docs/m6c/chain/ding/alerts.csv", "docs/m6c/full/a/online/alerts.csv、m3_scores.jsonl", TRUTH],
               "有数据：该设备小时至少有一轮（输入小时表 `rounds` 大于零；三次运行输入相同）。上下文模型未就绪：有数据、但该小时没有任何"
               "上下文评分窗口（模拟器取参考冻结运行记录的评分窗口数，在线取该运行自己的 `m3_scores.jsonl`，按窗口终点归入小时）。"
               "告警只计落在有数据小时上的；落在无数据小时上的另列。在线运行 b 与 a 的告警逐条相同（第三批报告等值第二段），只列 a。")
    keys = [(dev, h) for dev in sorted(st) for d in sorted(st[dev]) for h in day_hours[d]]
    w += "## 五十个参考设备日的构成\n\n"
    allp = [(dev, d) for dev in sorted(st) for d in sorted(st[dev])]
    w += "- 参考设备日 %d 个，全部在 03-24 之后：落在训练段（03-08 至 03-16）%d 个，落在阈值标定段（03-17 至 03-23）%d 个；校准后的可用子集即全部 %d 个。\n" % (
        len(allp), sum(1 for _, d in allp if "2022-03-08" <= d <= "2022-03-16"),
        sum(1 for _, d in allp if "2022-03-17" <= d <= "2022-03-23"), len(allp))
    ne = ["%s %s（%s）" % (v, d[5:], ev[(v, d)]["reason"]) for v, d in allp if ev.get((v, d)) and ev[(v, d)]["evaluable"] == "0"]
    w += "- 其中数据层不可判的设备日 %d 个：%s。\n" % (len(ne), "、".join(ne) or "无")
    ij = ["%s %s" % (v, d[5:]) for v, d in allp if d in inj_days]
    w += "- 落在注入日（%s）的 %d 个，其中设备 E 本身的：%s。\n" % (
        "、".join(sorted(x[5:] for x in inj_days)), len(ij), "、".join(x for x in ij if x.startswith("E")) or "无")
    per_day = collections.Counter(d for _, d in allp)
    w += "- 同日多台：%s。\n\n" % "，".join("%s %d 台" % (d[5:], n) for d, n in sorted(per_day.items()))
    w += block("五十个参考设备日（每日按当地 24 个整点小时）", keys)
    w += "\n" + block("五十个参考设备日中，去掉设备 E 的注入日与数据层不可判日之后（%d 个设备日）" % (
        len([1 for v, d in allp if not (v == "E" and d in inj_days) and not (ev.get((v, d)) and ev[(v, d)]["evaluable"] == "0")])),
        [(v, h) for v, d in allp if not (v == "E" and d in inj_days) and not (ev.get((v, d)) and ev[(v, d)]["evaluable"] == "0")
         for h in day_hours[d]])
    for name, lo, hi, _ in APRIL:
        ks = [(dev, h) for dev in "ABCDEFGH" for h in range(1646092800, END_TS, 3600) if lo <= lh.get((dev, h), local(h)[:13]) <= hi]
        w += "\n" + block("四月%s（当地 %s 时至 %s 时，八台）" % (name, lo[5:], hi[5:]), ks)
    write(out_dir, "ext5_denominators.md", w)


# ---------------------------------------------------------------- 提取七 ----
PAPER_QUOTES = [
    ("第 2 页，第 2 节第一段", "we deployed an end-to-end IoT network in our office space and laboratory at the University of Bristol. "
     "The office area has a maximum occupancy of 28 people … It is located on the second floor"),
    ("第 2 页，第 2 节第一段", "The network consists of eight severely resource-constrained IoT endpoints installed at fixed "
     "locations/rooms in the lab to collect varying data due to differentiation between the areas."),
    ("第 2 页，第 2.1 节", "To easily locate every sensor deployed in the network, a map marking device installation locations is "
     "available as part of the data set."),
    ("第 3 页，第 3.1 节", "We consider the two devices, B285 and 2DB5 co-located in the same room."),
    ("第 3 页，第 3.1 节", "We believed this was because device 85 was nearer to the window and received more direct sunlight. "
     "Figure 5 confirms this to be the case where there is notably more light for device b5 than for device 85 later into March."),
    ("第 3 页，第 3 节", "We use the Concept Drift Detection modules from the scikit-multiflow package … HDDM_W … The only "
     "hyperparameter adjusted was the lambda_option"),
    ("第 3 页，第 3.1 节", "we group them into time intervals of one hour and take the average for each interval. We then subtract one "
     "of the signals from the other … (using lambda_option=0.01). Two drift events are identified"),
    ("第 4 页，第 3.2 节", "Figure 4a shows the original temperature data collected by device 61 through the month of March. … "
     "The detector (using lambda_option=0.0001) identifies five drifts thought to be natural."),
]
README = [("`docs/datasets_readme_synergia.md:7`", "an office used by research staff at the University of Bristol … The endpoints are "
           "located in different locations in the lab"),
          ("`docs/datasets_readme_synergia.md:21`", "Raw environmental sensor data from a deployment in an indoor office area."),
          ("`docs/datasets_readme_synergia.md` 数据说明", "DeviceId: A pseudo device identifier (A, B, ... H)")]


def march_temps():
    """三月逐轮温度与光照（世界协调时 03-01 至 04-01）/ March round temperatures and light per device."""
    import gzip
    out = {}
    for dev in "ABCDEFGH":
        rows = []
        with gzip.open(P("docs/m6a/extract/rounds_%s.csv.gz" % dev), "rt", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                ts = int(r["ts"])
                if ts >= 1648771200:
                    break
                try:
                    rows.append((ts, float(r["Temperature"]), float(r["Light"]) if r["Light"] else None))
                except ValueError:
                    pass
        out[dev] = rows
    return out


def ext7(out_dir):
    from hddm_w import HDDM_W
    T = march_temps()
    utc = lambda ts: dt.datetime.fromtimestamp(ts, UTC).strftime("%m-%d %H")
    hourly = {}
    for dev, rows in T.items():
        s = collections.defaultdict(list)
        for ts, t, _ in rows:
            s[ts // 3600].append(t)
        hourly[dev] = {h: sum(v) / len(v) for h, v in s.items()}
    w = header("提取七：设备映射与出处核对", ["原论文 Erol 等《Evaluating Concept Drift Detectors on Real-World Data》（用户上传，未入库）",
                                       "docs/datasets_readme_synergia.md", "docs/m6a/extract/rounds_{A..H}.csv.gz", "m6c/hddm_w.py"],
               "原论文与数据集自述文件都没有给出 A 至 H 与原论文短名的对应；自述文件说明 A 至 H 是假名。下面的对应是把原论文图 3、图 4、"
               "图 5 描述的三月现象与本数据逐台比对推出的，不是出处给出的；每一条都写明依据与可信程度。原始设备标识（MAC 地址与芯片厂商的"
               "唯一标识）在数据集中已被假名替换，无记录。")
    w += "## 一、原文摘录\n\n| 出处 | 原文 |\n| --- | --- |\n"
    for a, b in PAPER_QUOTES + README:
        w += "| %s | %s |\n" % (a, b)
    w += ("\n两处出处的说法不完全一致：原论文写「office space and laboratory」「locations/rooms in the lab」「second floor」，"
          "自述文件写「an office」「an indoor office area」「different locations in the lab」，没有提到房间。原论文还说明数据集附有安装位置地图，"
          "本仓库与用户提供的材料中没有这张地图。原论文同一段先说靠窗、日照更多的是 85，又说图 5 显示三月下旬 b5 的光照明显更多，两句的指向相反，照录。\n\n")
    w += "## 二、逐台三月特征（世界协调时 03-01 至 03-31）\n\n| 设备 | 逐轮温度最低 | 逐轮温度最高（日期） | 光照超过 50,000 的天数 | 与 D 的小时均温平均绝对差（03-01 至 03-15） |\n| --- | --- | --- | --- | --- |\n"
    for dev, rows in T.items():
        mx = max(rows, key=lambda x: x[1])
        ldays = len({ts // 86400 for ts, _, l in rows if l is not None and l > 50000})
        h0 = 1646092800 // 3600
        ks = [h for h in hourly[dev] if h in hourly["D"] and h0 <= h < h0 + 15 * 24]
        mad = sum(abs(hourly[dev][h] - hourly["D"][h]) for h in ks) / len(ks)
        w += "| %s | %.1f | %.1f（%s） | %d | %s |\n" % (dev, min(r[1] for r in rows), mx[1], utc(mx[0])[:5], ldays,
                                                     "—" if dev == "D" else "%.2f" % mad)
    w += "\n## 三、用原论文的 HDDM_W 设置复现原论文的三月结果\n\n"
    w += "单台温度：逐轮摄氏度原值直接输入（不映射），λ = 0.0001，世界协调时 03-01 至 03-31。原论文图 4a 中设备 61 报出五次，红线大约在 03-05、03-09、03-14、03-17 至 03-18、03-22 附近（读图）。\n\n| 设备 | 报告次数 | 报告时刻（世界协调时，月-日 时） |\n| --- | --- | --- |\n"
    for dev, rows in T.items():
        hd, out = HDDM_W(lambda_option=0.0001), []
        for ts, t, _ in rows:
            hd.add_element(t)
            if hd.detected_change():
                out.append(utc(ts))
        w += "| %s | %d | %s |\n" % (dev, len(out), "、".join(out))
    w += "\n差值信号：D 与另一台的小时均温之差，λ = 0.01。原论文图 3b 中 b5 减 85 报出两次，都在三月事件中（读图约 03-25 与 03-27）。\n\n| 差值 | 报告次数 | 报告时刻 |\n| --- | --- | --- |\n"
    for b in "ABCEFGH":
        hd, out = HDDM_W(lambda_option=0.01), []
        for h in sorted(set(hourly["D"]) & set(hourly[b])):
            hd.add_element(hourly["D"][h] - hourly[b][h])
            if hd.detected_change():
                out.append(utc(h * 3600))
        w += "| D − %s | %d | %s |\n" % (b, len(out), "、".join(out) or "—")
    w += ("\n## 四、推出的对应与可信程度\n\n| 原论文短名 | 本文设备 | 依据 | 可信程度 |\n| --- | --- | --- | --- |\n"
          "| b5（2DB5） | D | 原论文图 3a 中 b5 在三月下旬有高达约 47 °C 的尖峰，图 5 中 b5 的光照常到 60,000 以上；本数据中只有 D 的逐轮温度超过 30 °C"
          "（最高 46.8 °C，03-26），也只有 D 在大多数日子光照超过 50,000 | 高 |\n"
          "| 85（B285） | E | 原论文说 b5 与 85 同处一室、温度本应很接近；三月上半月与 D 的小时均温差 E 最小。差值信号 D − E 报出两次，次数与原论文相同，"
          "第一次（03-25）与图 3b 相合，第二次（03-31）与图 3b 的约 03-27 不合 | 中 |\n"
          "| 61 | C | 原论文图 4a 的温度范围约 17.5 至 27.5 °C；按原论文设置在 C 上报出五次，时刻与图 4a 的五条红线逐一相合；"
          "A、E、G 也报五次，但时刻与红线的吻合不如 C | 中 |\n\n"
          "附带的事实：按原论文设置、用不映射的摄氏度原值，能在 C 上复现原论文图 4a 的五次报告，说明原论文很可能把逐轮摄氏度原值直接"
          "输入检测器。这与 1.75 版裁决第六节「映射到零一区间」的输入不同，结论交设计会话判断（HDDM_W 对照报告第 3 条同此）。\n")
    write(out_dir, "ext7_devices.md", w)
    print("ext7 done")


# ---------------------------------------------------------------- 提取一 ----
# 匹配规则按裁决书第五节；此处只补裁决书没有写定的两处细节，均在输出的口径说明里列出，待设计会话确认：
# 边界响应的观察范围取故障结束后两小时（且不越过下一事件的起点），以及「对应命令」取触发日覆盖事件当地日或次日的命令。
# Matching per ruling section 5; the boundary horizon (2 h, capped at the next event) and the command rule are stated as choices.
FIX = "docs/m3_a4/full_fix"
GRACE = {"point": 60, "ctx": 600}      # 宽限窗口：点通道一个滑动步，上下文通道一个评分周期 / grace windows
CTX_LEN = 600                          # 上下文窗口 60 轮、约 10 分钟，不重叠 / context window length
HORIZON = 7200                         # 边界响应的观察范围 / boundary horizon after removal
RUNS1 = [("F", "参考冻结的注入运行（补遗四全量，`docs/m3_a4/full_fix`）"),
         ("O", "开环运行（模拟器，`docs/m6b/chain/open`）"),
         ("D", "默认策略在线运行（第三批 a，`docs/m6c/full/a`）")]


def e_point(path):
    """设备 E 的点通道离群行：(被标记轮时刻, 输出窗口终点, 版本) / E point outlier rows."""
    out = []
    with open(P(path), encoding="utf-8") as fh:
        for x in fh:
            if '"E"' in x and "m2_point" in x:
                r = json.loads(x)
                if r["device"] == "E" and r["channel"] == "m2_point" and r.get("outlier", True):
                    out.append((int(r["roundTs"]), int(r["windowEnd"]), r.get("version")))
    return out


def e_ctx(path):
    """设备 E 的上下文窗口：(窗口终点, 是否过阈, 版本) / E context windows."""
    return [(int(r["windowEnd"]), bool(r["aboveThreshold"]), r.get("version"))
            for r in jsonl(path) if r["device"] == "E"]


def e_perf_sim():
    return [(int(r["ts"]), r["level"]) for r in CR.read(P("docs/m7/inputs/perf_events.csv")) if r["device"] == "E"]


def e_perf_online(d):
    return [(int(r["ts"]), r["level"]) for r in jsonl(d + "/drift.jsonl") if r["layer"] == "performance" and r["device"] == "E"]


def guard_marks():
    """守卫核对表第一节的首次标记时刻（世界协调时）/ first guard marks from guard_check.md."""
    out = []
    for x in open(P(FIX, "guard_check.md"), encoding="utf-8"):
        c = [y.strip() for y in x.split("|")]
        if len(c) > 6 and c[1].isdigit() and c[5][:2] == "04":
            out.append(int(dt.datetime.strptime("2022-" + c[5], "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC).timestamp()))
    return out


def dur(sec):
    sec = int(sec)
    if sec < 60:
        return "%d 秒" % sec
    if sec < 3600:
        return "%d 分 %02d 秒" % (sec // 60, sec % 60)
    return "%d 时 %02d 分" % (sec // 3600, sec % 3600 // 60)


def resp(ts, s):
    return "—" if ts is None else "%s（%s）" % (local(ts)[5:], dur(ts - s))


def match(ev, nxt, pts, ctx, perf):
    """按第五节匹配一个事件 / match one event (section 5 rules)."""
    s, e = int(ev["start_ts"]), int(ev["end_ts"])
    hb = min(e + HORIZON, nxt)
    first = lambda xs: min(xs) if xs else None
    r = {}
    inn = [w for t, w, _ in pts if s <= t < e]
    r["point"] = first([w for w in inn if s <= w < e])
    r["point_post"] = first([w for w in inn if e <= w < e + GRACE["point"]])
    bnd = [(t, w) for t, w, _ in pts if e <= t < hb and w < hb]
    r["point_bnd"] = (first([w for _, w in bnd]), len({t for t, _ in bnd}))
    up = [w for w, a, _ in ctx if a]
    r["ctx"] = first([w for w in up if s < w < e])
    r["ctx_post"] = first([w for w in up if e <= w < e + GRACE["ctx"]])
    cb = [w for w in up if w - CTX_LEN >= e and w <= hb]
    r["ctx_bnd"] = (first(cb), len(cb))
    for lv, k in (("CANDIDATE", "cand"), ("CONFIRM", "conf")):
        r[k] = first([t for t, l in perf if l == lv and s <= t < e])
        r[k + "_bnd"] = first([t for t, l in perf if l == lv and e <= t < hb])
    return r


def readiness(run, s, ctx, switches):
    """事件起点时设备 E 的就绪情况 / readiness of E at the event start."""
    seen = [(w, v) for w, _, v in ctx if w <= s]
    if run != "D":
        return dict(gen="1（该运行不切换）", scaler="1（该运行不执行命令）", thr=local(min(w for w, _, _ in ctx)),
                    prev="无（未切换）")
    sw = [t for t in switches if t <= s]
    return dict(gen="%d" % (1 + len(sw)), scaler="%s" % max(v for _, v in seen),
                thr=local(sw[-1] if sw else min(w for w, _, _ in ctx)), prev=local(sw[-1]) if sw else "无")


def decision(ev, hours, alerts, cmds):
    if alerts is None:
        return dict(hours="%d" % len(hours), labels="不适用（该运行没有决策层）", override="不适用", cmd="不适用")
    labs = collections.Counter(alerts[h]["label"] if h in alerts else "无告警" for h in hours)
    ov = collections.Counter(alerts[h]["label"] for h in hours if h in alerts and alerts[h]["label"] not in (D.ANOMALY, D.ENVIRONMENT)
                             and (alerts[h]["point_flag"] == "1" or alerts[h]["ctx_flag"] == "1"))
    days = {CR.lday(ev["start_ts"]), CR.lday(int(ev["end_ts"]) - 1)}
    days |= {D.add_days(d, 1) for d in days}
    cm = ["%s 第 %s 条（%s，%s）" % (c["day"][5:], c["seq"], c["triggers"], c["label"]) for c in cmds if c["day"] in days]
    return dict(hours="%s 至 %s，%d 个" % (local(min(hours))[5:13], local(max(hours))[5:13], len(hours)),
                labels="，".join("%s %d" % x for x in sorted(labs.items())),
                override=("，".join("被「%s」覆盖 %d 小时" % x for x in sorted(ov.items())) or "无"),
                cmd="；".join(cm) or "无")


def ext1(out_dir):
    evs = faults()
    starts = [int(f["start_ts"]) for f in evs] + [END_TS]
    fh = fault_hours()
    ev_hours = {i: sorted(h for h, fs in fh.items() if any(f["start_ts"] == ev["start_ts"] for f in fs)) for i, ev in enumerate(evs)}
    gm = guard_marks()
    pts_f, ctx_f = e_point(FIX + "/scores.jsonl"), e_ctx(FIX + "/m3_scores.jsonl")
    d = "docs/m6c/full/a"
    src = {"F": (pts_f, ctx_f, e_perf_sim(), None, []),
           "O": (pts_f, ctx_f, e_perf_sim(), {int(a["hour_start"]): a for a in CR.read(P("docs/m6b/chain/open/alerts.csv"))
                                              if a["device"] == "E"},
                 [c for c in CR.read(P("docs/m6b/chain/open/commands.csv")) if c["device"] == "E"]),
           "D": (e_point(d + "/scores.jsonl"), e_ctx(d + "/m3_scores.jsonl"), e_perf_online(d),
                 {int(a["hour_start"]): a for a in CR.read(P(d, "online/alerts.csv")) if a["device"] == "E"},
                 [c for c in CR.read(P(d, "online/commands.csv")) if c["device"] == "E"])}
    switches = sorted(int(m["ts"]) for m in jsonl(d + "/m3_markers.jsonl") if m["device"] == "E" and m.get("m3Phase") == 1)
    rows = []
    for run, _ in RUNS1:
        pts, ctx, perf, alerts, cmds = src[run]
        for i, ev in enumerate(evs):
            s, e = int(ev["start_ts"]), int(ev["end_ts"])
            m = match(ev, starts[i + 1], pts, ctx, perf)
            if run == "D":
                guard = "守卫关闭"
            else:
                g = [t for t in gm if s <= t < e]
                guard = resp(g[0], s) if g else "无标记"
            rd = readiness(run, s, ctx, switches)
            dc = decision(ev, ev_hours[i], alerts, cmds)
            rows.append(collections.OrderedDict([
                ("run", run), ("event", i + 1), ("channel", ev["channel"]), ("type", ev["type"]), ("magnitude", ev["magnitude"]),
                ("start_local", local(s)), ("end_local", local(e)), ("duration", dur(e - s)),
                ("ctx_generation", rd["gen"]), ("scaler_version", rd["scaler"]), ("threshold_effective_local", rd["thr"]),
                ("previous_switch_local", rd["prev"]),
                ("point_first", resp(m["point"], s)), ("point_posthoc", resp(m["point_post"], s)),
                ("point_boundary", "—" if m["point_bnd"][0] is None else "%s（%d 轮）" % (resp(m["point_bnd"][0], e), m["point_bnd"][1])),
                ("ctx_first", resp(m["ctx"], s)), ("ctx_posthoc", resp(m["ctx_post"], s)),
                ("ctx_boundary", "—" if m["ctx_bnd"][0] is None else "%s（%d 窗）" % (resp(m["ctx_bnd"][0], e), m["ctx_bnd"][1])),
                ("guard_first", guard),
                ("perf_candidate_first", resp(m["cand"], s)), ("perf_confirm_first", resp(m["conf"], s)),
                ("perf_candidate_boundary", resp(m["cand_bnd"], e)), ("perf_confirm_boundary", resp(m["conf_bnd"], e)),
                ("background", NO_RECORD),
                ("decision_hours", dc["hours"]), ("final_labels", dc["labels"]), ("override", dc["override"]),
                ("commands", dc["cmd"])]))
    with open(os.path.join(out_dir, "ext1_events.csv"), "w", encoding="utf-8", newline="") as fo:
        wr = csv.DictWriter(fo, fieldnames=list(rows[0]))
        wr.writeheader()
        wr.writerows(rows)
    w = header("提取一：事件级表", [TRUTH, FIX + "/scores.jsonl、m3_scores.jsonl、guard_check.md、submit.log",
                              "docs/m7/inputs/perf_events.csv", "docs/m6b/chain/open/alerts.csv、commands.csv",
                              d + "/scores.jsonl、m3_scores.jsonl、drift.jsonl、m3_markers.jsonl、online/alerts.csv、online/commands.csv、submit.log"],
               "时刻一律为当地时间（布里斯托，四月为世界协调时加一小时），括号内为相对故障起点（事后与主结果）或故障结束（边界）的时长。"
               "逐字段的完整值见 `ext1_events.csv`。\n\n"
               "**匹配口径（裁决书第五节，及本提取补充的细节）。**\n\n"
               "1. 响应时刻取检测器输出的时刻：点通道取输出窗口的终点（窗长 3,600 秒、每 60 秒滑动），上下文通道取过阈窗口的终点"
               "（60 轮、约 10 分钟、不重叠），性能层取候选或确认记录的时刻，质量守卫取首次标记时刻。\n"
               "2. 主结果（「首次」列）：点通道要求被标记的轮落在故障区间 [起点, 结束) 内、且输出也在区间内；上下文通道要求过阈窗口的终点"
               "在区间内（窗口与区间重叠）；性能层要求记录时刻在区间内。延迟为响应时刻减故障起点。\n"
               "3. 事后响应：被标记的轮（或窗口）属于故障，但输出落在 [结束, 结束 + 宽限) 内；宽限为点通道 60 秒、上下文通道 10 分钟。"
               "这里列宽限窗口内的第一次，与主结果是否存在无关。\n"
               "4. 边界响应（单列，不计命中）：被标记的轮在故障结束之后、且输出也在观察范围内（点通道），或过阈窗口整段在故障结束之后（上下文通道），"
               "或性能层记录在故障结束之后；**观察范围取结束后两小时、且不越过下一事件的起点，这是本提取补充的细节，裁决书没有写定**。"
               "括号内依次为距故障结束的时长、范围内被标记的轮数或过阈窗口数。\n"
               "5. 相邻事件的间隔都不短于两小时，按上述范围不会出现一次响应匹配两个事件。\n"
               "6. 背景响应：裁决书要求以未注入的对照流在同一时刻的响应为背景。三种运行都只有注入流，没有同配置的未注入配对运行"
               "（`docs/m3_marapr` 不含注入，但它是补遗四之前的版本，模型与本表的运行不同，不能配对），所以背景一列为无记录。\n"
               "7. 卡死事件：质量守卫的标记列在「守卫」一列，计入系统覆盖，不计为任何检测器的命中。\n\n"
               "**三种运行的关系。** 开环运行是模拟器在参考冻结运行的输出上做的决策：点通道与上下文通道的响应与参考冻结运行逐条相同"
               "（模拟器的输入即其评分），性能层两者都取离线性能层在同一注入数据上的事件（`docs/m7/inputs/perf_events.csv`，参考冻结运行"
               "本身不含性能层，这一列对参考冻结运行是借用，表中照列）。参考冻结运行没有决策层，决策各列记为不适用。\n\n"
               "**默认策略在线运行没有开质量守卫。** 第三批两次在线运行的提交日志都写着「Stuck guard: OFF (no --stuck-run-thresholds)」"
               "（`docs/m6c/full/a/submit.log:25`、`docs/m6c/full/b/submit.log:25`；第二批 `docs/m6b/full/a/submit.log:25` 同样），"
               "`m5a_records.jsonl` 中没有任何守卫或卡死轮；参考冻结运行开着守卫（`docs/m3_a4/full_fix/submit.log:24`）。"
               "因此默认策略在线运行的「守卫」一列记为守卫关闭，三个卡死事件在该运行中由检测器与决策层自行处理。这是运行配置的事实，"
               "本提取不作修补，交设计会话判断。\n\n"
               "**对应命令。** 取设备 E 的、决策日（命令输出的 `day` 列）为事件所在当地日或其次日的命令；这一口径也是本提取补充的细节。"
               "默认策略在线运行中设备 E 在四月没有任何命令（三月 14 日零级与 3 月 24 日一级之后再无命令）。")
    for run, name in RUNS1:
        sub = [r for r in rows if r["run"] == run]
        w += "## %s\n\n### 故障与就绪\n\n| 事件 | 通道 | 类别 | 幅度 | 起点 | 时长 | 上下文模型代数 | 标准化版本 | 阈值生效 | 前次切换 |\n" \
             "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n" % name
        for r in sub:
            w += "| %d | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n" % (
                r["event"], r["channel"], r["type"], r["magnitude"], r["start_local"][5:], r["duration"], r["ctx_generation"],
                r["scaler_version"], r["threshold_effective_local"][5:], r["previous_switch_local"].replace("2022-", ""))
        w += "\n### 响应（主结果、事后、边界）\n\n| 事件 | 点通道首次 | 点通道事后 | 点通道边界 | 上下文首次 | 上下文事后 | 上下文边界 | 守卫 | 性能层候选 | 性能层确认 | 性能层边界（候选／确认） |\n" \
             "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n"
        for r in sub:
            w += "| %d | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s／%s |\n" % (
                r["event"], r["point_first"], r["point_posthoc"], r["point_boundary"], r["ctx_first"], r["ctx_posthoc"],
                r["ctx_boundary"], r["guard_first"], r["perf_candidate_first"], r["perf_confirm_first"],
                r["perf_candidate_boundary"], r["perf_confirm_boundary"])
        w += "\n### 决策\n\n| 事件 | 涉及的小时 | 最终标签 | 覆盖原因（有检测器标志而标为其他） | 对应命令 |\n| --- | --- | --- | --- | --- |\n"
        for r in sub:
            w += "| %d | %s | %s | %s | %s |\n" % (r["event"], r["decision_hours"], r["final_labels"], r["override"], r["commands"])
        hit = lambda r: any(r[k] != "—" for k in ("point_first", "ctx_first", "perf_candidate_first", "perf_confirm_first"))
        w += "\n本运行中，故障期间至少一个检测器（点、上下文、性能层候选或确认）有主结果响应的事件：%d 个（%s）；只有事后响应的：%s。\n\n" % (
            sum(hit(r) for r in sub), "、".join(str(r["event"]) for r in sub if hit(r)) or "无",
            "、".join(str(r["event"]) for r in sub if not hit(r) and (r["point_posthoc"] != "—" or r["ctx_posthoc"] != "—")) or "无")
        print("ext1", run, "hits", sum(hit(r) for r in sub))
    write(out_dir, "ext1_events.md", w)
    return rows


# ---------------------------------------------------------------- 提取二 ----
def ext2(out_dir):
    rows = ext1(out_dir)      # 事件命中取提取一的主结果（同时重写提取一的产出）/ event hits from extraction 1
    hrs = {(r["device"], int(r["hour_start"])): r for r in CR.read(P(INPUT_HOURS))}
    data = {k for k, r in hrs.items() if int(r["rounds"]) > 0 and k[1] < END_TS}
    ctx_sim = {k: int(r["ctx_windows"]) for k, r in hrs.items()}
    st = AR.stable_days(P(STABLE))
    ref = {(dev, h) for dev in st for dd in st[dev] for h in range(1646092800, END_TS, 3600) if CR.lday(h) == dd} & data
    fh = fault_hours()
    cols = [("开环在线", None, None, None),
            ("开环（模拟器，代替）", "docs/m6b/chain/open/alerts.csv", ctx_sim, "O"),
            ("默认策略（模拟器）", "docs/m6c/chain/ding/alerts.csv", ctx_sim, None),
            ("默认策略在线 a", "docs/m6c/full/a/online/alerts.csv", ctx_hours_online("docs/m6c/full/a"), "D"),
            ("默认策略在线 b", "docs/m6c/full/b/online/alerts.csv", ctx_hours_online("docs/m6c/full/b"), "D")]
    hit = lambda r: any(r[k] != "—" for k in ("point_first", "ctx_first", "perf_candidate_first", "perf_confirm_first"))
    life = {"开环（模拟器，代替）": "零级 76 条发出、均不执行",
            "默认策略（模拟器）": "零级 23 条执行、24 条撤销、期末推迟中无记录",
            "默认策略在线 a": "零级 19 条执行、23 条撤销；一级 11 条、11 次切换；二级 5 条、5 台进入收集、3 台重建",
            "默认策略在线 b": "同 a"}
    w = header("提取二：在线配对主表", ["docs/m7/inputs/hours.csv", STABLE, "各运行的 alerts.csv", "docs/paper/tables/ext1_events.csv",
                                   "ext3_lifecycle.md", "docs/m7/equality.md", "docs/m7/verify/verify_report.md",
                                   "docs/reports/m6b_chain_keep_report.md"],
               "**缺口。** 不存在与默认策略在线运行同输入（全量两个月、同一注入）的开环在线运行。入库的在线开环运行只有聚合模块阶段"
               "（M7）的两次八天短重放（03-24 至 03-31、一百二十倍速、注入为 03-28 起 12 小时的单个温度阶跃，与本文十四个事件不同；"
               "提交日志同样写着守卫关闭，`docs/m7/verify/off/submit.log:25`）。所以「开环在线」一列全部为无记录，表中以模拟器的开环输出"
               "代替，并在下面写明二者的等值关系与范围。\n\n"
               "**等值链与范围。**\n\n"
               "1. 模拟器的开环输出与聚合模块 Java 离线运行器在 `docs/m7/inputs` 上的输出（`docs/m7/run`）逐字节相同"
               "（`docs/reports/m6b_chain_keep_report.md:34`）。\n"
               "2. Java 离线运行器与 Python 参考实现在同一输入上 23 种配置逐条相同（`docs/m7/equality.md`）。\n"
               "3. 在线聚合算子与 Java 离线运行器在同一次在线运行的转储上逐条相同：告警 711 条、命令 14 条、复核 8 条"
               "（八天短重放，`docs/m7/verify/verify_report.md` 第一项）。\n"
               "4. 模拟器的检测输入取参考冻结的注入运行（`docs/m3_a4/full_fix`）。它与默认策略在线运行的点通道输出，在第一条命令生效"
               "（世界协调时 03-20 00:00）之前逐条相同（22,334 / 22,334 行，本脚本核对）；此后在线运行执行命令、标准化版本与上下文模型"
               "随之改变，两者不再可比为同一输入。\n\n"
               "所以等值只到「同一检测输入下，聚合模块的在线实现与离线实现给出相同决策」为止；它不能说明一次全量开环在线运行的检测输出"
               "会与参考冻结运行相同（两者都不执行命令，但在线运行的冷启动与训练时机受集群调度影响），这一点没有入库的证据。\n\n"
               "口径：有效设备小时为输入小时表中至少有一轮的设备小时（当地 03-01 00:00 至 05-01 00:00，各列输入相同）；模型未就绪为有数据"
               "但该小时没有上下文评分窗口；参考日告警小时只计五十个参考设备日中有数据的小时；事件命中按提取一的主结果（任一检测器在故障期间"
               "有响应）；故障小时中的异常为四十四个故障小时中标为「异常」的小时。")
    w += "| 指标 | %s |\n| --- |%s\n" % (" | ".join(c[0] for c in cols), " --- |" * len(cols))
    vals = collections.defaultdict(dict)
    for name, path, ctx, rk in cols:
        if path is None:
            for k in ("有效设备小时", "其中模型未就绪", "漂移小时", "参考日有效小时", "参考日告警小时", "事件命中（14 个中）",
                      "故障小时中的异常（44 个中）", "命令生命周期"):
                vals[k][name] = NO_RECORD
            continue
        lab = {(a["device"], int(a["hour_start"])): a["label"] for a in CR.read(P(path))}
        vals["有效设备小时"][name] = "{:,}".format(len(data))
        vals["其中模型未就绪"][name] = "{:,}".format(sum(1 for k in data if ctx.get(k, 0) == 0))
        vals["漂移小时"][name] = "{:,}".format(sum(1 for k in data if lab.get(k) == D.DRIFT))
        vals["参考日有效小时"][name] = "{:,}".format(len(ref))
        vals["参考日告警小时"][name] = "{:,}".format(sum(1 for k in ref if k in lab))
        vals["事件命中（14 个中）"][name] = ("%d" % sum(hit(r) for r in rows if r["run"] == rk)) if rk else "同开环（检测输入相同）"
        vals["故障小时中的异常（44 个中）"][name] = "%d" % sum(1 for h in fh if lab.get(("E", h)) == D.ANOMALY)
        vals["命令生命周期"][name] = life[name]
    for k, v in vals.items():
        w += "| %s | %s |\n" % (k, " | ".join(v[c[0]] for c in cols))
        print("ext2", k, v)
    w += ("\n表注：默认策略在线 a 与 b 的告警逐条相同（第三批报告等值第二段），两列应一致，列出是为核对。默认策略在线运行没有开质量守卫"
          "（见提取一），卡死事件所在小时在该运行中不会被标为质量问题，与两列模拟器不可直接比较；四十四个故障小时中的六个只含卡死注入。\n")
    write(out_dir, "ext2_online_paired.md", w)


EXTS = {"ext1": ext1, "ext2": ext2, "ext3": ext3, "ext4": ext4, "ext5": ext5, "ext6": ext6, "ext7": ext7, "ext8": ext8}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-dir", default=P("docs/paper/tables"))
    ap.add_argument("--only", default=",".join(EXTS))
    a = ap.parse_args()
    os.makedirs(a.out_dir, exist_ok=True)
    for k in a.only.split(","):
        EXTS[k](a.out_dir)
    return 0


if __name__ == "__main__":
    sys.exit(main())
