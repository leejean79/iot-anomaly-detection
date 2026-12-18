#!/usr/bin/env python3
# ============================================================================
# m6c/hddm_w_compare.py
# HDDM_W 在设备 E 温度流上对注入事件的同协议对照（大修裁决 ruling_paper_major_revision_zh.md 第六节；匹配规则按第五节）。
# 检测器为 Erol 等人所用的 scikit-multiflow 0.5.3 HDDM_W（m6c/hddm_w.py 原样移植），只设 lambda_option = 0.0001，
# 其余取默认值；从 03-01 起运行，检出后按其自身规则重置。输入两种：逐轮温度、逐小时均值，都按参照期 [03-01, 03-08)
# 的最小值与最大值线性映射到 [0, 1] 并截断。注入流用 eda/m5a_extract.py 的 apply_injections 生成，未注入流为原始读数。
# Same-protocol comparison of HDDM_W on device E's temperature stream against the injected events.
#
# ---------------------------- 脚本交付五要素 -------------------------------
# 1. 执行环境 / Environment: 开发机或本地 Mac，仓库根目录，python3.9+，numpy、pandas；不需要集群。
# 2. 调用命令 / Invocation:
#      python3 m6c/hddm_w_compare.py
#    可选：--rounds docs/m6a/extract/rounds_E.csv.gz、--inject docs/m3_a4/full_fix/inject-truth.csv、--out-dir docs/paper/tables
#          --lambda 0.0001（原论文单设备温度的设置，不要改）、--grace-round 60、--grace-hour 3600
# 3. 前置条件 / Preconditions: 轮表 docs/m6a/extract/rounds_E.csv.gz 与注入真值文件已入库。
# 4. 期望产出 / Expected output: out-dir 下 hddmw_events.csv（12 个温度事件 × 2 种输入）、hddmw_drifts.csv（两条流 × 2 种
#    输入的全部漂移报告时刻，含当地时间；另有不映射的摄氏度逐轮输入一行 round_raw_reference，只作参考、不进事件表）；终端打印每条流的报告总数与注入改写的读数数。报告 hddmw_report.md 由人工撰写。
# 5. 失败兜底 / Failure fallback: 注入改写的读数数与事件区间内的轮数不符时退出码 1（说明注入移植或轮表与预期不同）。
# ============================================================================
import argparse
import csv
import datetime as dt
import os
import sys
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "eda"))
from hddm_w import HDDM_W  # noqa: E402
from m5a_extract import CHANNELS, apply_injections, read_injections  # noqa: E402

LONDON = ZoneInfo("Europe/London")
UTC = dt.timezone.utc
T0 = int(dt.datetime(2022, 3, 1, tzinfo=LONDON).timestamp())      # 运行起点（当地 03-01 00:00）/ start of run
REF_END = int(dt.datetime(2022, 3, 8, tzinfo=LONDON).timestamp())  # 参照期 [03-01, 03-08) / reference period
T1 = int(dt.datetime(2022, 5, 1, tzinfo=LONDON).timestamp())      # 两个月的终点（当地 05-01 00:00）/ end of the two months
TEMP = CHANNELS.index("Temperature")


def local(ts):
    return dt.datetime.fromtimestamp(ts, LONDON).strftime("%Y-%m-%d %H:%M:%S")


def run_detector(ts, x, lam):
    """逐条输入，返回 detected_change() 为真的时刻 / timestamps at which detected_change() is True."""
    det = HDDM_W(lambda_option=lam)
    out = []
    for t, v in zip(ts, x):
        det.add_element(float(v))
        if det.detected_change():
            out.append(int(t))
    return out


def hourly(ts, x):
    """按世界协调时整点分桶求均值，时刻记为该小时的结束 / hourly means stamped at the hour end.
    英国当地时间与世界协调时只差整小时，所以整点桶与当地整点一致。"""
    h = ts // 3600 * 3600
    df = pd.DataFrame({"h": h, "x": x}).groupby("h", sort=True)["x"].mean()
    return df.index.to_numpy(dtype="int64") + 3600, df.to_numpy()


def first_in(drifts, lo, hi):
    return next((d for d in drifts if lo <= d < hi), None)


def count_in(drifts, lo, hi):
    return sum(1 for d in drifts if lo <= d < hi)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rounds", default="docs/m6a/extract/rounds_E.csv.gz")
    ap.add_argument("--inject", default="docs/m3_a4/full_fix/inject-truth.csv")
    ap.add_argument("--out-dir", default="docs/paper/tables")
    ap.add_argument("--lambda", dest="lam", type=float, default=0.0001)
    ap.add_argument("--grace-round", type=int, default=60)
    ap.add_argument("--grace-hour", type=int, default=3600)
    a = ap.parse_args()

    df = pd.read_csv(a.rounds, float_precision="round_trip")
    df = df[(df["ts"] >= T0) & (df["ts"] < T1)]
    ts = df["ts"].to_numpy(dtype="int64")
    raw = df[CHANNELS].to_numpy(dtype=float)
    specs = [s for s in read_injections(a.inject) if s["device"] == "E"]
    inj = apply_injections(ts, raw, specs)

    # 自检：注入改写的温度读数数应等于各温度事件区间内有温度读数的轮数（卡死首轮不变，另计）
    # self-check: changed temperature readings equal the rounds inside each temperature event (stuck keeps its first value)
    temp_specs = [s for s in specs if s["ch"] == TEMP]
    expect = 0
    for s in temp_specs:
        sel = (ts >= s["start"]) & (ts < s["end"]) & ~np.isnan(raw[:, TEMP])
        if s["type"] == "stuck":
            expect += int(np.sum(raw[sel, TEMP] != raw[sel, TEMP][0]))
        else:
            expect += int(sel.sum())
    changed = int(np.sum((inj[:, TEMP] != raw[:, TEMP]) & ~np.isnan(raw[:, TEMP])))
    if changed != expect:
        print("ERROR: 注入改写的温度读数 %d 个，预期 %d 个" % (changed, expect), file=sys.stderr)
        return 1

    ok = ~np.isnan(raw[:, TEMP])
    ref = ok & (ts < REF_END)
    lo, hi = float(np.min(raw[ref, TEMP])), float(np.max(raw[ref, TEMP]))

    def mapped(v):
        return np.clip((v - lo) / (hi - lo), 0.0, 1.0)

    streams = {"injected": inj[ok, TEMP], "clean": raw[ok, TEMP]}
    t_ok = ts[ok]
    drifts = {}
    for name, v in streams.items():
        drifts[(name, "round")] = run_detector(t_ok, mapped(v), a.lam)
        ht, hv = hourly(t_ok, v)
        drifts[(name, "hour")] = run_detector(ht, mapped(hv), a.lam)
        # 参考行（不进事件表）：不映射、直接输入摄氏度读数，原论文没有说明输入是否映射，这一行只供设计会话判断输入变换的影响
        # reference only (not in the event table): raw degrees Celsius, since the paper does not state its input transform
        drifts[(name, "round_raw_reference")] = run_detector(t_ok, v, a.lam)

    os.makedirs(a.out_dir, exist_ok=True)
    with open(os.path.join(a.out_dir, "hddmw_drifts.csv"), "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["stream", "input", "ts_utc", "local_time"])
        for (name, var), ds in sorted(drifts.items()):
            for d in ds:
                w.writerow([name, var, d, local(d)])

    rows = []
    for i, s in enumerate(temp_specs, 1):
        for var, grace in (("round", a.grace_round), ("hour", a.grace_hour)):
            di, dc = drifts[("injected", var)], drifts[("clean", var)]
            hit = first_in(di, s["start"], s["end"])
            post = first_in(di, s["end"], s["end"] + grace)
            bg = count_in(dc, s["start"], s["end"] + grace)
            rows.append(dict(
                event=i, type=s["type"], magnitude=s["mag"], start_local=local(s["start"]),
                duration_s=s["end"] - s["start"], input=var,
                hit=int(hit is not None), first_detection_local="" if hit is None else local(hit),
                delay_s="" if hit is None else hit - s["start"],
                n_in_event=count_in(di, s["start"], s["end"]),
                grace_s=grace, after_end_first_local="" if post is None else local(post),
                after_end_offset_s="" if post is None else post - s["end"],
                background_clean=bg))
    with open(os.path.join(a.out_dir, "hddmw_events.csv"), "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)

    print("参照期温度范围 [%.3f, %.3f]；注入改写温度读数 %d 个；逐轮输入 %d 轮" % (lo, hi, changed, int(ok.sum())))
    for (name, var), ds in sorted(drifts.items()):
        print("%-8s %-5s 报告 %d 次" % (name, var, len(ds)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
