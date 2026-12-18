# 论文术语对照表：项目内部用语到论文英文用语
# Terminology for the Paper: Project-Internal Terms and Their English Equivalents

> 制定：开发设计会话（2026 年 12 月 10 日，开发设计日志 1.64 版）；用户 12 月 10 日的三点决定（三级适应按动作命名、两种配置首次出现给定义、fleet 指设备集合）。
> 用途：论文全文（含图表）统一用右栏的英文；每个术语在"首次出现"一列指定的章节给定义句，此后不再解释。代码开发 agent 核对初稿数字时一并核对用词。左栏是开发文档里的中文或内部英文，只用于对照，不进论文。

## 第一节：原则

1. 项目内部的代名词不直接进论文。凡是读者无法从字面推出含义的词（标定周、宽度、轮、零级、数据层、批次），都换成描述性的标准用语，首次出现时给完整定义，再给简称。
2. 一个词只有一个含义。window 只用于 Flink 的算子窗口与自编码器的输入窗口；cluster 只用于 Flink 集群；fleet 只用于八台设备的集合；period 用于时间区间；level 只在图表缩写中出现。
3. 决策函数的归因标签是专名，正文中用引号标出（"site condition"），并在架构一节的表里集中定义。
4. 一句一个主张；数字进入句子的语法结构；括号只放引用、单位与缩写；不用破折号代替从句；不用分号串联多件事。
5. 系统的描述用一般现在时，做过的运行与测得的结果用一般过去时；限定语（to our knowledge、under this configuration）保留，加强语（we stress、clearly）删去。

## 第二节：对照表

| 内部用语 | 论文英文（简称） | 定义句（首次出现时的写法） | 首次出现 |
|---|---|---|---|
| 标定周（三月一日至八日） | the reference period | The first seven days of the replay, 1–8 March, serve as the reference period: the robust scaler of each device and the reference histograms of the distribution monitor are estimated on it and then frozen. | 6.1 |
| 训练段（三月八日至十七日） | the training period of the context detector | The context detector of each device is trained on 8–17 March, the training period. | 6.1 |
| 阈值标定段（三月十七日至二十四日） | the threshold-calibration period | Its alarm threshold is calibrated on 17–24 March, the threshold-calibration period. | 6.1 |
| 宽度（P90 减 P10） | the interdecile range (IDR) | Throughout, the width of a channel is its interdecile range, the difference between the 90th and the 10th percentile over the stated period; magnitudes are expressed in multiples of it. | 6.1 |
| 轮 | a sampling round (round) | A sampling round is the set of readings of one device that share a timestamp; the replay contains 4,005,039 rounds. | 6.1 |
| 八台设备、全场、机队 | the fleet of eight devices; fleet-wide | The dataset was collected by a fleet of eight devices; a change is fleet-wide when it appears on all or most devices in the same hour. | 6.1 |
| 集群（三节点） | the Flink cluster; the cluster | The pipeline runs on a three-node Apache Flink cluster. | 6.1 |
| 点通道 / pMCOD | the point-anomaly detector (point detector) | The point detector is a distance-based outlier detector over a one-hour sliding window. | 4 / 6.1 |
| 上下文通道 / LSTM-AE | the contextual-anomaly detector (context detector) | The context detector is an LSTM autoencoder whose reconstruction error over the last 60 rounds is compared with a calibrated threshold. | 4 / 6.1 |
| 数据层（M5a） | the distribution-level drift monitor (distribution monitor) | The distribution monitor compares the daily distribution of each channel with the frozen reference by a two-sample test. | 4 / 6.3 |
| 性能层（M5b，OPTWIN） | the detector-performance drift monitor (performance monitor) | The performance monitor applies an optimal-window drift detector to the error stream of the context detector. | 4 / 6.3 |
| 聚合模块 / 决策函数（M7） | the decision function | The decision function aggregates the four signals of all devices every hour, assigns one of six labels, and issues adaptation commands at day boundaries. | 4 |
| 六类归因 | the six label classes: "quality problem", "distribution switch", "drift", "site condition", "transient event", "anomaly"; the transient class has a local form ("transient event": a detection flag in the hour without a deviation persisting across a day boundary, pending the day-boundary review) and a fleet-wide form ("fleet-wide transient": the same on most devices in the same hour; the development documents call this 环境事件 / environmental event, a name not used in the paper because it asserts a cause) | Defined in a table in Section 4; in the text always in quotation marks. | 4 |
| 零级 / 一级 / 二级 | re-scaling / retraining / rebuilding (the three adaptation actions); in figures and tables L0 / L1 / L2 | Adaptation takes one of three actions of increasing cost: re-scaling re-estimates the scaler of a device, retraining trains a new context model on recent data, and rebuilding restarts the context detector from a fresh collection period. | 4 |
| 命令 | an adaptation command (command) | — | 4 |
| 零级重估窗口 | the re-estimation period | The data span on which a re-scaling command re-estimates the scaler. | 6.1 |
| 第二批配置（生效前七天） | the trailing-period configuration（表头与正文一律写全，不省略 configuration；12 月 16 日起只在 6.5 作为替代方案出现，不进主线） | In the trailing-period configuration the re-estimation period is the seven days preceding the moment the command takes effect. | 6.1 |
| 第三批配置（锚定触发通道、最短七天、推迟、撤销） | the anchored-period configuration (the final default)（表头与正文一律写全；主线中直接称 the closed loop，只在需要与替代方案区分时用全名） | In the anchored-period configuration the re-estimation period starts on the day the triggering channel entered deviation and must be at least seven days long; the command is deferred until it is, and cancelled if the deviation recovers before it takes effect. | 6.1 |
| 开环 | open loop; the open-loop run | In the open-loop run commands are issued but not executed, so no component adapts. | 6.1 |
| 闭环 | closed loop; the closed-loop run | In a closed-loop run commands are executed and their effect feeds back into the inputs. | 6.1 |
| 链式离线实验 | the offline closed-loop simulator | The offline closed-loop simulator replays recorded detector outputs through the decision function and a per-device model of the scaler, executing re-scaling commands and recomputing the distribution statistics day by day. | 6.1 |
| 全量重放 | the online run; the full replay | The online run is the complete Flink job with the command path enabled, replaying the two months at 150× real time. | 6.1 |
| 等值 / 逐位相同 | bit-for-bit identical (on event-time outputs) | — | 6.1 |
| 八条断言 | the eight replay-integrity assertions | — | 6.1 |
| 限速 / 保活 | throttling on event-time skew; keep-alive records | — | 6.1 |
| 注入段 | injected fault segments (injections) | Fourteen fault segments were injected into device E. | 6.1 |
| 尖峰 / 阶跃 / 爬坡 / 卡死 | spike / step / ramp / stuck-at | — | 6.1 |
| 数据事实（DF-n） | a registered data fact (DF-n) | Each fact is numbered in the project's register (Appendix). | 6.2 |
| 片段矩阵 / 标注段 | the annotated-segment matrix | Registered facts are used as annotated segments, with the expected behaviour written before each run. | 6.2 |
| 平稳日（五十个设备日） | the reference device-days | Fifty device-days selected from the channel profiles alone (rule in 6.2). | 6.2 |
| 三月事件 | the March fleet-wide event (22–27 March) | — | 6.2 |
| 气体抬高 | the sustained rise of the gas level from 14 March | — | 6.2 |
| 四月五个共模时段 | the five fleet-wide gas episodes of April | — | 6.2 |
| 现场条件 | "site condition" (label) | — | 4 |
| 质量问题 / 守卫 | "quality problem" (label); the quality guard of the ingest stage | — | 4 |
| 丙型实例 | a reversal pair (two consecutive re-scaling commands on one channel with opposite offsets) | — | 6.4 |
| 推迟 / 撤销 | deferral; cancellation | — | 6.1 |
| 影子评分 | shadow score (diagnostic only) | In the online runs each context model also scored, with no effect on the system, the stream as it would have been after the re-scaling; this diagnostic value is the shadow score. | 6.5 |
| 冷启动 | cold start (of the context detector: a collection period before the first model) | — | 6.5 |
| 偏离日 | a deviation day (a device-day on which the distribution monitor reports the channel as deviating) | — | 6.3 |
| 变化点 / 进入偏离之日 | the entry day of a deviation episode | — | 6.4 |
| 水位线保持 | the watermark hold (during training) | — | 6.5 |
| 检查点 | checkpoint (Flink) | — | 6.5 |
| 当地时间 | local time (Europe/London; UTC until the transition to British Summer Time on 27 March 2022, UTC+1 thereafter) | — | 6.1 |
| 不迎合 | the no-fitting rule | Disagreements between results and written expectations that trace to recorded site conditions are registered as data facts, not removed by tuning. | 5 |

## 第三节：不进论文的词

批次（batch 1/2/3）、裁决、收口、交接文档、开发设计日志、甲乙丙丁档、M1 到 M7 的模块编号（架构图可用 M1–M7 作标注，正文用名称）、"链式"、"全量"、"影子驱动"、"升级格"。

## 第四节：12 月 18 日大修后的更正（优先于上文）

- 两种闭环配置改称 **the anchored-period policy**（默认）与 **the trailing-period policy**（对照），不再称 configuration；首次出现处（第三章）完整定义取窗、等待、撤销三项差异。
- 实验章节是第五章；小节标题为 Experimental setup / Dataset characteristics and evaluation scenarios / Component-level detection performance / Effectiveness of closed-loop adaptation / Ablation studies and design trade-offs / Computational overhead and streaming performance。
- 三个统计层次分开用词：fault event（事件）、fault-containing device-hour（故障小时）、adaptation command（命令）；命令的生命周期用 proposed / deferred / cancelled / executed / completed。
- 两个平台分开用词：online（完整 Flink 作业）与 simulated / in the offline simulation（离线模拟器）；每张表注明平台。
- drift label（标签）、confirmed drift（性能层确认）、deviation（数据层偏离）不混用；成因不写成确定事实（例如 consistent with exposure to direct light）。
- 不用修辞性标题与总括句；不写 reproduced / replicated，除非完成了真实复核。
- 全稿统一拼写 re-scaling。
