# 提取七：设备映射与出处核对

由 `m6c/paper_tables.py` 生成，不要手改。

**输入清单。** `原论文 Erol 等《Evaluating Concept Drift Detectors on Real-World Data》（用户上传，未入库）`；`docs/datasets_readme_synergia.md`；`docs/m6a/extract/rounds_{A..H}.csv.gz`；`m6c/hddm_w.py`

原论文与数据集自述文件都没有给出 A 至 H 与原论文短名的对应；自述文件说明 A 至 H 是假名。下面的对应是把原论文图 3、图 4、图 5 描述的三月现象与本数据逐台比对推出的，不是出处给出的；每一条都写明依据与可信程度。原始设备标识（MAC 地址与芯片厂商的唯一标识）在数据集中已被假名替换，无记录。

## 一、原文摘录

| 出处 | 原文 |
| --- | --- |
| 第 2 页，第 2 节第一段 | we deployed an end-to-end IoT network in our office space and laboratory at the University of Bristol. The office area has a maximum occupancy of 28 people … It is located on the second floor |
| 第 2 页，第 2 节第一段 | The network consists of eight severely resource-constrained IoT endpoints installed at fixed locations/rooms in the lab to collect varying data due to differentiation between the areas. |
| 第 2 页，第 2.1 节 | To easily locate every sensor deployed in the network, a map marking device installation locations is available as part of the data set. |
| 第 3 页，第 3.1 节 | We consider the two devices, B285 and 2DB5 co-located in the same room. |
| 第 3 页，第 3.1 节 | We believed this was because device 85 was nearer to the window and received more direct sunlight. Figure 5 confirms this to be the case where there is notably more light for device b5 than for device 85 later into March. |
| 第 3 页，第 3 节 | We use the Concept Drift Detection modules from the scikit-multiflow package … HDDM_W … The only hyperparameter adjusted was the lambda_option |
| 第 3 页，第 3.1 节 | we group them into time intervals of one hour and take the average for each interval. We then subtract one of the signals from the other … (using lambda_option=0.01). Two drift events are identified |
| 第 4 页，第 3.2 节 | Figure 4a shows the original temperature data collected by device 61 through the month of March. … The detector (using lambda_option=0.0001) identifies five drifts thought to be natural. |
| `docs/datasets_readme_synergia.md:7` | an office used by research staff at the University of Bristol … The endpoints are located in different locations in the lab |
| `docs/datasets_readme_synergia.md:21` | Raw environmental sensor data from a deployment in an indoor office area. |
| `docs/datasets_readme_synergia.md` 数据说明 | DeviceId: A pseudo device identifier (A, B, ... H) |

两处出处的说法不完全一致：原论文写「office space and laboratory」「locations/rooms in the lab」「second floor」，自述文件写「an office」「an indoor office area」「different locations in the lab」，没有提到房间。原论文还说明数据集附有安装位置地图，本仓库与用户提供的材料中没有这张地图。原论文同一段先说靠窗、日照更多的是 85，又说图 5 显示三月下旬 b5 的光照明显更多，两句的指向相反，照录。

## 二、逐台三月特征（世界协调时 03-01 至 03-31）

| 设备 | 逐轮温度最低 | 逐轮温度最高（日期） | 光照超过 50,000 的天数 | 与 D 的小时均温平均绝对差（03-01 至 03-15） |
| --- | --- | --- | --- | --- |
| A | 19.3 | 25.3（03-23） | 0 | 0.98 |
| B | 19.9 | 24.9（03-24） | 0 | 1.83 |
| C | 17.6 | 27.3（03-23） | 6 | 0.51 |
| D | 17.3 | 46.8（03-26） | 18 | — |
| E | 17.3 | 28.0（03-31） | 1 | 0.26 |
| F | 18.6 | 26.3（03-25） | 0 | 0.74 |
| G | 18.6 | 25.4（03-25） | 0 | 0.86 |
| H | 20.1 | 26.4（03-23） | 0 | 2.81 |

## 三、用原论文的 HDDM_W 设置复现原论文的三月结果

单台温度：逐轮摄氏度原值直接输入（不映射），λ = 0.0001，世界协调时 03-01 至 03-31。原论文图 4a 中设备 61 报出五次，红线大约在 03-05、03-09、03-14、03-17 至 03-18、03-22 附近（读图）。

| 设备 | 报告次数 | 报告时刻（世界协调时，月-日 时） |
| --- | --- | --- |
| A | 5 | 03-04 20、03-10 18、03-16 00、03-19 16、03-22 16 |
| B | 3 | 03-08 18、03-19 15、03-23 21 |
| C | 5 | 03-04 14、03-09 19、03-14 15、03-18 15、03-22 13 |
| D | 7 | 03-04 13、03-08 16、03-13 18、03-14 20、03-18 15、03-23 13、03-26 17 |
| E | 5 | 03-04 12、03-08 15、03-15 11、03-18 16、03-22 16 |
| F | 4 | 03-09 14、03-15 16、03-19 15、03-22 14 |
| G | 5 | 03-04 18、03-10 11、03-15 20、03-19 13、03-22 15 |
| H | 4 | 03-08 12、03-13 11、03-19 14、03-23 20 |

差值信号：D 与另一台的小时均温之差，λ = 0.01。原论文图 3b 中 b5 减 85 报出两次，都在三月事件中（读图约 03-25 与 03-27）。

| 差值 | 报告次数 | 报告时刻 |
| --- | --- | --- |
| D − A | 0 | — |
| D − B | 0 | — |
| D − C | 5 | 03-23 13、03-26 13、03-26 15、03-27 13、03-31 13 |
| D − E | 2 | 03-25 14、03-31 13 |
| D − F | 0 | — |
| D − G | 0 | — |
| D − H | 0 | — |

## 四、推出的对应与可信程度

| 原论文短名 | 本文设备 | 依据 | 可信程度 |
| --- | --- | --- | --- |
| b5（2DB5） | D | 原论文图 3a 中 b5 在三月下旬有高达约 47 °C 的尖峰，图 5 中 b5 的光照常到 60,000 以上；本数据中只有 D 的逐轮温度超过 30 °C（最高 46.8 °C，03-26），也只有 D 在大多数日子光照超过 50,000 | 高 |
| 85（B285） | E | 原论文说 b5 与 85 同处一室、温度本应很接近；三月上半月与 D 的小时均温差 E 最小。差值信号 D − E 报出两次，次数与原论文相同，第一次（03-25）与图 3b 相合，第二次（03-31）与图 3b 的约 03-27 不合 | 中 |
| 61 | C | 原论文图 4a 的温度范围约 17.5 至 27.5 °C；按原论文设置在 C 上报出五次，时刻与图 4a 的五条红线逐一相合；A、E、G 也报五次，但时刻与红线的吻合不如 C | 中 |

附带的事实：按原论文设置、用不映射的摄氏度原值，能在 C 上复现原论文图 4a 的五次报告，说明原论文很可能把逐轮摄氏度原值直接输入检测器。这与 1.75 版裁决第六节「映射到零一区间」的输入不同，结论交设计会话判断（HDDM_W 对照报告第 3 条同此）。
