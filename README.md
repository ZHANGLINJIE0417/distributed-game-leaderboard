# 游戏排行榜的异步复制与故障恢复

华南师范大学《并行与分布式计算》课程项目。普通比赛积分支持异步复制和可配置的读写门槛。一次性奖励由 R1 执行单次领奖 CAS（比较并交换）。

公开仓库：[https://github.com/ZHANGLINJIE0417/distributed-game-leaderboard](https://github.com/ZHANGLINJIE0417/distributed-game-leaderboard)

## 运行与复现

需要 Python 3.9 或以上，使用标准库，无额外依赖。在仓库根目录执行：

```bash
python3 -B -m leaderboard.demo all --trace-dir traces
```

Windows 可将 `python3` 替换成 `py -3`。每个场景都使用独立的临时数据库。终端先打印预测，再注入故障、检查断言并输出实测。断言失败时程序退出码非零。加 `--pause` 可在预测之后停下来讨论，再按回车执行。

`evidence/run.txt` 保存默认全量运行的终端输出，包含 17 项通过结果。`traces/` 被 `.gitignore` 忽略，仓库不随代码附带这些 JSONL 文件。运行上方命令后，本地每个场景会生成一个 JSONL。每行的 `seq` 是本次 trace 内从 1 起算的行号，`ms` 是单调模拟时间，`wall_ms` 是模拟墙钟时间。下述行号对应默认全量命令或指定的单次对照，改变实验参数可能改变行号。

## 读写门槛与分区对照

普通实验默认写入等 1 份、读取 1 份。显式给出 `--quorum 1` 或 `--quorum 2` 时，它指定普通积分的写门槛，读取固定合并 2 份。全量运行始终执行各自固定门槛的两组对照和复制确认丢失实验。法定投票成员固定为 R1、R2、R3。R4 追齐后可作为入口及复制目标，票数仍根据三名固定成员计算。

- **写入**。入口先提交本地 SQLite 事务。远端也要提交事务才返回复制确认。协调节点按不同投票成员数计票并在达到门槛后生成 `OK`。确认集合记录在 `write_quorum_met`，客户端响应保留成功状态及本地去重状态。超时的写入可能已产生持久化事件，后续仍可传播。
- **读取**。两副本读要收到两个投票成员的快照。每个快照包含其全部积分事件，合并按事件 ID 取并集，再按玩家求和。共同事件只计算一次。读集合记录在 `read_quorum_met`，收不齐会超时。
- **事件标识**。比赛事件包含玩家、结算编号、正整数积分和类型。规范化字段后取 SHA-256 作为 ID。重试须保留原字段，改动字段会形成不同事件。普通积分假定来自可信结算端。
- **补齐与迁移**。常驻副本每 100 个模拟毫秒交换完整 ID 集合并补齐缺失事件。R4 先作为学习节点从 R1 每轮最多补两条，在静止点核对集合相同后才提供服务。

```bash
python3 -B -m leaderboard.demo partition --quorum 1 --trace-dir traces
python3 -B -m leaderboard.demo partition --quorum 2 --trace-dir traces
python3 -B -m leaderboard.demo quorum-ack-loss --trace-dir traces
```

| 写门槛（读固定为 2） | 预测 | 实测与本地 trace |
| --- | --- | --- |
| 写 1 | 孤立 R1 能确认，另一侧的两副本读可能遗漏该事件。确认后唯一新副本丢盘会丢分。 | `quorum-w1.jsonl` seq 11 的写集合是 R1，seq 44 的读集合是 R2/R3，seq 46 返回 35 分，漏掉左区 20 分。第二阶段的 +10 在 seq 82 单份确认，seq 89 丢盘，重建后仍为 55 分。 |
| 写 2 | 孤立 R1 不能确认。两份确认后损失一份，余下一份可恢复数据。 | `quorum-w2.jsonl` seq 31 的孤立 R1 写超时，R2/R3 在 seq 24 完成写入、seq 43 完成读取。第二阶段的 +10 在 seq 87 两份确认，seq 92 丢盘，重建后为 65 分。 |

两组第一阶段的网络恢复后都收敛到 55 分。在写 2 组，左区 +20 虽然超时，仍保存在本地并可在网络恢复后补齐。第二阶段让客户端先收到 +10 的成功响应，再隔离并移除 R1 的临时 SQLite 文件，阻止仍在途的复制落盘。

三副本中，任意两个读成员与任意两个写成员必有交集。读写交集结合事件并集，使成功读入的快照涵盖该交集上已保存的事件。这个实验采用固定成员，仲裁门槛本身不提供共识或通用线性一致性。

`quorum-ack-loss.jsonl` 验证三份均已落盘时，只要复制确认丢失，客户端仍会在 seq 12 超时。原事件重试后于 seq 20 收齐确认。该实验还让 R1 的本地榜单为 40、R2 为 50，其中共同事件为 30。两份快照的读在 seq 56 完成，去重后返回 60。

## 单次领奖 CAS

奖励领取以 `(玩家, 奖励)` 为键。所有请求由 R1 通过 SQLite 事务原子地执行版本条件、发分和保存回执。接口只接受预期版本 0，领取成功后版本变为 1。再次以版本 0 发起新请求会得到 `CAS_MISMATCH`。传入预期版本 1 会触发参数错误。

默认写 1 模式允许断网两侧各自记普通积分。写 2 模式要求分区里有两个投票节点。奖励依靠固定 R1 保证同一奖励只有一次条件更新成功，代价是 R1 不可达时无法领奖，而且没有自动接管。客户端超时后把结果视为未知，待 R1 恢复时保留原请求号、玩家、奖励和预期版本重试。已处理请求会复用回执，更改参数会触发 `ID_CONFLICT`。

- `cas-r1-down.jsonl` seq 17 记录 R1 宕机期间的领奖超时，等待为 100 个模拟毫秒。恢复后复用原请求号于 seq 21 成功，再试返回同一回执。
- `cas-no-version.jsonl` 在独立临时库里移除 SQL 的 `AND version=?` 条件。seq 8 和 10 的两个不同请求均为 `OK`，版本依次为 1、2，各发 50，总共 100 分。正常 `cas` 保留版本检查，只发 50 分。

## 乱序、时钟和热点首写

- **乱序**。正常运行开放摘要补齐。`reorder` 暂停补齐以隔离直推路径，R2 在 10010 ms 才写入延迟的旧事件（seq 24）。`reorder-repair` 开启补齐，旧事件在 120 ms 经摘要补回（seq 23），10010 ms 的原直推只触发去重（seq 26）。两组都是先看到 35 分、再变为 55 分。
- **时钟**。调度器用递增的 `ms` 推进。积分事件按 ID 取并集，单次领奖用数据库行版本。模拟墙钟仅用于记录。回拨 60 秒使后写事件的 `wall_ms` 从旧写入的 10 变成 −59970。如果按墙钟大小推断先后，后写事件会被误判成更旧。实验的正确性来自路径本身与墙钟无关，三份榜单均为 40 分。
- **热点**。事件 ID 的前八个十六进制位取余，映射到四个逻辑 lane，首选入口依次为 R1、R2、R3、R1。50 次热点首写按 lane 分成 14、11、16、9，按节点分成 23、11、16。全体 100 个事件最终在每个副本各存一份。`top()` 缓存失效后做全量聚合，两副本读还需合并全量事件快照。实验只量化首写分流，未测读负载、读热点节点或实际吞吐。

## 17 项实验

| 场景 | 实测摘要 |
| --- | --- |
| `stale` | 默认模式下，60 ms 收到写成功，80 ms R2 仍返回 Qiao 100 为榜首，130 ms 的读返回 Lin 120 |
| `crash` | R3 宕机时 R1/R2 继续工作，R3 恢复后补齐 |
| `partition` | 默认模式下两侧各记 20、35，区内三发只计一次，跨区奖励超时，最终为 55 |
| `duplicate` | R2 插入一次、去重两次，总分 30 |
| `reorder` / `reorder-repair` | 暂停补齐时旧直推在 10010 ms 落库。开启补齐时旧事件在 120 ms 先落库 |
| `restart` | R1 丢失内存缓存后从 SQLite 重建 40 分 |
| `migration` | R4 在 4/8 处宕机，重启补齐后接入 |
| `hot` | 50 个热点事件分布在四个首写 lane，三副本均存全部事件 |
| `cas` / `cas-r1-down` / `cas-no-version` | 版本保护只发一份，R1 宕机可用原请求号重试，移除版本保护会发两份 |
| `clock` | 墙钟倒退 60 秒，三份榜单均为 40 |
| `lost` | 首次响应丢失，原事件改投 R2 幂等，总分 30 |
| `quorum-w1` / `quorum-w2` | 确认后 R1 丢盘，分别恢复到 55 和 65 |
| `quorum-ack-loss` | 三份落盘但确认丢失会超时，重试后收齐确认，另用互补读快照验证并集 |

`lost` 的 happens-before 关系可沿两条链追踪。第一条是客户端首次发送 → R1 收到 → 落盘 → 响应被丢弃。第二条是客户端首次发送 → 等待超时 → 重试。客户端没有收到首次响应，因此超时无法通过这条响应确认服务端状态。

## 模型边界

这是单进程离散事件模拟。SQLite 使用 FULL 同步模式，真实写入独立数据库文件。网络、宕机、丢盘与时间回拨由调度器和临时文件故障注入模拟。未使用 Docker，也未进行多机部署。没有测量真实吞吐、读写尾延迟或跨机房延迟。摘要补齐每轮传输完整 ID 集合，消息大小随事件数增长。模型的最终收敛需要未同步事件至少存活一份，副本最终恢复连通且缺失数据能够补齐。

## 代码入口

- `leaderboard/demo.py`：故障场景、命令及可复现实验断言。
- `leaderboard/sim.py`：单调时间、调度队列、分区与消息投递。
- `leaderboard/cluster.py`：路由、读写 quorum、异步复制、迁移与奖励请求转发。
- `leaderboard/store.py`：事件 ID、SQLite 持久化、本地榜单与单次领奖事务。

## 参考资料

- [Shapiro 等，A Comprehensive Study of Convergent and Commutative Replicated Data Types，G-Set 规范](https://asc.di.fct.unl.pt/~nmp/pubs/tr-inria-2011.pdf)
- [DeCandia 等，Dynamo，2007](https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf)
- [Lamport，Time, Clocks, and the Ordering of Events in a Distributed System，1978](https://www.microsoft.com/en-us/research/publication/time-clocks-ordering-events-distributed-system/)
- [SQLite，Atomic Commit In SQLite](https://www.sqlite.org/atomiccommit.html)
