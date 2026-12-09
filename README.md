# 分布式游戏排行榜

给玩家加完分，为什么换台服务器看，榜首还是刚才那个人？我们做了一个可以动手试的排行榜。你可以给玩家加分、切换副本看排名，也可以把副本之间的网络断开，再一步步看积分怎么补回来。

公开仓库：[https://github.com/ZHANGLINJIE0417/distributed-game-leaderboard](https://github.com/ZHANGLINJIE0417/distributed-game-leaderboard)

## 网页演示

- [在线打开](https://leaderboard-lab-group9.astutebuddy6.chatgpt.site)，直接试五人排行榜、加分和副本同步，也可以一步步跑分区和丢盘的对照。
- [下载本地网页版 ZIP](https://github.com/ZHANGLINJIE0417/distributed-game-leaderboard/raw/refs/heads/main/downloads/leaderboard-web.zip)。解压后，Windows 双击 `START-WINDOWS.cmd`，也可以在解压目录运行 `py -3 -B serve.py --open`。macOS 或 Linux 运行 `python3 -B serve.py --open`。需要 Python 3.9 或更新版本，装好 Python 就能跑。也可以用 GitHub 的 **Code → Download ZIP** 下载整个仓库，启动方式一样。

第一次打开，可以先在「多人排行榜」给 Wang 加 60 分，切到另一个副本看旧榜，然后点同步。再试「分区与丢盘」里的写 1 和写 2，看看为什么恢复后一个是 55 分，另一个是 65 分。「查看轨迹」可以保存每一步的记录。[完整操作步骤](网页演示说明.md)

## 积分是怎么同步的

三个常驻副本各有自己的 SQLite 文件，另有一台 R4 用来演示迁移。普通积分先写入一个副本，再异步发给其他副本。同一条积分到了几次都只算一次。热门玩家的请求会分散到不同的首写入口。一次性领奖统一交给 R1 做版本检查，至少两份落盘后才返回成功。

```mermaid
flowchart LR
    Client["结算端写入积分"] -->|"按 event_id 分片选入口"| Ingress["入口副本 (R1/R2/R3)"]
    Ingress -->|"本地 SQLite 事务提交"| LocalDB[("本地事件表")]
    Ingress -->|"异步 push 复制"| Peers["其他副本 (R1/R2/R3/R4)"]
    Ingress <-->|"每 100 ms 摘要对账 (digest/backfill)"| Peers
    BonusClient["领奖 CAS 请求"] -->|"统一转发"| R1["R1 主节点 (bonus/receipts + 2/3 落盘)"]
    ReadClient["客户端读排行榜"] -->|"R=1 读本地 / R=2 合并两份快照"| ReadNodes["R1/R2/R3"]
```

## 在终端跑一遍

用 Python 3.9 或更新版本，在仓库根目录运行下面这条命令。

```bash
python3 -B -m leaderboard.demo all --trace-dir traces
```

Windows 把 `python3` 换成 `py -3` 就行。每个场景都有自己的临时数据库。终端会先显示预期结果，再模拟故障、打印实际结果，有断言失败时会返回非零退出码。想先猜猜结果，可以加 `--pause`，看完预测再按回车。

`evidence/run.txt` 保存默认全量运行的终端输出，包含 20 项通过结果。`evidence/board.txt` 保存多人排行榜演示的终端输出。`traces/` 被 `.gitignore` 忽略，仓库不随代码附带这些 JSONL 文件。运行上方命令后，本地每个场景会生成一个 JSONL。

## 排行榜演示

如果想直观看到多位玩家的排名变化和三台服务器之间的数据差异，可以运行：

```bash
python3 -B -m leaderboard.board
```

加上 `--pause` 可以在每个阶段停下来按回车继续，可以慢慢看三个场景。

- **异步复制与旧排名**：R1 刚写完加分时，故意延迟发往 R2 的同步消息，能看到 R2 短时间读到旧排名，同步完成后三台一致。
- **网络分区与恢复**：把 R1 和 R2/R3 隔开后两边各自记分，此时两边看到的排行榜不同；网络恢复后自动合并为同一份榜单。
- **热点玩家分流**：让热门玩家连续提交多条积分，写入请求按分片分散到多台服务器接收，最终三台总分完全一致。

## 可以试哪些故障

| 故障场景 | 对应命令参数 | 会看到什么 |
| --- | --- | --- |
| 一个副本突然宕机 | `crash` | R3 宕机时 R1/R2 正常读写，R3 重启后通过摘要补齐到 25 分 |
| 网络双向分区 + 消息重复三次 | `partition` | 两侧各自记分 20、35，区内重复三发只计一次，跨区 CAS 超时，恢复后合并为 55 |
| 消息延迟 10 秒乱序到达 | `reorder` / `reorder-repair` | 关闭补齐时旧事件 10010 ms 直推到达后合计 55；开启补齐时 120 ms 先补齐、晚到直推被去重 |
| 节点重启后丢失内存状态 | `restart` | R1 清空内存缓存 `cache`，重开 SQLite 后从持久化事件重建 40 分 |
| 新节点在数据迁移到一半时宕机 | `migration` | R4 迁移 4/8 条时宕机，重启保留已有 4 条，补齐至 8/8 后才通过 `activate` 对外服务 |
| 某个 key 占据 50% 的请求 | `hot` | 50/100 条热点事件按 lane 分流到三台入口接收（R1:23, R2:11, R3:16），最终总分一致 |
| 两个客户端同时执行 CAS | `cas` | 并发以版本 0 领取同一奖励，一成功、一 `CAS_MISMATCH`；重启后原请求号复用回执 |
| 系统时间突然倒退一分钟 | `clock` / `clock-lww` | 不依赖墙钟，回拨 60 秒仍得 40 分；反例 `clock-lww` 证明若按墙钟 LWW 会丢掉 +25 分 |
| 磁盘写成功，但响应在途中丢失 | `lost` | R1 已落盘但响应丢失，客户端超时后用原事件改投 R2 触发幂等去重，仍为 30 分 |

另外还可以对比 `cas-no-version`（去掉版本比较的反例）、`cas-disk-loss` 与 `cas-disk-loss-unsafe`（R1 丢盘后的恢复门与反例）、`quorum-w1` 与 `quorum-w2`（读写交集与丢盘对比）、`quorum-ack-loss`（远端已落盘但确认丢失的超时与重试）。

## 如何阅读 trace

开启 `--trace-dir traces` 后，每个场景输出一个 JSONL 文件，每行是一条按执行顺序记录的事件：

- `seq`：本次 trace 内从 1 开始递增的行号，用于精确定位事件先后。
- `ms`：单调递增的模拟逻辑时间（毫秒），消息投递和定时任务都按 `ms` 调度。
- `wall_ms`：模拟墙钟时间（等于 `ms + wall_offset`），只做记录，不参与排序与去重；`clock` 和 `clock-lww` 实验会主动拨慢 `wall_offset`。
- `event`：事件类型，常见如 `request_sent`、`persist`、`dedup`、`backfill`、`write_quorum_met`、`read_quorum_met`、`cas_decision`、`bonus_write_quorum_met`、`cas_ready`、`client_timeout`。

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

## 单次领奖 CAS 与丢盘恢复

奖励领取以 `(玩家, 奖励)` 为键。所有请求由 R1 通过 SQLite 事务原子地执行版本条件、发分和保存回执。接口只接受预期版本 0，领取成功后版本变为 1。再次以版本 0 发起新请求会得到 `CAS_MISMATCH`。传入预期版本 1 会触发参数错误。

为了防止 R1 单独丢盘后忘记历史领奖记录，成功的 CAS 写操作要求奖励事件至少落盘在 3 个固定投票节点中的 **2 个**（`bonus_quorum = 2`，记录在 `bonus_write_quorum_met`）才向客户端返回 `OK`。当 R1 以空数据库重启时（`fresh` 且非首次启动），它会进入恢复门状态（`cas_ready = False`），所有领奖请求都会被拒绝并返回 `NOT_READY`，直到它同时从 `R2` 和 `R3` 拉取所有 `kind='bonus'` 的事件并在本地重建 `bonus` 与 `receipts` 表后，才恢复服务（`cas_ready`）。这是因为 2/3 写入只保证 R1 与另一个未知副本存有记录，必须集齐其余两台才能确保不遗漏。代价是 R1 丢盘后需要 R2 和 R3 同时在线才能恢复领奖，且没有自动切主机制。

- `cas-r1-down.jsonl` seq 17 记录 R1 宕机期间的领奖超时，等待为 100 个模拟毫秒。恢复后复用原请求号于 seq 21 成功，再试返回同一回执。
- `cas-no-version.jsonl` 在独立临时库里移除 SQL 的 `AND version=?` 条件。seq 8 和 11 的两个不同请求均为 `OK`，版本依次为 1、2，各发 50，总共 100 分。正常 `cas` 保留版本检查，只发 50 分。
- `cas-disk-loss.jsonl` 演示先让 R1 发奖并确认落盘 2 份，随后 R3 宕机且 R1 丢盘重启；此时新请求返回 `NOT_READY`，待 R3 恢复并在 seq 29 同步完领奖记录后，新请求被 `CAS_MISMATCH` 拦下，原请求号复用回执，总分保持 50。反例 `cas-disk-loss-unsafe` 关闭该恢复门，丢盘后的 R1 会再次发放 50 分（共 100 分）。

## 乱序、时钟和热点首写

- **乱序**。正常运行开放摘要补齐。`reorder` 暂停补齐以隔离直推路径，R2 在 10010 ms 才写入延迟的旧事件（seq 24）。`reorder-repair` 开启补齐，旧事件在 120 ms 经摘要补回（seq 23），10010 ms 的原直推只触发去重（seq 26）。两组都是先看到 35 分、再变为 55 分。
- **时钟**。调度器用递增的 `ms` 推进。积分事件按 ID 取并集，单次领奖用数据库行版本。模拟墙钟仅用于记录。`clock` 回拨 60 秒使后写事件的 `wall_ms` 从旧写入的 10 变成 −59970，三份榜单仍为 40 分。反例 `clock-lww` 演示如果改用墙钟做最后写入胜出（LWW），先写的 15 分（`wall_ms=0`）会被当成比回拨后的 40 分（`wall_ms=-59990`）更新，从而丢掉后加的 25 分；而事件并集依然合并为 40 分。
- **热点**。事件 ID 的前八个十六进制位取余，映射到四个逻辑 lane，首选入口依次为 R1、R2、R3、R1。50 次热点首写按 lane 分成 14、11、16、9，按节点分成 23、11、16；对比“按玩家名哈希分片”的基线，50 次热点请求会全部集中落在 `R1`。需要说明的是，当前分片只拆分了**首写入口**：全体 100 个事件最终仍会异步复制到每个副本各存一份，`top()` 缓存失效后做全量聚合，两副本读也需合并全量快照。真正的存储分片需要按分片划分独立的副本组或引入一致性哈希。

## 20 项实验

| 场景 | 实测摘要 |
| --- | --- |
| `stale` | 默认模式下，R1 写入返回后，R2 仍返回 Qiao 100 为榜首，同步完成后返回 Lin 120 |
| `crash` | R3 宕机时 R1/R2 继续工作，R3 恢复后补齐 |
| `partition` | 默认模式下两侧各记 20、35，区内三发只计一次，跨区奖励超时，最终为 55 |
| `duplicate` | R2 插入一次、去重两次，总分 30 |
| `reorder` / `reorder-repair` | 暂停补齐时旧直推在 10010 ms 落库；开启补齐时旧事件在 120 ms 先落库 |
| `restart` | R1 丢失内存缓存后从 SQLite 重建 40 分 |
| `migration` | R4 在 4/8 处宕机，重启补齐后接入 |
| `hot` | 50 个热点事件分散到四个首写 lane，对比按玩家名分片全部落在 R1，三副本均存全部事件 |
| `cas` / `cas-r1-down` / `cas-no-version` | 版本保护只发一份，R1 宕机可用原请求号重试，移除版本保护会发两份 |
| `cas-disk-loss` / `cas-disk-loss-unsafe` | R1 丢盘后需向 R2、R3 恢复领奖记录（期间返回 `NOT_READY`）；关闭恢复同步会重发共 100 分 |
| `clock` / `clock-lww` | 墙钟倒退 60 秒，并集仍为 40；反例按墙钟 LWW 会丢失 +25 分仅剩 15 |
| `lost` | 首次响应丢失，原事件改投 R2 幂等，总分 30 |
| `quorum-w1` / `quorum-w2` | 确认后 R1 丢盘，分别恢复到 55 和 65 |
| `quorum-ack-loss` | 三份落盘但确认丢失会超时，重试后收齐确认，另用互补读快照验证并集 |

`lost` 的 happens-before 关系可沿两条链追踪。第一条是客户端首次发送 → R1 收到 → 落盘 → 响应被丢弃。第二条是客户端首次发送 → 等待超时 → 重试。客户端没有收到首次响应，因此超时无法通过这条响应确认服务端状态。

## 这个模拟的边界

- **网络由调度器模拟**。断网、消息延迟和时钟倒退都在同一个 Python 进程里按预定顺序发生，所以可以沿 `seq` 复现每一步。消息在内存里传递，也可以直接携带 `reply` 和 `accept` 回调。这个模型没有测真实网络的吞吐量和延迟。
- **SQLite 持久化与收敛条件**：每台副本使用独立 SQLite 文件并开启 `PRAGMA synchronous = FULL` 保证本地提交真实落盘。模型最终收敛的前提是未同步事件至少在一台存活节点中保留，且网络最终恢复连通。
- **摘要补齐开销**：副本每 100 ms 交换完整事件 ID 集合（$O(N)$ 随总事件数线性增长），真实生产系统需配合时间窗口或 Merkle 树缩小对比范围。
- **单主 CAS 局限**：奖励 CAS 固定由 R1 串行处理且无自动切主（生产系统应使用 Raft 等共识协议复制状态机），R1 宕机期间无法领奖；丢盘后依赖 R2、R3 同时在线完成恢复。
- **热点仅做入口分流**：写入按 `event_id` 分流减轻了单入口并发压力，但所有副本仍保存全量事件并全量计算排行，未测高并发读负载或真分片存储。

## 代码入口

- `leaderboard/demo.py`：20 个故障场景、对照反例及可复现实验断言。
- `serve.py`、`web/`、`START-WINDOWS.cmd`：本地网页服务、界面和 Windows 启动脚本。
- `leaderboard/board.py`：多人游戏排行榜终端演示，直观展示旧排名、分区与热点分流。
- `leaderboard/sim.py`：单调时间、调度队列、分区与消息投递。
- `leaderboard/cluster.py`：路由、读写 quorum、异步复制、CAS 恢复门、迁移与请求超时。
- `leaderboard/store.py`：事件 ID、SQLite 持久化、本地榜单与单次领奖事务。

## 参考资料

- [Shapiro 等，A Comprehensive Study of Convergent and Commutative Replicated Data Types，G-Set 规范](https://asc.di.fct.unl.pt/~nmp/pubs/tr-inria-2011.pdf)
- [DeCandia 等，Dynamo，2007](https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf)
- [Lamport，Time, Clocks, and the Ordering of Events in a Distributed System，1978](https://www.microsoft.com/en-us/research/publication/time-clocks-ordering-events-distributed-system/)
- [SQLite，Atomic Commit In SQLite](https://www.sqlite.org/atomiccommit.html)
