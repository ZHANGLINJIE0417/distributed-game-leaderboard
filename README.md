# 游戏排行榜的异步复制与故障恢复

华南师范大学《并行与分布式计算》课程项目。三份独立 SQLite 数据库模拟三个常驻排行榜副本。普通比赛积分允许本地提交，副本暂时返回旧排名，通信恢复后收敛。一次性奖励另走固定权威节点的 CAS（比较并交换）。

## 运行

需要 Python 3.9 或以上，使用标准库，无需安装依赖。将终端切换到本目录。

```bash
python3 -B -m leaderboard.demo all --trace-dir traces
```

Windows 可将 `python3` 替换成 `py -3`。每次实验都创建独立临时数据库，在结束后清理。模拟时间以毫秒计，10 秒延迟无需等待 10 秒现实时间。命令先打印预测，再运行故障注入和断言，最后打印实测。任何断言失败都会返回非零退出码。每个场景的 JSONL 记录用 `seq` 区分同一模拟时刻内的事件，用 `ms` 和 `wall_ms` 比较单调时间与墙上时间。

单项演示加 `--pause`，先让听众预测，再按回车。建议先演示 `partition`，再演示 `cas` 与 `lost`。

```bash
python3 -B -m leaderboard.demo partition --pause --trace-dir traces
python3 -B -m leaderboard.demo cas --pause --trace-dir traces
python3 -B -m leaderboard.demo lost --pause --trace-dir traces
```

## 数据流与保证

1. 比赛结算产生不可变的积分事件，包含玩家、结算编号、正整数积分和事件类型。固定 JSON 序列化后取 SHA-256 得到事件 ID。重试须保留全部原字段，改动字段会生成不同事件。示例使用可信的比赛结算端。
2. ID 前八个十六进制位对 4 取余得到逻辑分片编号。0–3 的首选入口依次是 R1、R2、R3、R1。任一在线常驻副本都能接受合法事件，路由偏好用于分散首写。
3. 入口先提交本地 SQLite 事务，再发送响应和复制消息。成功至少意味着入口的一份本地持久化副本。日志中的 `durable_at_reply` 是在服务端生成响应时观测到的在线副本，供实验读取，真实协议没有全局查询这个列表。
4. 对端以事件 ID 为 SQLite 主键去重。异步推送遗漏后，常驻副本每 100 个模拟毫秒向同伴发送本地 ID 摘要，由同伴补回缺失事件。榜单先按分片和玩家合计，再按玩家汇总。按积分降序，同分按玩家 ID 升序。
5. 奖励领取以 `(玩家, 奖励)` 为键，所有 CAS 都发往 R1。两个请求都带预期版本 0 时，SQLite 在同一事务中完成条件更新、插入奖励积分事件和保存回执。获奖后版本为 1；再次使用版本 0 会失败。重试原请求号和参数返回原回执，复用请求号且改变参数返回 `ID_CONFLICT`。R1 不可达时请求超时。
6. 扩容节点 R4 先作为学习节点从 R1 分批获取缺失事件（每轮最多两条）。实验在写入静止时检查 R4 和全部服务副本的 ID 集合相等，人工启用读写。加入后的普通积分仍异步复制。

## 已运行的实验

| 场景 | 可验证的结果 |
| --- | --- |
| `stale` 写成功后读旧榜 | R1 确认，R2 榜首由 Qiao 100 变为 Lin 120 |
| `crash` 副本突然宕机 | R3 宕机，R1/R2 继续工作，R3 恢复后补齐 25 |
| `partition` 双向分区与三发 | 两边分别写 20、35，区内 3 次传输只计一次，恢复后都是 55，跨区 CAS 超时 |
| `duplicate` 同一消息三发 | R2 插入 1 次，去重 2 次，保持 30 分 |
| `reorder` 延迟 10 秒又乱序 | 暂停补齐以隔离直推路径，R2 先见 35，最终为 55 |
| `restart` 内存状态丢失 | 清空 R1 排名缓存，重开 SQLite 后仍为 40 |
| `migration` 迁移一半宕机 | R4 持久化 4/8，重启补齐再启用，后续积分可复制 |
| `hot` 热点玩家占 50% | 100 个请求中的 50 个热点首写按分片分成 14、11、16、9 |
| `cas` 两客户端并发 CAS | R1 裁决一成功、一版本不符，只奖励 50 分；R1 重启后仍能重放回执 |
| `clock` 系统时间倒退 | 模拟墙钟退 60 秒，三份榜单仍汇总为 40 |
| `lost` 磁盘写入成功但响应丢失 | 客户端超时后改投 R2，幂等返回，总分仍为 30 |

`evidence/run.txt` 保存全量运行输出；现场可再生成 `traces/SCENARIO.jsonl` 核对每个步骤。

## 答辩线索

- **版本条件**。奖励 CAS 的核心是 `UPDATE bonus … WHERE … version=?`。删去比较后，两条不同的领取请求都能更新并分别追加 +50，单次领奖约束失效。
- **旧排名窗口**。`stale` 的 R1 在 50 ms 持久化，客户端在 60 ms 收到确认；R2 在 80 ms 返回旧榜，直到 110 ms 才持久化这条新事件。
- **法定人数**。以三副本、读取两个为例，阻塞等待两个写副本能保证确认时至少两份，读写集合必相交。写门槛降为 1 后可能与两副本读集合完全错开，也多了确认后唯一新副本永久丢盘时丢数据的窗口。集合相交仍需结合读合并和版本协议来讨论一致性。
- **墙上时钟**。时钟偏差或回拨会让新的写入看起来更旧。积分事件取并集，CAS 使用数据库行版本。模拟计时使用不断递增的 `ms`。
- **happens-before**。以 `lost` 为例，首次发送 → R1 收到 → 本地提交 → 响应丢弃；客户端发送 → 等待超时 → 发起重试。首次响应没有到达客户端，因此不存在“收到首次响应 → 超时”的消息因果边。

## 模型边界

这是单进程的离散事件模拟，数据库文件真实写入，网络和节点宕机由调度器注入。热点统计只反映首写分布，全部常驻副本最终仍存有全部事件。没有测量真实网络吞吐或跨机房延迟。原型还省略赛季结算、负积分、持久化淘汰、无限期分区后的进度保证、R1 自动接管以及拜占庭故障。最终收敛需要未同步事件至少存活一份，副本最终恢复连通，补齐消息能够到达。

## 代码入口

- `leaderboard/demo.py`，故障注入、断言和命令行。
- `leaderboard/sim.py`，单调时间、投递队列、双向分区及延迟规则。
- `leaderboard/cluster.py`，路由、异步推送、摘要补齐、迁移和 CAS 请求转发。
- `leaderboard/store.py`，事件 ID、SQLite 持久化、本地排行聚合与 CAS。

## 参考资料

- [Shapiro 等，A Comprehensive Study of Convergent and Commutative Replicated Data Types，G-Set 规范](https://asc.di.fct.unl.pt/~nmp/pubs/tr-inria-2011.pdf)
- [DeCandia 等，Dynamo，2007](https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf)
- [Lamport，Time, Clocks, and the Ordering of Events in a Distributed System，1978](https://www.microsoft.com/en-us/research/publication/time-clocks-ordering-events-distributed-system/)
- [SQLite，Atomic Commit In SQLite](https://www.sqlite.org/atomiccommit.html)
