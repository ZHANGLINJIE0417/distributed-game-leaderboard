"""Reproduce course scenarios. Every observation is backed by an assertion and trace."""
import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from .cluster import BASE, OWNERS, Cluster
from .store import LANES, Score


def complete(cluster, *calls):
    cluster.sim.until(lambda: all(call.result is not None for call in calls))
    return [call.result for call in calls]


def rankings(cluster, *names):
    return [item["ranking"] for item in complete(cluster, *(cluster.read(name) for name in names))]


def converge(cluster, *names):
    cluster.sim.until(lambda: len({cluster.nodes[name].store.ids() for name in names}) == 1)


def seed(cluster, *events):
    for event in events:
        assert complete(cluster, cluster.score(event, "R1"))[0]["status"] == "OK"
    converge(cluster, *BASE)


def stale(cluster):
    seed(cluster, Score("Lin", "lin-1", 90), Score("Qiao", "qiao-1", 100))
    cluster.sim.fault_rules.append(
        lambda m: {"R2": [60], "R3": [40]}.get(m.target) if m.kind == "push" else None)
    ack, = complete(cluster, cluster.score(Score("Lin", "lin-2", 30), "R1"))
    assert ack["durable_at_reply"] == ["R1"]
    old, = rankings(cluster, "R2")
    assert old == [("Qiao", 100), ("Lin", 90)]
    converge(cluster, *BASE)
    new, = rankings(cluster, "R2")
    assert new == [("Lin", 120), ("Qiao", 100)]
    return "成功时仅 R1 持久化；R2 榜首 Qiao 100 → Lin 120。"


def crash(cluster):
    cluster.nodes["R3"].crash()
    complete(cluster, cluster.score(Score("Lin", "crash", 25), "R1"))
    read, = rankings(cluster, "R2")
    assert read == [("Lin", 25)]
    cluster.nodes["R3"].start()
    converge(cluster, *BASE)
    assert rankings(cluster, "R3")[0] == read
    return "R3 宕机时 R1 写成功、R2 可读 25；R3 恢复后补齐 25。"


def partition(cluster):
    cluster.sim.partition({"R1"}, {"R2", "R3"})
    cluster.sim.fault_rules.append(
        lambda m: [10, 11, 12] if (m.source, m.target, m.kind) == ("R2", "R3", "push") else None)
    first = cluster.score(Score("Lin", "west", 20), "R1")
    second = cluster.score(Score("Lin", "east", 35), "R2")
    blocked_cas = cluster.claim("R2", "Lin", "day-1", 0, "blocked")
    assert [item["status"] for item in complete(cluster, first, second, blocked_cas)] == [
        "OK", "OK", "TIMEOUT"]
    assert {row["kind"] for row in cluster.sim.trace if row["event"] == "link_drop"} >= {
        "push", "cas"}
    east_copies = [row["event"] for row in cluster.sim.trace if row.get("node") == "R3"
                   and row.get("points") == 35 and row.get("source") == "R2"]
    assert east_copies == ["persist", "dedup", "dedup"]
    left, right = rankings(cluster, "R1", "R2")
    assert (left, right) == ([("Lin", 20)], [("Lin", 35)])
    cluster.sim.heal()
    converge(cluster, *BASE)
    assert rankings(cluster, *BASE) == [[("Lin", 55)]] * 3
    return "双向隔离时两区计入 20、35，区内三发只算一次；跨区 CAS 超时，愈合后三份均为 55。"


def duplicate(cluster):
    cluster.sim.fault_rules.append(
        lambda m: [10, 11, 12] if (m.source, m.target, m.kind) == ("R1", "R2", "push") else None)
    event = Score("Lin", "triple", 30)
    complete(cluster, cluster.score(event, "R1"))
    cluster.sim.run(5)
    r2 = [row["event"] for row in cluster.sim.trace
          if row.get("id") == event.event_id and row.get("node") == "R2"]
    assert r2 == ["persist", "dedup", "dedup"]
    assert rankings(cluster, "R2")[0] == [("Lin", 30)]
    return "R2 收到同一事件 3 次，落库 1 次、去重 2 次，总分 30。"


def reorder(cluster):
    # Isolate the direct transport behavior by pausing repair in this experiment.
    cluster.repair_enabled = False
    old = Score("Lin", "old", 20)
    cluster.sim.fault_rules.append(lambda m: [10_000] if m.target == "R2"
                                   and m.kind == "push" and old in m.data["events"] else None)
    complete(cluster, cluster.score(old, "R1"))
    complete(cluster, cluster.score(Score("Lin", "new", 35), "R1"))
    assert rankings(cluster, "R2")[0] == [("Lin", 35)]
    cluster.sim.run(10_000 - cluster.sim.now)
    assert rankings(cluster, "R2")[0] == [("Lin", 55)]
    received = [row for row in cluster.sim.trace if row["event"] == "delayed_delivery"]
    assert len(received) == 1 and received[0]["ms"] == 10_010
    return "旧消息实际延迟 10.000 秒（模拟时间）；R2 先见 35，随后合并为 55。"


def restart(cluster):
    # Crash after the local success is sent, with no peer having received the event.
    cluster.sim.partition({"R1"}, {"R2", "R3"})
    ack, = complete(cluster, cluster.score(Score("Lin", "recover", 40), "R1"))
    assert ack["durable_at_reply"] == ["R1"]
    assert rankings(cluster, "R1")[0] == [("Lin", 40)]
    node = cluster.nodes["R1"]
    assert node.cache is not None
    node.crash()
    assert node.cache is None
    node.start()
    assert node.cache is None
    assert rankings(cluster, "R1")[0] == [("Lin", 40)]
    cluster.sim.heal()
    converge(cluster, *BASE)
    return "R1 丢失内存缓存，重开 SQLite 后仍为 40，随后补齐其他副本。"


def migration(cluster):
    seed(cluster, *(Score("Lin", f"seed-{i}", 10) for i in range(8)))
    learner = cluster.join()
    assert complete(cluster, cluster.read("R4"))[0]["status"] == "NOT_SERVING"
    cluster.sim.until(lambda: len(learner.store.ids()) == 4)
    assert not cluster.activate("R4")
    learner.crash()
    cluster.sim.run(130)
    assert rankings(cluster, "R2")[0] == [("Lin", 80)]
    learner.start()
    assert len(learner.store.ids()) == 4
    converge(cluster, *BASE, "R4")
    assert cluster.activate("R4")
    assert rankings(cluster, "R4")[0] == [("Lin", 80)]
    complete(cluster, cluster.score(Score("Lin", "post-activate", 5), "R1"))
    converge(cluster, *BASE, "R4")
    assert rankings(cluster, "R4")[0] == [("Lin", 85)]
    return "R4 复制 4/8 时宕机，重启仍有 4 条；8/8 后接入，后续正常复制。"


def hot(cluster):
    events = [Score("Hot" if i < 50 else f"P{i % 10}", f"game-{i:03}", 1)
              for i in range(100)]
    for event in events:
        cluster.score(event)
    cluster.sim.run(120)
    converge(cluster, *BASE)
    rows = [row for row in cluster.sim.trace if row["event"] == "persist"
            and row["source"] == "client"]
    assert len(rows) == 100
    hot_rows = [row for row in rows if row["player"] == "Hot"]
    lanes = [sum(row["lane"] == i for row in hot_rows) for i in range(LANES)]
    nodes = [sum(row["node"] == name for row in hot_rows) for name in BASE]
    assert all(lanes) and sum(nodes) == 50
    assert all(row["node"] == OWNERS[row["lane"]] for row in rows)
    assert rankings(cluster, "R3")[0][0] == ("Hot", 50)
    return f"热点 50/100；四分片热点量 {lanes}；R1/R2/R3 首写 {nodes}；Hot 总分 50。"


def cas(cluster):
    first = cluster.claim("R2", "Lin", "weekend", 0, "claim-a")
    second = cluster.claim("R3", "Lin", "weekend", 0, "claim-b")
    outcomes = complete(cluster, first, second)
    assert sorted(row["status"] for row in outcomes) == ["CAS_MISMATCH", "OK"]
    successful = "claim-a" if outcomes[0]["status"] == "OK" else "claim-b"
    cluster.nodes["R1"].crash()
    cluster.nodes["R1"].start()
    replay, = complete(cluster, cluster.claim("R2", "Lin", "weekend", 0, successful))
    conflict, = complete(cluster, cluster.claim("R2", "Lin", "another", 0, successful))
    assert replay == {"status": "OK", "version": 1, "replayed": True}
    assert conflict == {"status": "ID_CONFLICT"}
    converge(cluster, *BASE)
    assert rankings(cluster, *BASE) == [[("Lin", 50)]] * 3
    return "并发 CAS 一 OK、一 CAS_MISMATCH（版本 1）；主节点重启后重试复用回执，总分 50。"


def clock(cluster):
    complete(cluster, cluster.score(Score("Lin", "before-clock", 15), "R1"))
    cluster.sim.wall_offset -= 60_000
    cluster.sim.record("wall_clock_shift", adjustment_ms=-60_000)
    complete(cluster, cluster.score(Score("Lin", "after-clock", 25), "R1"))
    converge(cluster, *BASE)
    assert rankings(cluster, *BASE) == [[("Lin", 40)]] * 3
    writes = [row for row in cluster.sim.trace if row["event"] == "persist"
              and row.get("source") == "client"]
    assert writes[0]["ms"] < writes[1]["ms"] and writes[0]["wall_ms"] > writes[1]["wall_ms"]
    return "墙上时钟倒退 60 秒，单调调度继续；三份榜单都为 40。"


def lost(cluster):
    event = Score("Lin", "lost-reply", 30)
    timeout, = complete(cluster, cluster.score(event, "R1", lose_reply=True))
    assert timeout["status"] == "TIMEOUT"
    assert event.event_id in cluster.nodes["R1"].store.ids()
    retry, = complete(cluster, cluster.score(event, "R2"))
    assert retry["status"] == "OK" and retry["duplicate"]
    converge(cluster, *BASE)
    assert rankings(cluster, *BASE) == [[("Lin", 30)]] * 3
    return "R1 已落盘，但客户端超时；原事件改投 R2 得到 duplicate=true，总分仍为 30。"


# Predictions are printed before the simulator runs each experiment.
SCENARIOS = {
    "stale": ("成功写入不等待全部副本，R2 可能先给出旧榜首。", stale),
    "crash": ("掉一个副本时可写入其他副本，恢复后补数据。", crash),
    "partition": ("分区两侧可记分，跨区 CAS 超时，恢复后合并。", partition),
    "duplicate": ("复制同一消息三次，积分只累加一次。", duplicate),
    "reorder": ("旧事件末尾才到，仍应加入已经存在的新事件。", reorder),
    "restart": ("内存缓存随宕机清除，持久化事件可重建榜单。", restart),
    "migration": ("迁移未完成时不能接入，重启后从已落盘位置补齐。", migration),
    "hot": ("热点请求分到四个逻辑分片，聚合后玩家积分保持正确。", hot),
    "cas": ("两个客户端同时用版本 0 领取同一奖励，只有一个能获奖。", cas),
    "clock": ("墙上时钟倒退不影响并集合并与消息调度。", clock),
    "lost": ("客户端超时可能发生在落盘之后，重试同一事件不会多算。", lost),
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", nargs="?", default="all", choices=("all", *SCENARIOS))
    parser.add_argument("--trace-dir", type=Path, help="write one JSONL event trace per scenario")
    parser.add_argument("--pause", action="store_true", help="pause after each prediction")
    options = parser.parse_args()
    cases = SCENARIOS if options.scenario == "all" else (options.scenario,)
    if options.trace_dir:
        options.trace_dir.mkdir(parents=True, exist_ok=True)
    for name in cases:
        prediction, experiment = SCENARIOS[name]
        print(f"[{name}] 预测：{prediction}", flush=True)
        if options.pause:
            input("按回车注入故障或开始负载实验。")
        with TemporaryDirectory(prefix=f"leaderboard-{name}-") as directory:
            cluster = Cluster(directory)
            try:
                observed = experiment(cluster)
            finally:
                cluster.close()
                if options.trace_dir:
                    path = options.trace_dir / f"{name}.jsonl"
                    path.write_text("".join(json.dumps(row, ensure_ascii=False) + "\n"
                                            for row in cluster.sim.trace), encoding="utf-8")
        print(f"[{name}] 实际：{observed} [PASS]")
    print(f"通过 {len(cases)}/{len(cases)} 项。")


if __name__ == "__main__":
    main()
