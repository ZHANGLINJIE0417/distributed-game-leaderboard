"""Reproduce course scenarios. Every observation is backed by an assertion and trace."""
import argparse
from hashlib import sha256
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


def trace_row(cluster, event, **fields):
    return next(row for row in cluster.sim.trace if row["event"] == event
                and all(row.get(key) == value for key, value in fields.items()))


def stale(cluster):
    seed(cluster, Score("Lin", "lin-1", 90), Score("Qiao", "qiao-1", 100))
    if cluster.read_quorum == 2:
        cluster.repair_enabled = False
    cluster.sim.fault_rules.append(
        lambda m: {"R2": [160 if cluster.read_quorum == 2 else 60], "R3": [40]}.get(m.target)
        if m.kind == "push" else None)
    ack, = complete(cluster, cluster.score(Score("Lin", "lin-2", 30), "R1"))
    assert ack["status"] == "OK"
    confirmed = trace_row(cluster, "write_quorum_met", request="lin-2")
    assert len(confirmed["replicas"]) == cluster.write_quorum
    assert cluster.nodes["R2"].top() == [("Qiao", 100), ("Lin", 90)]
    old, = rankings(cluster, "R2")
    if cluster.read_quorum == 2:
        assert old == [("Lin", 120), ("Qiao", 100)]
        return "R2 本地仍以 Qiao 100 为榜首。两副本读合并后返回 Lin 120。"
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


def partition_steps(cluster):
    cluster.sim.partition({"R1"}, {"R2", "R3"})
    cluster.sim.fault_rules.append(
        lambda m: [10, 11, 12] if (m.source, m.target, m.kind) == ("R2", "R3", "push") else None)
    first = cluster.score(Score("Lin", "west", 20), "R1")
    second = cluster.score(Score("Lin", "east", 35), "R2")
    blocked_cas = cluster.claim("R2", "Lin", "day-1", 0, "blocked")
    west_status = "OK" if cluster.write_quorum == 1 else "TIMEOUT"
    assert [item["status"] for item in complete(cluster, first, second, blocked_cas)] == [
        west_status, "OK", "TIMEOUT"]
    assert {row["kind"] for row in cluster.sim.trace if row["event"] == "link_drop"} >= {
        "push", "cas"}
    east_copies = [row["event"] for row in cluster.sim.trace if row.get("node") == "R3"
                   and row.get("points") == 35 and row.get("source") == "R2"]
    assert east_copies == ["persist", "dedup", "dedup"]
    left, right = complete(cluster, cluster.read("R1"), cluster.read("R2"))
    if cluster.read_quorum == 2:
        assert left["status"] == "TIMEOUT"
        assert right["ranking"] == [("Lin", 35)]
    else:
        assert (left["ranking"], right["ranking"]) == ([("Lin", 20)], [("Lin", 35)])
    yield "partitioned"
    cluster.sim.heal()
    converge(cluster, *BASE)
    assert rankings(cluster, *BASE) == [[("Lin", 55)]] * 3
    yield "healed"
    return (f"分区期间 R1 写入 {west_status}，R2 写入 OK。区内三发只计一次，"
            "跨区 CAS 超时。网络恢复后榜单均为 55。")


def finish_steps(steps):
    while True:
        try:
            next(steps)
        except StopIteration as finished:
            return finished.value


def partition(cluster):
    return finish_steps(partition_steps(cluster))


def quorum_partition_steps(cluster):
    summary = yield from partition_steps(cluster)
    quorum = cluster.write_quorum
    right = trace_row(cluster, "read_quorum_met", node="R2", replicas=["R2", "R3"])
    if quorum == 1:
        west = trace_row(cluster, "write_quorum_met", request="west")
        assert set(west["replicas"]).isdisjoint(right["replicas"])
        separation = (f"seq {west['seq']} / {right['seq']}，写集合 R1 与读集合 R2/R3 完全错开")
    else:
        west = trace_row(cluster, "client_timeout", request="west")
        east = trace_row(cluster, "write_quorum_met", request="east", replicas=["R2", "R3"])
        assert not any(row["event"] == "write_quorum_met" and row.get("request") == "west"
                       for row in cluster.sim.trace)
        separation = (f"seq {west['seq']} / {east['seq']} / {right['seq']}，"
                      "R1 单点写超时，R2/R3 完成写入及合并读取")

    # The same delays are used for both thresholds. R1's disk fails after the
    # client sees OK. A subsequent partition drops any copy still in flight.
    event = Score("Lin", "disk-loss-write", 10)
    cluster.sim.fault_rules.append(
        lambda m: {"R2": [50], "R3": [150]}.get(m.target)
        if m.kind == "push" and event in m.data["events"] else None)
    ack, = complete(cluster, cluster.score(event, "R1"))
    assert ack["status"] == "OK"
    written = trace_row(cluster, "write_quorum_met", request=event.nonce)
    assert written["replicas"] == list(BASE[:quorum])
    yield "confirmed"
    cluster.sim.partition({"R1"}, {"R2", "R3"})
    cluster.nodes["R1"].lose_disk()
    loss = trace_row(cluster, "disk_loss", node="R1")
    remaining = 55 if quorum == 1 else 65
    assert rankings(cluster, "R2")[0] == [("Lin", remaining)]
    yield "disk-lost"
    cluster.sim.run(200)
    cluster.nodes["R1"].start()
    cluster.sim.heal()
    converge(cluster, *BASE)
    assert rankings(cluster, *BASE) == [[("Lin", remaining)]] * 3
    assert (event.event_id in cluster.nodes["R1"].store.ids()) == (quorum == 2)
    yield "recovered"
    return (f"{summary}{separation}。加 10 分确认 seq {written['seq']}，R1 丢盘 "
            f"seq {loss['seq']}，重建后三份均为 {remaining} 分。")


def quorum_partition(cluster):
    return finish_steps(quorum_partition_steps(cluster))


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


def deliver_out_of_order(cluster, *, repair):
    # The repair-off control isolates direct push so the delayed message cannot
    # arrive via another route. Normal operation keeps anti-entropy enabled.
    cluster.repair_enabled = repair
    old = Score("Lin", "old", 20)
    cluster.sim.fault_rules.append(lambda m: [10_000] if m.target == "R2"
                                   and m.kind == "push" and old in m.data["events"] else None)
    complete(cluster, cluster.score(old, "R1"))
    complete(cluster, cluster.score(Score("Lin", "new", 35), "R1"))
    replica = cluster.nodes["R2"]
    assert replica.top() == [("Lin", 35)]
    cluster.sim.record("local_ranking", node="R2", ranking=replica.top())
    cluster.sim.run(10_010 - cluster.sim.now)
    assert replica.top() == [("Lin", 55)]
    delivered = trace_row(cluster, "delayed_delivery", target="R2")
    assert delivered["ms"] == 10_010
    applied = trace_row(cluster, "persist", id=old.event_id, node="R2")
    if repair:
        assert applied["transport"] == "backfill" and applied["ms"] < delivered["ms"]
        duplicate = trace_row(cluster, "dedup", id=old.event_id, node="R2", transport="push")
        assert duplicate["ms"] == delivered["ms"]
        return (f"补齐开启，旧事件在 {applied['ms']} ms 经 backfill 落盘（seq "
                f"{applied['seq']}），直推在 10010 ms 去重（seq {duplicate['seq']}）。总分 55。")
    assert applied["transport"] == "push" and applied["ms"] == delivered["ms"]
    return (f"补齐暂停以隔离直推。R2 先见 35，旧直推延迟 10 秒后到达（seq "
            f"{delivered['seq']}），落盘 seq {applied['seq']} 后合计 55。")


def reorder(cluster):
    return deliver_out_of_order(cluster, repair=False)


def reorder_with_repair(cluster):
    return deliver_out_of_order(cluster, repair=True)


def restart(cluster):
    # In the one-copy mode, make sure peers have not received the event before crash.
    if cluster.write_quorum == 2:
        seed(cluster, Score("Lin", "recover", 40))
    cluster.sim.partition({"R1"}, {"R2", "R3"})
    if cluster.write_quorum == 1:
        ack, = complete(cluster, cluster.score(Score("Lin", "recover", 40), "R1"))
        assert ack["status"] == "OK"
        assert trace_row(cluster, "write_quorum_met", request="recover")["replicas"] == ["R1"]
    node = cluster.nodes["R1"]
    assert node.top() == [("Lin", 40)]
    assert node.cache is not None
    node.crash()
    assert node.cache is None
    node.start()
    assert node.cache is None
    assert node.top() == [("Lin", 40)]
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
    copies = [len(cluster.nodes[name].store.ids()) for name in BASE]
    assert copies == [100, 100, 100]
    player_lane = int(sha256("Hot".encode()).hexdigest()[:8], 16) % LANES
    owner = OWNERS[player_lane]
    assert max(nodes) < 50
    cluster.sim.record("hot_distribution", ingress_by_lane=lanes, ingress_by_replica=nodes,
                       stored_per_replica=copies, queried_replica="R3", hot_score=50,
                       player_sharding_owner=owner)
    return (f"热点 50/100，四 lane 首写 {lanes}，R1/R2/R3 首写 {nodes}，Hot 总分 50。"
            f"若按玩家名分片，50 次全部落在 {owner}。三副本各全量存储 {copies}，读榜需全量聚合，未测读负载。")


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


def cas_home_down(cluster):
    home = cluster.nodes["R1"]
    home.crash()
    started = cluster.sim.now
    args = ("Lin", "weekend", 0, "retry-after-crash")
    claim = cluster.claim("R2", *args)
    match = cluster.score(Score("Lin", "match-during-crash", 15), "R2")
    expired, saved = complete(cluster, claim, match)
    assert (expired["status"], saved["status"]) == ("TIMEOUT", "OK")
    timeout = trace_row(cluster, "client_timeout", request=args[-1])
    assert timeout["ms"] - started == 100
    assert not any(row["event"] == "cas_decision" for row in cluster.sim.trace)
    home.start()
    retried, = complete(cluster, cluster.claim("R2", *args))
    replayed, = complete(cluster, cluster.claim("R2", *args))
    assert retried == {"status": "OK", "version": 1, "replayed": False}
    assert replayed == {"status": "OK", "version": 1, "replayed": True}
    decision = trace_row(cluster, "cas_decision", request=args[-1], status="OK")
    converge(cluster, *BASE)
    assert rankings(cluster, "R3")[0] == [("Lin", 65)]
    return (f"R1 宕机时积分写入仍成功，领奖在 100 ms 超时（seq {timeout['seq']}）。"
            f"恢复后用原请求号重试成功（seq {decision['seq']}），再次重试复用回执，总分 65。")


def cas_without_version(cluster):
    first = cluster.claim("R2", "Lin", "weekend", 0, "claim-a")
    second = cluster.claim("R3", "Lin", "weekend", 0, "claim-b")
    results = complete(cluster, first, second)
    assert [row["status"] for row in results] == ["OK", "OK"]
    assert [row["version"] for row in results] == [1, 2]
    converge(cluster, *BASE)
    assert rankings(cluster, *BASE) == [[("Lin", 100)]] * 3
    first_decision = trace_row(cluster, "cas_decision", request="claim-a")
    second_decision = trace_row(cluster, "cas_decision", request="claim-b")
    return (f"去掉版本比较，两条领取请求都 OK（seq {first_decision['seq']} 和 "
            f"{second_decision['seq']}），版本依次为 1、2，实际共发 100 分。")


def cas_disk_loss(cluster):
    first, = complete(cluster, cluster.claim("R2", "Lin", "weekend", 0, "claim-a"))
    assert first == {"status": "OK", "version": 1, "replayed": False}
    assert len(trace_row(cluster, "bonus_write_quorum_met", request="claim-a")["replicas"]) == 2
    converge(cluster, *BASE)
    cluster.nodes["R3"].crash()
    home = cluster.nodes["R1"]
    home.lose_disk()
    home.start()
    blocked, = complete(cluster, cluster.claim("R2", "Lin", "weekend", 0, "claim-b"))
    if cluster.bonus_recovery:
        assert blocked == {"status": "NOT_READY"}
        cluster.nodes["R3"].start()
        cluster.sim.until(lambda: home.cas_ready)
        ready = trace_row(cluster, "cas_ready", node="R1")
        mismatch, = complete(cluster, cluster.claim("R2", "Lin", "weekend", 0, "claim-b"))
        assert mismatch["status"] == "CAS_MISMATCH"
        replay, = complete(cluster, cluster.claim("R2", "Lin", "weekend", 0, "claim-a"))
        assert replay["status"] == "OK" and replay["replayed"]
        converge(cluster, *BASE)
        assert rankings(cluster, *BASE) == [[("Lin", 50)]] * 3
        return (f"R1 丢盘后先向 R2、R3 拉取领奖记录；R3 宕机期间领奖返回 NOT_READY，"
                f"R3 恢复后 seq {ready['seq']} 恢复服务，新请求 CAS_MISMATCH，原请求复用回执，总分 50。")
    assert blocked["status"] == "OK"
    cluster.nodes["R3"].start()
    converge(cluster, *BASE)
    assert rankings(cluster, *BASE) == [[("Lin", 100)]] * 3
    return "关闭恢复同步后，丢盘的 R1 忘记已领奖记录，第二个请求也成功，重复发放共 100 分。"


def quorum_ack_loss(cluster):
    def drop_acks(message):
        return [] if message.kind == "write_ack" else None

    cluster.sim.fault_rules.append(drop_acks)
    event = Score("Lin", "lost-ack", 30)
    timeout, = complete(cluster, cluster.score(event, "R1"))
    assert timeout["status"] == "TIMEOUT"
    assert all(event.event_id in node.store.ids() for node in cluster.nodes.values())
    timed_out = trace_row(cluster, "client_timeout", request=event.nonce)
    assert not any(row["event"] == "write_quorum_met" for row in cluster.sim.trace)
    cluster.sim.fault_rules.remove(drop_acks)
    retry, = complete(cluster, cluster.score(event, "R1"))
    assert retry == {"status": "OK", "duplicate": True}
    confirmed = trace_row(cluster, "write_quorum_met", request=event.nonce)
    assert len(confirmed["replicas"]) == 2
    assert rankings(cluster, "R2")[0] == [("Lin", 30)]

    # Leave each copy with one unique event and the common 30-point event.
    cluster.sim.fault_rules.append(
        lambda message: [] if message.kind in ("push", "backfill") else None)
    left = cluster.score(Score("Lin", "merge-left", 10), "R1")
    right = cluster.score(Score("Lin", "merge-right", 20), "R2")
    assert [row["status"] for row in complete(cluster, left, right)] == ["TIMEOUT"] * 2
    assert cluster.nodes["R1"].top() == [("Lin", 40)]
    assert cluster.nodes["R2"].top() == [("Lin", 50)]
    assert rankings(cluster, "R1")[0] == [("Lin", 60)]
    merged = trace_row(cluster, "read_quorum_met", node="R1", replicas=["R1", "R2"])
    return (f"三份已落盘，复制确认丢失导致超时（seq {timed_out['seq']}）。"
            f"同一事件重试收齐确认（seq {confirmed['seq']}），总分 30。"
            f"互补快照 40 和 50 按事件 ID 去重合并成 60（seq {merged['seq']}）。")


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
    return (f"墙钟倒退 60 秒，新写入的 wall_ms={writes[1]['wall_ms']} 小于旧写入的 "
            f"{writes[0]['wall_ms']}，单调 ms 仍递增。事件并集合计 40，CAS 使用行版本。")


def clock_lww(cluster):
    registers = {}

    def lww_write(node, total):
        ts = cluster.sim.now + cluster.sim.wall_offset
        registers[node] = (total, ts)
        cluster.sim.record("lww_write", node=node, total=total, wall_ms=ts)
        return ts

    ts_old = lww_write("R1", 15)
    cluster.sim.run(10)
    cluster.sim.wall_offset -= 60_000
    cluster.sim.record("wall_clock_shift", adjustment_ms=-60_000)
    ts_new = lww_write("R2", 40)
    winner_total, _ = max(registers.values(), key=lambda item: item[1])
    assert winner_total == 15
    complete(cluster, cluster.score(Score("Lin", "lww-a", 15), "R1"),
             cluster.score(Score("Lin", "lww-b", 25), "R2"))
    converge(cluster, *BASE)
    assert rankings(cluster, *BASE) == [[("Lin", 40)]] * 3
    return (f"按墙钟 LWW 比较：前写总分 15（wall_ms={ts_old}）大于回拨后的后写总分 40"
            f"（wall_ms={ts_new}），LWW 保留 15、丢掉 +25；事件并集仍合并为 40。")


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
    "stale": ("异步复制期间 R2 本地可能给出旧榜首，两副本读可合并复制进度。", stale),
    "crash": ("掉一个副本时可写入其他副本，恢复后补数据。", crash),
    "partition": ("能满足写门槛的分区可记分，跨区 CAS 超时，恢复后合并。", partition),
    "duplicate": ("复制同一消息三次，积分只累加一次。", duplicate),
    "reorder": ("旧事件末尾才到，仍应加入已经存在的新事件。", reorder),
    "reorder-repair": ("保持补齐开启，摘要路径先送达旧事件，晚到的直推被去重。", reorder_with_repair),
    "restart": ("内存缓存随宕机清除，持久化事件可重建榜单。", restart),
    "migration": ("迁移未完成时不能接入，重启后从已落盘位置补齐。", migration),
    "hot": ("热点请求分到四个逻辑分片，聚合后玩家积分保持正确。", hot),
    "cas": ("两个客户端同时用版本 0 领取同一奖励，只有一个能获奖。", cas),
    "cas-r1-down": ("R1 宕机时普通积分仍可写，领奖超时，恢复后同请求号可重试。", cas_home_down),
    "cas-no-version": ("反例中去掉版本条件，两个不同请求都成功，重复发放 100 分。", cas_without_version),
    "cas-disk-loss": ("R1 丢盘后必须先从 R2、R3 恢复领奖记录才能再处理 CAS，奖励不会发两次。", cas_disk_loss),
    "cas-disk-loss-unsafe": ("反例：关闭恢复同步，丢盘的 R1 会再次发奖，共 100 分。", cas_disk_loss),
    "clock": ("墙上时钟倒退不影响并集合并与消息调度。", clock),
    "clock-lww": ("反例：若按墙钟做最后写入胜出，时钟回拨后新写入会被当成旧值丢掉。", clock_lww),
    "lost": ("客户端超时可能发生在落盘之后，重试同一事件不会多算。", lost),
    "quorum-w1": ("固定读两副本，单副本确认与读集合可以完全错开，唯一新副本丢盘后丢分。", quorum_partition),
    "quorum-w2": ("固定读两副本，孤立 R1 无法确认，双副本确认的写入能抵抗一次丢盘。", quorum_partition),
    "quorum-ack-loss": ("写入需要真实确认消息，远端已落盘但确认丢失仍会超时。", quorum_ack_loss),
}

QUORUM_PROFILES = {"quorum-w1": 1, "quorum-w2": 2, "quorum-ack-loss": 2}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", nargs="?", default="all", choices=("all", *SCENARIOS))
    parser.add_argument("--trace-dir", type=Path, help="write one JSONL event trace per scenario")
    parser.add_argument("--pause", action="store_true", help="pause after each prediction")
    parser.add_argument("--quorum", type=int, choices=(1, 2),
                        help="override match write quorum and read two fixed voters")
    options = parser.parse_args()
    scenario = options.scenario
    if scenario == "partition" and options.quorum is not None:
        scenario = f"quorum-w{options.quorum}"
    if scenario in QUORUM_PROFILES and options.quorum not in (None, QUORUM_PROFILES[scenario]):
        parser.error(f"{scenario} requires --quorum {QUORUM_PROFILES[scenario]}")
    cases = SCENARIOS if scenario == "all" else (scenario,)
    if options.trace_dir:
        options.trace_dir.mkdir(parents=True, exist_ok=True)
    for name in cases:
        prediction, experiment = SCENARIOS[name]
        print(f"[{name}] 预测：{prediction}", flush=True)
        if options.pause:
            input("按回车注入故障或开始负载实验。")
        with TemporaryDirectory(prefix=f"leaderboard-{name}-") as directory:
            write_quorum = QUORUM_PROFILES.get(name, options.quorum or 1)
            read_quorum = 2 if name in QUORUM_PROFILES or options.quorum is not None else 1
            cluster = Cluster(directory, write_quorum=write_quorum, read_quorum=read_quorum,
                              compare_bonus_version=name != "cas-no-version",
                              bonus_recovery=name != "cas-disk-loss-unsafe")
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
