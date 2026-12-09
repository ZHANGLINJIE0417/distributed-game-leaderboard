"""Interactive multi-player leaderboard demonstration."""
import argparse
from tempfile import TemporaryDirectory

from .cluster import BASE, Cluster
from .demo import complete, converge
from .store import Score


STARTING_SCORES = (("Lin", 120), ("Qiao", 100), ("Wang", 80), ("Chen", 60), ("Zhao", 40))


def show(cluster, title):
    boards = {name: [tuple(row) for row in cluster.nodes[name].top()] for name in BASE}
    print(f"\n== {title}  (模拟时间 {cluster.sim.now} ms) ==")
    print("#   " + "".join(f"{name:<16}" for name in BASE).rstrip())
    rows = min(5, max((len(board) for board in boards.values()), default=0))
    for idx in range(rows):
        cells = []
        for name in BASE:
            text = f"{boards[name][idx][0]} {boards[name][idx][1]}" if idx < len(boards[name]) else ""
            cells.append(f"{text:<16}")
        print(f"{idx + 1:<4}" + "".join(cells).rstrip())
    if boards["R1"] == boards["R2"] == boards["R3"]:
        print("[一致] 三台服务器排行榜相同")
    else:
        diff = [name for name in BASE[1:] if boards[name] != boards["R1"]]
        print(f"[不一致] {'、'.join(diff)} 与 R1 不同（这些服务器还没收到全部更新，读到的是旧排名）")
    return boards


def run_demo(*, do_pause=False):
    def pause():
        if do_pause:
            input("按回车继续…")

    expected = {}
    seq = 0

    def next_nonce():
        nonlocal seq
        seq += 1
        return f"m{seq}"

    def play(cluster, player, points, node):
        event = Score(player, next_nonce(), points)
        res, = complete(cluster, cluster.score(event, node))
        assert res["status"] == "OK"
        expected[player] = expected.get(player, 0) + points
        return event

    with TemporaryDirectory(prefix="leaderboard-board-") as tmpdir:
        cluster = Cluster(tmpdir, write_quorum=1, read_quorum=1)
        try:
            print("阶段 0：写入 5 位玩家的初始积分并等待三台服务器同步。")
            for player, pts in STARTING_SCORES:
                play(cluster, player, pts, "R1")
            converge(cluster, *BASE)
            show(cluster, "初始排行榜")
            pause()

            print("\n阶段 1：模拟 R2 复制延迟，观察 R1 刚写完时 R2 读到旧排名，同步后一致。")
            delay_r2 = lambda m: [500] if m.target == "R2" and m.kind in ("push", "backfill") else None
            cluster.sim.fault_rules.append(delay_r2)
            play(cluster, "Wang", 60, "R1")
            play(cluster, "Chen", 45, "R1")
            boards = show(cluster, "R1 刚写完")
            assert boards["R2"] != boards["R1"] and boards["R3"] == boards["R1"]
            pause()

            cluster.sim.fault_rules.remove(delay_r2)
            converge(cluster, *BASE)
            boards = show(cluster, "同步完成后")
            assert boards["R1"] == boards["R2"] == boards["R3"]
            pause()

            print("\n阶段 2：将 R1 与 R2/R3 网络分区，两边各自记分，恢复后自动合并。")
            cluster.sim.partition({"R1"}, {"R2", "R3"})
            play(cluster, "Zhao", 90, "R1")
            play(cluster, "Qiao", 50, "R2")
            boards = show(cluster, "分区中")
            assert boards["R1"] != boards["R2"]
            pause()

            cluster.sim.heal()
            converge(cluster, *BASE)
            boards = show(cluster, "网络恢复后")
            assert boards["R1"] == boards["R2"] == boards["R3"]
            pause()

            print("\n阶段 3：热点玩家 Lin 集中提交 20 局积分，按分片分散入口接收并最终一致。")
            others = ("Qiao", "Wang", "Chen", "Zhao")
            events = [Score("Lin", next_nonce(), 5) for _ in range(20)]
            events += [Score(others[i % 4], next_nonce(), 2) for i in range(20)]
            lin_ids = {ev.event_id for ev in events if ev.player == "Lin"}
            calls = [cluster.score(ev) for ev in events]
            results = complete(cluster, *calls)
            assert all(res["status"] == "OK" for res in results)
            for ev in events:
                expected[ev.player] = expected.get(ev.player, 0) + ev.points
            converge(cluster, *BASE)

            counts = {name: 0 for name in BASE}
            for row in cluster.sim.trace:
                if row["event"] == "persist" and row["source"] == "client" and row["id"] in lin_ids:
                    counts[row["node"]] += 1
            print(f"热点玩家 Lin 的 20 条积分由 R1:{counts['R1']} R2:{counts['R2']} R3:{counts['R3']} 接收")
            assert sum(1 for name in BASE if counts[name] > 0) > 1
            show(cluster, "热点写入后")

            want = sorted(expected.items(), key=lambda r: (-r[1], r[0]))
            for name in BASE:
                assert [tuple(row) for row in cluster.nodes[name].top()] == want
            print("\n演示结束：所有服务器最终排行榜一致。")
        finally:
            cluster.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pause", action="store_true", help="pause between stages")
    args = parser.parse_args()
    run_demo(do_pause=args.pause)


if __name__ == "__main__":
    main()
