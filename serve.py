"""Run the course leaderboard demo on the local computer."""
import argparse
import json
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Timer
from urllib.parse import urlsplit
import webbrowser

from leaderboard.board import STARTING_SCORES
from leaderboard.cluster import BASE, Cluster
from leaderboard.demo import complete, converge, quorum_partition_steps, seed
from leaderboard.store import Score


WEB = Path(__file__).resolve().parent / "web"
ASSETS = {
    "/": ("index.html", "text/html"),
    "/app.css": ("app.css", "text/css"),
    "/app.js": ("app.js", "text/javascript"),
}
PHASES = ("ready", "partitioned", "healed", "confirmed", "disk-lost", "recovered")
PLAYERS = dict(STARTING_SCORES)
MAX_ACTIONS = 60


def replica_rankings(cluster):
    return [
        {
            "name": name,
            "alive": replica.alive,
            "ranking": replica.store.top() if replica.alive else None,
        }
        for name, replica in cluster.nodes.items()
    ]


def run_board(actions):
    if not isinstance(actions, list) or len(actions) > MAX_ACTIONS:
        raise ValueError("invalid number of board actions")
    with TemporaryDirectory(prefix="leaderboard-game-") as directory:
        cluster = Cluster(directory)
        try:
            seed(cluster, *(Score(player, f"board-seed-{player}", points) for player, points in STARTING_SCORES))
            # Delay direct pushes so the recorder can pause on different local
            # rankings. Periodic anti-entropy is still active.
            cluster.sim.fault_rules.append(lambda message: [300] if message.kind == "push" else None)
            for index, action in enumerate(actions):
                if action.get("kind") == "sync":
                    converge(cluster, *BASE)
                    continue
                player, points, ingress = action["player"], action["points"], action["ingress"]
                if (action.get("kind") != "score" or player not in PLAYERS or ingress not in BASE
                        or type(points) is not int or not 1 <= points <= 500):
                    raise ValueError("invalid match")
                event = Score(player, f"board-event-{index}", points)
                answer, = complete(cluster, cluster.score(event, ingress))
                assert answer["status"] == "OK"
            sets = {cluster.nodes[name].store.ids() for name in BASE}
            return {
                "ms": cluster.sim.now,
                "synced": len(sets) == 1,
                "replicas": replica_rankings(cluster),
            }
        finally:
            cluster.close()


def run_to_phase(quorum, step):
    """Run the original deterministic scenario up to one visible checkpoint."""
    with TemporaryDirectory(prefix="leaderboard-browser-") as directory:
        cluster = Cluster(directory, write_quorum=quorum, read_quorum=2)
        try:
            phases = quorum_partition_steps(cluster)
            phase = PHASES[0]
            for _ in range(step):
                phase = next(phases)
            assert phase == PHASES[step]
            return {
                "phase": phase,
                "step": step,
                "quorum": quorum,
                "ms": cluster.sim.now,
                "replicas": replica_rankings(cluster),
                "trace": cluster.sim.trace,
            }
        finally:
            cluster.close()


class DemoHandler(BaseHTTPRequestHandler):
    def send_content(self, status, data, content_type):
        self.send_response(status)
        self.send_header("Content-Type", content_type + "; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def send_json(self, status, value):
        self.send_content(status, json.dumps(value, ensure_ascii=False).encode("utf-8"), "application/json")

    def do_GET(self):
        asset = ASSETS.get(urlsplit(self.path).path)
        if asset is None:
            self.send_error(404)
            return
        filename, content_type = asset
        self.send_content(200, (WEB / filename).read_bytes(), content_type)

    def do_POST(self):
        route = urlsplit(self.path).path
        if route not in ("/api/experiment", "/api/board"):
            self.send_error(404)
            return
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 12_000:
                raise ValueError("body size")
            args = json.loads(self.rfile.read(size))
            if route == "/api/board":
                result = run_board(args["actions"])
            else:
                quorum, step = args["quorum"], args["step"]
                if type(quorum) is not int or quorum not in (1, 2) or type(step) is not int or not 0 <= step < len(PHASES):
                    raise ValueError("invalid experiment inputs")
                result = run_to_phase(quorum, step)
        except (ValueError, KeyError, TypeError, AttributeError):
            self.send_json(400, {"error": "实验参数无效。"})
            return
        except (AssertionError, RuntimeError, StopIteration) as error:
            self.log_error("Experiment checkpoint failed: %r", error)
            self.send_json(500, {"error": "实验未通过断言，请检查启动窗口。"})
            return
        self.send_json(200, result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", default=8765, type=int, help="use 0 to choose an available port")
    parser.add_argument("--open", action="store_true", help="open the page in the default browser")
    args = parser.parse_args()
    try:
        server = HTTPServer(("127.0.0.1", args.port), DemoHandler)
    except OSError:
        if args.port != 8765:
            raise
        server = HTTPServer(("127.0.0.1", 0), DemoHandler)

    with server:
        url = f"http://127.0.0.1:{server.server_port}/"
        print(f"Leaderboard demo: {url}\nKeep this window open. Ctrl+C stops the demo.", flush=True)
        if args.open:
            timer = Timer(0.2, webbrowser.open, args=(url,))
            timer.daemon = True
            timer.start()
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
