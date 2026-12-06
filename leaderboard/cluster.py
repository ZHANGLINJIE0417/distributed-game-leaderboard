"""Three writers, asynchronous replication, and one optional joining replica."""
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from .sim import Simulation
from .store import Score, Store

BASE = ("R1", "R2", "R3")
OWNERS = ("R1", "R2", "R3", "R1")
HOME = "R1"


@dataclass
class Call:
    result: Optional[dict] = None


class Replica:
    def __init__(self, cluster, name, serving=True):
        self.cluster, self.sim, self.name = cluster, cluster.sim, name
        self.path = cluster.directory / f"{name}.sqlite"
        self.serving = serving
        self.store = None
        self.cache = None
        self.generation = 0
        self.start()

    @property
    def alive(self):
        return self.store is not None

    def start(self):
        assert not self.alive
        self.store = Store(self.path)
        self.cache = None
        self.generation += 1
        self.sim.record("start", node=self.name, events=len(self.store.ids()), cache="empty")
        self.sim.later(100, self.repair, self.generation)

    def crash(self):
        self.store.close()
        self.store = None
        self.cache = None
        self.sim.record("crash", node=self.name)

    def close(self):
        if self.alive:
            self.store.close()
            self.store = None

    def top(self):
        if self.cache is None:
            self.cache = self.store.top()
        return self.cache.copy()

    def persist(self, events, source):
        added = self.store.merge(events)
        if added:
            self.cache = None
        applied = {event.event_id for event in added}
        for event in events:
            inserted = event.event_id in applied
            applied.discard(event.event_id)
            self.sim.record("persist" if inserted else "dedup",
                            node=self.name, source=source, player=event.player, points=event.points,
                            id=event.event_id, lane=event.lane)
        return added

    def fanout(self, events):
        for name in self.cluster.nodes:
            if name != self.name and events and self.cluster.nodes[name].serving:
                self.sim.send(self.name, name, "push", events=tuple(events))

    def repair(self, generation):
        if not self.alive or generation != self.generation:
            return
        if self.cluster.repair_enabled:
            peers = [node for node in self.cluster.nodes.values()
                     if node.name != self.name and node.serving]
            # A learner imports at most two records per round from the migration source.
            if not self.serving:
                peers = [self.cluster.nodes[HOME]]
            for peer in peers:
                self.sim.send(self.name, peer.name, "digest", known=self.store.ids(),
                              limit=16 if self.serving else 2)
        self.sim.later(100, self.repair, generation)

    def receive(self, message):
        if message.kind in ("push", "backfill"):
            self.persist(message.data["events"], message.source)
        elif message.kind == "digest":
            data = message.data
            missing = self.store.missing(data["known"], data["limit"])
            if missing:
                self.sim.send(self.name, message.source, "backfill", events=missing)
        elif message.kind == "cas":
            result = self.cas(*message.data["args"])
            self.sim.send(self.name, message.source, "cas_reply",
                          result=result, reply=message.data["reply"])
        elif message.kind == "cas_reply":
            message.data["reply"](message.data["result"])

    def cas(self, player, offer, expected, request):
        assert self.name == HOME
        result, score = self.store.claim(player, offer, expected, request)
        self.sim.record("cas_decision", node=self.name, request=request, **result)
        if score:
            self.cache = None
            self.sim.record("bonus_persist", node=self.name, id=score.event_id, player=player,
                            points=score.points, lane=score.lane)
            self.fanout([score])
        return result


class Cluster:
    def __init__(self, directory, *, repair=True):
        self.directory = Path(directory)
        self.sim = Simulation()
        self.nodes = self.sim.nodes
        self.repair_enabled = repair
        for name in BASE:
            self.nodes[name] = Replica(self, name)

    def close(self):
        for node in self.nodes.values():
            node.close()

    def join(self, name="R4"):
        assert name not in self.nodes
        self.nodes[name] = Replica(self, name, serving=False)
        return self.nodes[name]

    def activate(self, name):
        candidate = self.nodes[name]
        # This administrative step is executed while the simulation is quiescent.
        if not candidate.alive or any(
            not node.alive or node.store.ids() != candidate.store.ids()
            for node in self.nodes.values() if node.serving
        ):
            return False
        candidate.serving = True
        self.sim.record("activate", node=name, events=len(candidate.store.ids()))
        return True

    def request(self, node, name, operation, *, lose_reply=False):
        call = Call()

        def timeout():
            if call.result is None:
                call.result = {"status": "TIMEOUT"}
                self.sim.record("client_timeout", node=node, request=name)

        def deliver(result):
            if call.result is None:
                call.result = result
                self.sim.record("response_received", node=node, request=name, **result)

        def reply(result):
            if lose_reply:
                self.sim.record("client_reply_lost", node=node, request=name, **result)
            else:
                self.sim.record("response_sent", node=node, request=name, **result)
                self.sim.later(10, deliver, result)

        def dispatch():
            target = self.nodes[node]
            if not target.alive:
                return
            self.sim.record("request_received", node=node, request=name)
            if not target.serving:
                reply({"status": "NOT_SERVING"})
                return
            operation(target, reply)

        self.sim.record("request_sent", node=node, request=name)
        self.sim.later(10, dispatch)
        self.sim.later(100, timeout)
        return call

    def score(self, event, node=None, *, lose_reply=False):
        if (not isinstance(event.player, str) or not event.player
                or not isinstance(event.nonce, str) or not event.nonce
                or event.kind != "match" or type(event.points) is not int
                or not 1 <= event.points <= 10_000):
            raise ValueError("match event requires a player, nonce and integer points in 1..10000")
        preferred = OWNERS[event.lane]
        if node is None:
            node = preferred if self.nodes[preferred].alive else next(
                (name for name in BASE if self.nodes[name].alive), preferred)

        def operation(target, reply):
            added = target.persist([event], "client")
            replica_copies = [name for name, replica in self.nodes.items()
                              if replica.alive and event.event_id in replica.store.ids()]
            reply({"status": "OK", "duplicate": not added, "durable_at_reply": replica_copies})
            # Re-sending even on retry can accelerate a missing replica's recovery.
            target.fanout([event])

        return self.request(node, event.nonce, operation, lose_reply=lose_reply)

    def claim(self, ingress, player, offer, expected, request):
        if (type(expected) is not int or expected != 0
                or any(not isinstance(value, str) or not value for value in (player, offer, request))):
            raise ValueError("single-use bonus requires version 0 and nonempty identifiers")

        def operation(node, reply):
            args = (player, offer, expected, request)
            if node.name == HOME:
                reply(node.cas(*args))
            else:
                self.sim.send(node.name, HOME, "cas", args=args, reply=reply)

        return self.request(ingress, request, operation)

    def read(self, node):
        return self.request(node, "top", lambda replica, reply: reply(
            {"status": "OK", "ranking": replica.top()}))
