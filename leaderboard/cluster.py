"""Three writers, asynchronous replication, and one optional joining replica."""
from collections import defaultdict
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
        self.cas_ready = True
        self.bonus_synced = set()
        self.start()

    @property
    def alive(self):
        return self.store is not None

    def start(self):
        assert not self.alive
        fresh = not self.path.exists()
        recovering = (self.name == HOME and self.generation > 0
                      and fresh and self.cluster.bonus_recovery)
        self.store = Store(self.path)
        self.cache = None
        self.cas_ready = not recovering
        self.bonus_synced = set()
        self.generation += 1
        self.sim.record("start", node=self.name, events=len(self.store.ids()),
                        cache="empty", cas_ready=self.cas_ready)
        self.sim.later(100, self.repair, self.generation)
        if recovering:
            self.sim.record("bonus_sync_start", node=self.name)
            self.request_bonus_sync()

    def request_bonus_sync(self):
        for peer in BASE:
            if peer != self.name and peer not in self.bonus_synced:
                self.sim.send(self.name, peer, "bonus_sync")

    def crash(self):
        self.store.close()
        self.store = None
        self.cache = None
        self.sim.record("crash", node=self.name)

    def lose_disk(self):
        """Destroy this simulator replica's database and leave the node offline."""
        self.crash()
        self.path.unlink()
        self.sim.record("disk_loss", node=self.name)

    def close(self):
        if self.alive:
            self.store.close()
            self.store = None

    def top(self):
        if self.cache is None:
            self.cache = self.store.top()
        return self.cache.copy()

    def persist(self, events, source, *, transport="client"):
        added = self.store.merge(events)
        if added:
            self.cache = None
        applied = {event.event_id for event in added}
        for event in events:
            inserted = event.event_id in applied
            applied.discard(event.event_id)
            self.sim.record("persist" if inserted else "dedup",
                            node=self.name, source=source, player=event.player, points=event.points,
                            id=event.event_id, lane=event.lane, transport=transport)
        return added

    def fanout(self, events, acknowledge=None):
        for name in self.cluster.nodes:
            if name != self.name and events and self.cluster.nodes[name].serving:
                self.sim.send(self.name, name, "push", events=tuple(events),
                              acknowledge=acknowledge if name in BASE else None)

    def repair(self, generation):
        if not self.alive or generation != self.generation:
            return
        if not self.cas_ready:
            self.request_bonus_sync()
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
            self.persist(message.data["events"], message.source, transport=message.kind)
            acknowledge = message.data.get("acknowledge")
            if acknowledge is not None:
                # A received copy can vote only after its SQLite transaction has returned.
                self.sim.send(self.name, message.source, "write_ack", accept=acknowledge)
        elif message.kind == "digest":
            data = message.data
            missing = self.store.missing(data["known"], data["limit"])
            if missing:
                self.sim.send(self.name, message.source, "backfill", events=missing)
        elif message.kind == "bonus_sync":
            self.sim.send(self.name, message.source, "bonus_sync_reply",
                          events=self.store.bonus_events())
        elif message.kind == "bonus_sync_reply":
            if self.cas_ready:
                return
            self.persist(message.data["events"], message.source, transport="bonus_sync")
            self.bonus_synced.add(message.source)
            if self.bonus_synced >= set(BASE) - {self.name}:
                self.store.rebuild_bonus()
                self.cache = None
                self.cas_ready = True
                self.sim.record("cas_ready", node=self.name,
                                bonus_events=len(self.store.bonus_events()))
        elif message.kind == "cas":
            self.cas(*message.data["args"], done=lambda result: self.sim.send(
                self.name, message.source, "cas_reply",
                result=result, reply=message.data["reply"]))
        elif message.kind == "cas_reply":
            message.data["reply"](message.data["result"])
        elif message.kind == "write_ack":
            message.data["accept"](message.source, None)
        elif message.kind == "read_request":
            self.sim.send(self.name, message.source, "read_reply", accept=message.data["accept"],
                          snapshot=self.store.events())
        elif message.kind == "read_reply":
            message.data["accept"](message.source, message.data["snapshot"])

    def cas(self, player, offer, expected, request, done):
        assert self.name == HOME
        if not self.cas_ready:
            self.sim.record("cas_not_ready", node=self.name, request=request)
            done({"status": "NOT_READY"})
            return
        result, score = self.store.claim(player, offer, expected, request,
                                         compare_version=self.cluster.compare_bonus_version)
        self.sim.record("cas_decision", node=self.name, request=request, **result)
        if score is None:
            done(result)
            return
        if not result["replayed"]:
            self.cache = None
            self.sim.record("bonus_persist", node=self.name, id=score.event_id, player=player,
                            points=score.points, lane=score.lane)
        acknowledge = self.cluster.collect_quorum(
            self, "bonus_write", request, self.cluster.bonus_quorum,
            lambda _: done(result), id=score.event_id)
        acknowledge(self.name, None)
        self.fanout([score], acknowledge)


class Cluster:
    def __init__(self, directory, *, repair=True, write_quorum=1, read_quorum=None,
                 compare_bonus_version=True, bonus_recovery=True):
        read_quorum = write_quorum if read_quorum is None else read_quorum
        for threshold in (write_quorum, read_quorum):
            if type(threshold) is not int or not 1 <= threshold <= len(BASE):
                raise ValueError("quorum must be an integer within the fixed voter count")
        self.directory = Path(directory)
        self.sim = Simulation()
        self.nodes = self.sim.nodes
        self.repair_enabled = repair
        self.write_quorum = write_quorum
        self.read_quorum = read_quorum
        self.compare_bonus_version = compare_bonus_version
        self.bonus_recovery = bonus_recovery
        self.bonus_quorum = 2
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
            if call.result is not None:
                return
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

    def collect_quorum(self, coordinator, kind, request, threshold, finish, **trace_fields):
        """Return a per-attempt collector for distinct responses in the fixed voter set."""
        generation = coordinator.generation
        responses = {}

        def accept(replica, snapshot):
            if (not coordinator.alive or coordinator.generation != generation
                    or len(responses) >= threshold or replica not in BASE
                    or replica in responses):
                return
            responses[replica] = snapshot
            self.sim.record(f"{kind}_vote", node=coordinator.name, request=request, replica=replica,
                            **trace_fields)
            if len(responses) == threshold:
                self.sim.record(f"{kind}_quorum_met", node=coordinator.name, request=request,
                                quorum=threshold, replicas=sorted(responses), **trace_fields)
                finish(responses)

        return accept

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

            def confirmed(_):
                reply({"status": "OK", "duplicate": not added})

            acknowledge = self.collect_quorum(target, "write", event.nonce, self.write_quorum,
                                               confirmed, id=event.event_id)
            if target.name in BASE:
                acknowledge(target.name, None)
            # Re-sending on retry can accelerate recovery and obtain new confirmations.
            target.fanout([event], acknowledge if self.write_quorum > 1 or target.name not in BASE
                          else None)

        return self.request(node, event.nonce, operation, lose_reply=lose_reply)

    def claim(self, ingress, player, offer, expected, request):
        if (type(expected) is not int or expected != 0
                or any(not isinstance(value, str) or not value for value in (player, offer, request))):
            raise ValueError("single-use bonus requires version 0 and nonempty identifiers")

        def operation(node, reply):
            args = (player, offer, expected, request)
            if node.name == HOME:
                node.cas(*args, done=reply)
            else:
                self.sim.send(node.name, HOME, "cas", args=args, reply=reply)

        return self.request(ingress, request, operation)

    def read(self, node):
        def operation(replica, reply):
            if self.read_quorum == 1 and replica.name in BASE:
                self.sim.record("read_quorum_met", node=node, request="top", quorum=1,
                                replicas=[node])
                reply({"status": "OK", "ranking": replica.top()})
                return

            def merged(snapshots):
                totals = defaultdict(int)
                events = {score.event_id: score for snapshot in snapshots.values()
                          for score in snapshot}
                for score in events.values():
                    totals[score.player] += score.points
                ranking = sorted(totals.items(), key=lambda row: (-row[1], row[0]))
                reply({"status": "OK", "ranking": ranking})

            accept = self.collect_quorum(replica, "read", "top", self.read_quorum, merged)
            if node in BASE:
                accept(node, replica.store.events())
            for peer in BASE:
                if peer != node:
                    self.sim.send(node, peer, "read_request", accept=accept)

        return self.request(node, "top", operation)
