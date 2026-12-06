"""Message delivery and virtual-time fault injection."""
from dataclasses import dataclass
from heapq import heappop, heappush
from itertools import count


@dataclass(frozen=True)
class Message:
    source: str
    target: str
    kind: str
    data: dict


class Simulation:
    def __init__(self):
        self.now = 0
        self.wall_offset = 0
        self.sequence = count()
        self.queue = []
        self.nodes = {}
        self.blocked = set()
        self.trace = []
        self.fault_rules = []

    def record(self, event, **fields):
        self.trace.append({"seq": len(self.trace) + 1, "ms": self.now,
                           "wall_ms": self.now + self.wall_offset, "event": event, **fields})

    def later(self, delay, callback, *args):
        heappush(self.queue, (self.now + delay, next(self.sequence), callback, args))

    def run(self, duration):
        end = self.now + duration
        while self.queue and self.queue[0][0] <= end:
            self.now, _, callback, args = heappop(self.queue)
            callback(*args)
        self.now = end

    def until(self, condition, limit=2000):
        stop = self.now + limit
        while not condition():
            if not self.queue or self.queue[0][0] > stop:
                raise AssertionError(f"condition not reached by {stop} ms")
            self.run(self.queue[0][0] - self.now)

    def partition(self, left, right):
        self.blocked = {pair for a in left for b in right for pair in [(a, b), (b, a)]}
        self.record("partition", left=sorted(left), right=sorted(right))

    def heal(self):
        self.blocked.clear()
        self.record("heal")

    def send(self, source, target, kind, **data):
        message = Message(source, target, kind, data)
        delays = [10]
        for rule in self.fault_rules:
            replacement = rule(message)
            if replacement is not None:
                delays = replacement
                break
        if (source, target) in self.blocked:
            self.record("link_drop", source=source, target=target, kind=kind)
            return
        if delays != [10]:
            self.record("network_injection", source=source, target=target, kind=kind,
                        delays=delays)
        for delay in delays:
            self.later(delay, self.deliver, message, delay)

    def deliver(self, message, delay):
        source, target = message.source, message.target
        if (source, target) in self.blocked or not self.nodes[target].alive:
            self.record("delivery_drop", source=source, target=target, kind=message.kind)
            return
        if delay == 10_000:
            self.record("delayed_delivery", source=source, target=target, kind=message.kind)
        self.nodes[target].receive(message)
