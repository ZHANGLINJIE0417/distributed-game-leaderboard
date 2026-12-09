"""Durable add-only score events and a home-replica bonus CAS."""
from dataclasses import dataclass, astuple
from hashlib import sha256
import json
import sqlite3

LANES = 4
BONUS = 50


def bonus_score(player, offer, request):
    nonce = json.dumps([offer, request], ensure_ascii=False, separators=(",", ":"))
    return Score(player, nonce, BONUS, "bonus")


@dataclass(frozen=True)
class Score:
    player: str
    nonce: str
    points: int
    kind: str = "match"

    @property
    def event_id(self):
        encoded = json.dumps(astuple(self), ensure_ascii=False, separators=(",", ":")).encode()
        return sha256(encoded).hexdigest()

    @property
    def lane(self):
        return int(self.event_id[:8], 16) % LANES


class Store:
    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.execute("PRAGMA journal_mode = DELETE")
        self.db.execute("PRAGMA synchronous = FULL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS events (
                id TEXT PRIMARY KEY, lane INTEGER, player TEXT,
                nonce TEXT, points INTEGER, kind TEXT
            );
            CREATE TABLE IF NOT EXISTS bonus (
                player TEXT, offer TEXT, version INTEGER, PRIMARY KEY(player, offer)
            );
            CREATE TABLE IF NOT EXISTS receipts (
                request TEXT PRIMARY KEY, player TEXT, offer TEXT,
                expected INTEGER, status TEXT, version INTEGER
            );
        """)

    def close(self):
        self.db.close()

    def _insert(self, score):
        cursor = self.db.execute("INSERT OR IGNORE INTO events VALUES (?, ?, ?, ?, ?, ?)",
                                 (score.event_id, score.lane, *astuple(score)))
        return cursor.rowcount == 1

    def merge(self, scores):
        with self.db:
            return [score for score in scores if self._insert(score)]

    def claim(self, player, offer, expected, request, *, compare_version=True):
        self.db.execute("BEGIN IMMEDIATE")
        with self.db:
            receipt = self.db.execute(
                "SELECT player, offer, expected, status, version FROM receipts WHERE request=?",
                (request,),).fetchone()
            if receipt:
                if receipt[:3] != (player, offer, expected):
                    return {"status": "ID_CONFLICT"}, None
                score = bonus_score(player, offer, request) if receipt[3] == "OK" else None
                return {"status": receipt[3], "version": receipt[4], "replayed": True}, score
            self.db.execute("INSERT OR IGNORE INTO bonus VALUES (?, ?, 0)", (player, offer))
            statement = "UPDATE bonus SET version=version+1 WHERE player=? AND offer=?"
            parameters = (player, offer)
            if compare_version:
                statement += " AND version=?"
                parameters += (expected,)
            update = self.db.execute(statement, parameters)
            version = self.db.execute(
                "SELECT version FROM bonus WHERE player=? AND offer=?", (player, offer),).fetchone()[0]
            score = None
            if update.rowcount:
                # Each successful request has a distinct fact. CAS prevents awarding a second fact.
                score = bonus_score(player, offer, request)
                self._insert(score)
            status = "OK" if score else "CAS_MISMATCH"
            self.db.execute("INSERT INTO receipts VALUES (?, ?, ?, ?, ?, ?)",
                            (request, player, offer, expected, status, version))
            return {"status": status, "version": version, "replayed": False}, score

    def ids(self):
        return frozenset(row[0] for row in self.db.execute("SELECT id FROM events"))

    def events(self):
        rows = self.db.execute("SELECT player, nonce, points, kind FROM events ORDER BY id")
        return tuple(Score(*row) for row in rows)

    def missing(self, known, limit):
        rows = self.db.execute("SELECT id, player, nonce, points, kind FROM events ORDER BY id")
        missing = []
        for event_id, *score in rows:
            if event_id not in known:
                missing.append(Score(*score))
            if len(missing) == limit:
                break
        return tuple(missing)

    def bonus_events(self):
        rows = self.db.execute(
            "SELECT player, nonce, points, kind FROM events WHERE kind='bonus' ORDER BY id"
        )
        return tuple(Score(*row) for row in rows)

    def rebuild_bonus(self):
        rows = self.db.execute(
            "SELECT player, nonce FROM events WHERE kind='bonus' ORDER BY id"
        ).fetchall()
        counts = {}
        entries = []
        for player, nonce in rows:
            offer, request = json.loads(nonce)
            key = (player, offer)
            counts[key] = counts.get(key, 0) + 1
            entries.append((player, offer, request))
        with self.db:
            for player, offer, request in entries:
                count = counts[(player, offer)]
                self.db.execute("INSERT OR IGNORE INTO bonus VALUES (?, ?, 0)", (player, offer))
                self.db.execute(
                    "UPDATE bonus SET version=MAX(version, ?) WHERE player=? AND offer=?",
                    (count, player, offer),
                )
                self.db.execute(
                    "INSERT OR IGNORE INTO receipts VALUES (?, ?, ?, 0, 'OK', ?)",
                    (request, player, offer, count),
                )

    def top(self):
        return list(self.db.execute("""
            SELECT player, SUM(partial) AS score FROM (
                SELECT lane, player, SUM(points) AS partial
                FROM events GROUP BY lane, player
            )
            GROUP BY player ORDER BY score DESC, player ASC
        """))
