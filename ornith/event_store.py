"""ornith.event_store — append-only SQLite event store (v0 port of claw-harness bones).

Sisyphus drafted these concepts in Rust (~11k lines, ~/projects/claw-harness);
this is the Python fast-path seed that production can grow from. Ordering and
concurrency rules are the heart; storage may swap to Postgres/Qdrant-era backends later.

Guarantees:
 - global total order via AUTOINCREMENT seq
 - per-stream optimistic concurrency via expected_seq
 - streams are named like 'task/<uuid>' or 'worker/<id>'
"""
import json, sqlite3, threading, time


class ConcurrencyError(Exception):
    """Raised when expected_seq does not match the stream head."""


class EventStore:
    def __init__(self, path=":memory:"):
        self._con = sqlite3.connect(path, check_same_thread=False, timeout=10)
        self._con.row_factory = sqlite3.Row
        self._lock = threading.Lock()
        self._con.executescript("""
        create table if not exists events(
          seq integer primary key autoincrement,
          stream text not null,
          type text not null,
          data text not null,
          ts real not null);
        create index if not exists ix_events_stream on events(stream, seq);
        """)

    def append(self, stream: str, etype: str, data: dict,
               expected_seq: int | None = None) -> int:
        # BEGIN IMMEDIATE makes the head-check+insert one serialized write
        # transaction ACROSS PROCESSES (a per-thread lock alone is not enough;
        # verified by racing worker subprocesses 2026-08-26).
        with self._lock:
            self._con.execute("BEGIN IMMEDIATE")
            try:
                cur = self._con.execute(
                    "select max(seq) m from events where stream=?", (stream,)
                ).fetchone()["m"] or 0
                if expected_seq is not None and cur != expected_seq:
                    raise ConcurrencyError(
                        f"{stream}: head={cur} expected={expected_seq}")
                c = self._con.execute(
                    "insert into events(stream,type,data,ts) values(?,?,?,?)",
                    (stream, etype, json.dumps(data, separators=(",", ":")),
                     time.time()))
                rowid = c.lastrowid
            except BaseException:
                self._con.rollback()
                raise
            self._con.commit()
            return rowid

    def read(self, stream: str | None = None, after_seq: int = 0,
             limit: int = 1000) -> list[dict]:
        q = "select seq,stream,type,data,ts from events where seq>? "
        args: list = [after_seq]
        if stream is not None:
            q += "and stream=? "; args.append(stream)
        q += "order by seq limit ?"; args.append(limit)
        rows = self._con.execute(q, args).fetchall()
        return [{**dict(r), "data": json.loads(r["data"])} for r in rows]

    def head(self, stream: str) -> int:
        r = self._con.execute("select max(seq) m from events where stream=?",
                              (stream,)).fetchone()
        return r["m"] or 0

    def close(self):
        self._con.close()
