"""ornith.task_queue — durable task queue built on the event store.

Each task is a stream: task/<id>. Event types:
  submitted -> claimed(lease) -> completed | failed

Claims carry a lease: a worker that dies without completing/failing releases
its claim when another worker attempts a steal after the lease TTL.
"""
import time, uuid
from .event_store import EventStore, ConcurrencyError


class TaskQueue:
    def __init__(self, store: EventStore, lease_s: float = 300.0):
        self.store = store
        self.lease_s = lease_s

    def submit(self, kind: str, payload: dict) -> str:
        tid = uuid.uuid4().hex[:12]
        self.store.append(f"task/{tid}", "submitted",
                          {"kind": kind, "payload": payload})
        return tid

    def _state(self, tid: str):
        head = {}
        for ev in self.store.read(f"task/{tid}"):
            head = {"type": ev["type"], "data": ev["data"], "seq": ev["seq"]}
        return head or {"type": "absent"}

    def claim(self, worker: str) -> tuple[str, dict] | None:
        """Scan open tasks (submitted / expired-lease claimed); atomically steal."""
        for ev in reversed(self.store.read(limit=2000)):
            if not ev["stream"].startswith("task/"):
                continue
            st = self._state(ev["stream"][5:])
            claimable = st["type"] == "submitted" or (
                st["type"] == "claimed" and
                time.time() - st["data"]["ts"] > self.lease_s)
            if not claimable:
                continue
            tid = ev["stream"][5:]
            try:
                self.store.append(ev["stream"], "claimed",
                                  {"worker": worker, "ts": time.time()},
                                  expected_seq=st["seq"])
                submitted = next(e for e in self.store.read(tid and ev["stream"])
                                 if e["type"] == "submitted")
                return tid, submitted["data"]["payload"]
            except ConcurrencyError:
                continue   # lost race; next candidate
        return None

    def complete(self, tid: str, worker: str, result: dict | None = None):
        st = self._state(tid)
        assert st["type"] == "claimed", f"task {tid} in state {st['type']}"
        self.store.append(f"task/{tid}", "completed",
                          {"worker": worker, "result": result},
                          expected_seq=st["seq"])

    def fail(self, tid: str, worker: str, error: str):
        st = self._state(tid)
        assert st["type"] == "claimed", f"task {tid} in state {st['type']}"
        self.store.append(f"task/{tid}", "failed",
                          {"worker": worker, "error": error},
                          expected_seq=st["seq"])

    def stats(self) -> dict:
        counts = {"open": 0, "running": 0, "done": 0, "failed": 0}
        for ev in self.store.read(limit=100000):
            if not ev["stream"].startswith("task/"):
                continue
            t = ev["type"]
            if t == "submitted":
                counts["open"] += 1
            elif t == "claimed":
                counts["running"] += 1
            elif t == "completed":
                counts["done"] += 1; counts["running"] -= 1
            elif t == "failed":
                counts["failed"] += 1; counts["running"] -= 1
        return counts
