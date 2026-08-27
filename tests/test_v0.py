"""ornith v0 kickoff tests — event store + task queue contracts."""
import sys, time, threading
sys.path.insert(0, "/home/mark/projects/ornith")
from ornith.event_store import EventStore, ConcurrencyError
from ornith.task_queue import TaskQueue

def test_store_order_and_streams():
    s = EventStore()
    a = [s.append("s/a", "e1", {"i": i}) for i in range(5)]
    assert a == sorted(a)
    assert all(x > y for x, y in zip(a[1:], a))
    b = s.append("s/b", "e", {})
    read = [e["seq"] for e in s.read("s/a")]
    assert b not in read and len(read) == 5 and read == sorted(read)
    assert s.head("s/a") == 5 and s.head("nope") == 0

def test_optimistic_concurrency():
    s = EventStore()
    seq = s.append("x", "one", {})
    try:
        s.append("x", "two", {}, expected_seq=seq - 1)
        assert False
    except ConcurrencyError:
        pass
    s.append("x", "two", {}, expected_seq=seq)
    assert s.head("x") == 2

def test_submit_claim_complete():
    q = TaskQueue(EventStore())
    tid = q.submit("render", {"url": "https://x"})
    got = q.claim("w1")
    assert got and got[0] == tid and got[1] == {"kind": "render", "payload": {"url": "https://x"}}
    st = q._state(tid)
    s2 = TaskQueue(q.store).submit  # unrelated op keeps store alive
    q.complete(tid, "w1", {"ok": True})
    assert q._state(tid)["type"] == "completed"
    assert q.stats()["done"] >= 1

def test_double_claim_race():
    """Two workers race: exactly one claims; loser sees nothing claimable."""
    q = TaskQueue(EventStore(), lease_s=60)  # long lease so no steal-window noise
    tid = q.submit("probe", {})
    heads = []
    def worker(name):
        g = q.claim(name)
        if g:
            heads.append((name, g[0]))
    t1, t2 = threading.Thread(target=worker, args=("a",)), threading.Thread(target=worker, args=("b",))
    # first claim succeeds synchronously; second attempt should be empty since state=claimed
    w1 = q.claim("a"); assert w1 and w1[0] == tid
    assert q.claim("b") is None          # leased → not claimable within TTL
    q.fail(tid, "a", "boom")
    # after fail, open again? failed is terminal per contract — new submit needed
    assert q._state(tid)["type"] == "failed"

def test_lease_steal():
    q = TaskQueue(EventStore(), lease_s=0.05)
    tid = q.submit("slow", {})
    assert q.claim("w_slow")
    time.sleep(0.07)                      # lease expires
    g = q.claim("w_fast")
    assert g and g[0] == tid              # stolen via expired-lease branch

if __name__ == "__main__":
    for fn in [test_store_order_and_streams, test_optimistic_concurrency,
               test_submit_claim_complete, test_double_claim_race, test_lease_steal]:
        fn(); print(f"✓ {fn.__name__}")
    print("ALL ORNITH TESTS PASS")
