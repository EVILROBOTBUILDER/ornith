"""Worker-daemon E2E: file-backed store + TWO racing subprocess workers."""
import os, subprocess, sys, tempfile, time
sys.path.insert(0, "/home/mark/projects/ornith")
from ornith.event_store import EventStore
from ornith.task_queue import TaskQueue

tmp = tempfile.mkdtemp(prefix="ornith-e2e-")
db = os.path.join(tmp, "fleet.db")
q = TaskQueue(EventStore(db))

tids = [q.submit("echo", {"n": i}) for i in range(4)]
q.submit("mystery_kind", {})          # must land in failed, not wedge anyone
q.submit("sleep", {"s": 0.6})
q.submit("sleep", {"s": 0.6})

procs = [subprocess.Popen(
            [sys.executable, "-m", "ornith.worker",
             "--db", db, f"--worker-name=w{i}", "--interval", "0.05"],
         cwd="/home/mark/projects/ornith",
         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
         for i in range(2)]

deadline = time.time() + 30
while time.time() < deadline:
    st = q.stats()
    if st["open"] == 0 and st["running"] == 0:
        break
    time.sleep(0.2)

for p in procs:
    p.terminate()
out = "".join(p.communicate(timeout=10)[0] for p in procs)
st = q.stats()
print("stats:", st)
sleeps = [t for t in tids]
assert st["open"] == 0 and st["running"] == 0, "queue drained"
assert st["done"] >= 6 and st["failed"] == 1, f"unexpected {st}"
# spot-check a completed result actually round-tripped
sample = q._state(tids[0])
assert sample["type"] == "completed" and sample["data"]["result"]["echo"] == {"n": 0}
print(out.strip())
print("WORKER E2E PASS — 2 racers drained 7 tasks, bad kind failed cleanly")
