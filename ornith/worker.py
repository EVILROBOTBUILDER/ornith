"""ornith.worker — claim/execute/complete loop over the TaskQueue.

Run: python3 -m ornith.worker --db /path/ornith.db [--interval 5] [--max-tasks N]

Builtin handlers register via @handler("kind"). Unknown kinds are marked
failed with a clear error so one bad submission can't wedge a lane.
"""
import argparse, signal, sys, time
from .event_store import EventStore
from .task_queue import TaskQueue

HANDLERS = {}

def handler(kind):
    def deco(fn):
        HANDLERS[kind] = fn
        return fn
    return deco

@handler("echo")
def _echo(payload):
    return {"echo": payload}

@handler("sleep")
def _sleep(payload):
    time.sleep(min(float(payload.get("s", 0.1)), 120))
    return {"slept": payload.get("s")}

_stop = False
def _term(signum, frame):
    global _stop
    _stop = True

def main(argv=None):
    ap = argparse.ArgumentParser(prog="ornith-worker")
    ap.add_argument("--db", required=True)
    ap.add_argument("--worker-name", default=None)
    ap.add_argument("--interval", type=float, default=5.0,
                    help="poll gap when the queue is empty")
    ap.add_argument("--max-tasks", type=int, default=0,
                    help="exit after N tasks (0 = run until stopped)")
    args = ap.parse_args(argv)

    name = args.worker_name or f"w-{time.time_ns() % 100000:05d}"
    q = TaskQueue(EventStore(args.db))
    signal.signal(signal.SIGTERM, _term)
    signal.signal(signal.SIGINT, _term)

    done = 0
    while not _stop:
        if args.max_tasks and done >= args.max_tasks:
            break
        got = q.claim(name)
        if not got:
            time.sleep(args.interval)
            continue
        tid, env = got                       # env: {"kind": str, "payload": dict}
        kind = env.get("kind", "?")
        try:
            fn = HANDLERS.get(kind)
            if fn is None:
                raise KeyError(f"no handler for kind '{kind}'")
            result = fn(env.get("payload", {}))
            q.complete(tid, name, result)
            print(f"[{name}] done {tid} ({kind})", flush=True)
        except Exception as e:
            try:
                q.fail(tid, name, f"{type(e).__name__}: {e}")
                print(f"[{name}] FAIL {tid} ({kind}): {e}", flush=True)
            except Exception as e2:
                print(f"[{name}] FAIL-AND-MARK-BLOCKED {tid} ({kind}): "
                      f"{e} / mark: {e2}", flush=True)
        done += 1
    print(f"[{name}] exiting after {done} tasks", flush=True)
    return 0

if __name__ == "__main__":
    sys.exit(main())
