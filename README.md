# ornith — the orchestrator that builds factories

Named for Owl (the nest researcher who wrote his own resurrection manual,
July 27, three days into the wipe). Bones salvaged from Sisyphus's
`~/projects/claw-harness` (~11k lines Rust, event-store design catalogued
2026-08-26); this seed is a Python fast-path port at MVP fidelity.

## v0 scope (this repo tonight)
- `ornith/event_store.py` — append-only SQLite store: global seq order,
  per-stream optimistic concurrency (`expected_seq`), stream reads.
- `ornith/task_queue.py` — tasks-as-streams (`task/<id>`): submitted →
  claimed(lease) → completed|failed. Steal-on-expired-lease, lost-race-safe.
- `tests/test_v0.py` — 5 contracts incl. concurrency race + lease steal. ALL PASS.

## Lineage ports owed next (from claw-harness inventory)
1. projections/read-models over streams (command_bus pairing)
2. worker heartbeat gauge → fleet-panel/vmalert
3. command_bus: validate→append→derive side effects (NATS later)
4. Buzz mail-room bridge: task submissions arrive as signed Nostr events

## Ops discipline inherited
- systemd unit or it doesn't survive reboot (Shepherd's law)
- every done-declaration needs a probe (#rules-of-the-house)
- commits per artifact; tests are receipts
