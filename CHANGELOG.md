# Changelog

## 0.2.0 — 2026-12-10

Outbound feedback loop: a dispatched task no longer disappears once the peer acknowledges it.

- `a2a_extended_dispatch` gains `wait_s` (0–120, default 15), `until` (`change` | `terminal`), and
  `wake` (`auto` | `notify` | `none`). A peer that fails immediately is now visible in the same
  tool call; `wait_s: 0` keeps the previous receipt shape exactly.
- `a2a_extended_status` gains `wait_s` (0–120, default 0) for a bounded long-poll.
- New durable outbound watch (`watch` and `wake_rate` tables in the private client DB): the gateway
  settles a task after the turn ends and wakes the calling session through
  `gateway.wake.deliver_wake`. Pending rows survive a restart; the last 64 settlements are kept.
- Wake delivery fails closed when no adapter owns the captured session route, is re-driven once
  after 60s before suppression (`delivered=-1`), and turns started by a Hermes producer (cron,
  kanban, an earlier wake) default to `notify` so wakes cannot chain.
- `FAILED`/`TIMED_OUT` wakes are `diagnostic`; peer reply text is capped at 800 characters,
  redacted, and framed as untrusted data.
- Optional `platforms.a2a-async.extra.watch` configuration; an invalid value refuses listener
  startup like `deadline_s` does.

Unchanged: admission, cancel and deadline semantics, the wire methods, and the approval gate.

## 0.1.0

Initial asynchronous A2A platform: mTLS JSON-RPC `tasks/send|get|list|cancel|subscribe`, admission
receipts, deadline observation, and the `a2a_extended_dispatch|status|cancel` tools.
