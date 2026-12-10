"""Hermes async A2A plugin registration and durable client correlation."""

import hashlib
import http.client
import json
import logging
import sqlite3
import time
from contextlib import closing
from typing import Any

from hermes_cli.config import load_config_readonly
from hermes_constants import get_hermes_home

from .adapter import Adapter, PLATFORM, TERMINAL, approval_hook, require_id
from .journal import client_journal
from .watch import POLICIES, RPC_ERRORS, arm, automated_turn, capture_origin, settings, settled_in_turn
from .wire import Refusal, redact, rpc, token


LOG = logging.getLogger(__name__)


def extra_config():
    return load_config_readonly().get("platforms", {}).get(PLATFORM, {}).get("extra", {})


def outbound():
    return extra_config().get("outbound", {})


def journal():
    return client_journal(get_hermes_home())


def remember(db, sid, ack):
    task = require_id(ack.get("task_id"))
    context = require_id(ack.get("context_id"))
    received = ack.get("received_at")
    if not isinstance(received, str) or len(received) > 64:
        raise ValueError("invalid receipt timestamp")
    with db:
        old = db.execute("SELECT task, context, received FROM submission WHERE sid=?", (sid,)).fetchone()
        if old is None or (old[0] is not None and old != (task, context, received)):
            raise Refusal("peer changed admission receipt")
        db.execute("UPDATE submission SET task=?, context=?, received=? WHERE sid=?", (task, context, received, sid))
    return {"task_id": task, "context_id": context, "received_at": received}


def dispatch(args, **kwargs):
    sid = None
    try:
        seconds = wait_seconds(args, 15)
        until = args.get("until", "change")
        extra = extra_config()
        options = settings(extra)
        policy = args.get("wake", options["wake"])
        if "wake" not in args and policy == "auto" and automated_turn():
            # A producer-started turn (cron, kanban, an earlier wake) must not chain wakes by default:
            # only a person's turn may opt into another automatic turn.
            policy = "notify"
        if until not in ("change", "terminal") or policy not in POLICIES:
            raise Refusal("invalid wait or wake policy")
        target = capture_origin() if options["enabled"] and policy != "none" else None
        peer = require_id(args.get("peer"))
        peers = extra.get("outbound", {})
        config = peers.get(peer)
        if config is None:
            raise Refusal("peer not configured")
        raw = args.get("message")
        if not isinstance(raw, str) or not raw.strip() or len(raw) > 8192:
            raise Refusal("invalid message")
        credentials = {token(entry["token_file"]) for entry in peers.values()}
        message = redact(raw, credentials)
        digest = hashlib.sha256(raw.encode()).hexdigest()
        mid = require_id(args["message_id"]) if "message_id" in args else digest
        sid = hashlib.sha256((peer + ":" + mid).encode()).hexdigest()
        with closing(journal()) as db:
            with db:
                db.execute("INSERT OR IGNORE INTO submission (sid,peer,mid,digest) VALUES (?,?,?,?)",
                           (sid, peer, mid, digest))
            saved, task, context, received = db.execute(
                "SELECT digest,task,context,received FROM submission WHERE sid=?", (sid,)).fetchone()
            if saved != digest:
                raise Refusal("message_id already used with different payload")
            created = time.time()
            if task:
                receipt = dict(task_id=task, context_id=context, received_at=received)
            else:
                for _ in range(2):
                    try:
                        ack = rpc(config, "tasks/send", {"messageId": mid, "message": message})
                        receipt = remember(db, sid, ack)
                        break
                    except (OSError, ValueError, http.client.HTTPException):
                        continue
                else:
                    return json.dumps(dict(outcome="pending", submission_id=sid))
            result: dict[str, Any] = dict(outcome="admitted", submission_id=sid, **receipt)
            armed = False
            if target and not task:
                # Journal the watch BEFORE the bounded wait, so a crash mid-wait still has a durable
                # row to resume; an in-turn settlement below closes it without a wake.
                try:
                    arm(db, sid, peer, receipt, policy, target, created, options)
                    armed = True
                except sqlite3.Error:
                    LOG.warning("A2A watcher could not journal an admitted task")
            if seconds:
                def fetch(timeout):
                    try:
                        return rpc(config, "tasks/get", {"id": receipt["task_id"], "includeArtifacts": True},
                                   timeout=timeout)
                    except RPC_ERRORS:
                        return {"state": "unavailable"}

                snapshot = poll(fetch, seconds, until=until)
                reason = snapshot.get("reason")
                result.update(state=snapshot["state"], reason=redact(reason, credentials) if isinstance(reason, str) else None,
                              waited_s=snapshot["waited_s"])
            if armed and result.get("state") in TERMINAL:
                try:
                    settled_in_turn(db, sid, result["state"])
                except sqlite3.Error:
                    LOG.warning("A2A watcher could not settle an in-turn observation")
            return json.dumps(result)
    except Refusal:
        return json.dumps(dict(outcome="refused", submission_id=sid))
    except (OSError, ValueError, KeyError, sqlite3.Error):
        return json.dumps(dict(outcome="transport_error", submission_id=sid))


SELECTORS = {"submission_id": "sid", "task_id": "task", "context_id": "context"}


def resolve_submission(db, args):
    selectors = [(column, require_id(args[key])) for key, column in SELECTORS.items() if key in args]
    if len(selectors) != 1:
        raise Refusal("provide exactly one selector")
    column, value = selectors[0]
    rows = db.execute(f"SELECT sid,peer,mid,task FROM submission WHERE {column}=? LIMIT 2", (value,)).fetchall()
    if len(rows) == 1:
        sid, peer, mid, task = rows[0]
        config = outbound().get(peer)
        if config is not None:
            return sid, config, mid, task


def task_snapshot(args, *, cancel_task=False, timeout=None):
    rpc_options = {} if timeout is None else {"timeout": timeout}
    try:
        with closing(journal()) as db:
            resolved = resolve_submission(db, args)
            if resolved is None:
                return json.dumps({"state": "unknown"})
            sid, config, mid, task = resolved
            if not task:
                params = {"messageId": mid}
                if not cancel_task:
                    params["includeArtifacts"] = True
                matches = rpc(config, "tasks/list", params, **rpc_options).get("tasks", [])
                if not matches:
                    return json.dumps({"state": "pending"} if cancel_task else
                                      {"state": "pending", "submission_id": sid})
                result = matches[0]
                recovered = remember(db, sid, result)
                if cancel_task:
                    task = recovered["task_id"]
            if task:
                if cancel_task:
                    rpc(config, "tasks/cancel", {"id": task})
                result = rpc(config, "tasks/get", {"id": task, "includeArtifacts": True}, **rpc_options)
            # Never echo arbitrary RPC fields or unredacted peer errors into the tool output.
            output = {k: result[k] for k in ("state", "received_at", "working_at", "completed_at", "elapsed_s") if k in result}
            for key in ("reason", "reply"):
                if isinstance(result.get(key), str):
                    output[key] = redact(result[key], [token(config["token_file"])])
            return json.dumps(output)
    except (Refusal, OSError, ValueError, KeyError, TypeError, sqlite3.Error, http.client.HTTPException):
        return json.dumps({"state": "unavailable"})


def wait_seconds(args, default):
    seconds = args.get("wait_s", default)
    if type(seconds) is not int or not 0 <= seconds <= 120:
        raise ValueError("invalid wait_s")
    return seconds


def poll(fetch, seconds, *, until="change"):
    started = time.monotonic()
    deadline = started + seconds
    first = None
    latest = {"state": "unavailable"}
    while (remaining := deadline - time.monotonic()) > 0:
        result = fetch(min(remaining, 2))
        state = result.get("state")
        if isinstance(state, str) and state != "unavailable":
            latest = result
            if state in TERMINAL or state == "unknown" or (until == "change" and first not in (None, state)):
                break
            first = state
        time.sleep(max(0, min(.5, deadline - time.monotonic())))
    return dict(latest, waited_s=round(time.monotonic() - started, 3))


def status(args, **kwargs):
    try:
        seconds = wait_seconds(args, 0)
    except ValueError:
        return json.dumps({"state": "unavailable"})
    if not seconds:
        return task_snapshot(args)
    return json.dumps(poll(lambda timeout: json.loads(task_snapshot(args, timeout=timeout)), seconds))


def cancel(args, **kwargs):
    return task_snapshot(args, cancel_task=True)


def register(ctx):
    sessions, deny = approval_hook()
    ctx.register_hook("pre_approval_request", deny)
    ctx.register_platform(PLATFORM, "A2A async", lambda config: Adapter(config, sessions), lambda: True)
    for name, desc, handler, args, required in (
        ("a2a_extended_dispatch", "Submit to a configured A2A peer with optional bounded settlement and session wake.",
         dispatch, ("peer", "message", "message_id", "wait_s", "until", "wake"), ("peer", "message")),
        ("a2a_extended_status", "Read an async A2A task by exactly one local selector, optionally waiting for a change.",
         status, (*SELECTORS, "wait_s"), ()),
        ("a2a_extended_cancel", "Cancel an async A2A task by exactly one local selector and read its state.",
         cancel, SELECTORS, ()),
    ):
        properties: dict[str, dict[str, Any]] = {k: {"type": "string"} for k in args}
        if "wait_s" in properties:
            properties["wait_s"] = {"type": "integer", "minimum": 0, "maximum": 120,
                                    "default": 15 if handler is dispatch else 0}
        if handler is dispatch:
            properties["until"].update(enum=["change", "terminal"], default="change")
            properties["wake"]["enum"] = list(POLICIES)
        ctx.register_tool(name=name, toolset=PLATFORM, handler=handler,
                          schema={"name": name, "description": desc, "parameters": {"type": "object",
                                  "properties": properties,
                                  "required": list(required), "additionalProperties": False}})
