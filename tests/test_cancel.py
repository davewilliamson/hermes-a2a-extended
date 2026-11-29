import asyncio
from contextlib import closing

import pytest

from async_fixture import decoded, plugin, running, terminal, wire


def test_running_cancel_aborts_session(tmp_path, monkeypatch):
    async def test():
        aborted = asyncio.Event()

        async def handler(instance, event):
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                aborted.set()
                raise

        async with running(tmp_path, monkeypatch, handler=handler) as (instance, rpc, _, ready, *_):
            ack = await rpc("tasks/send", messageId="running", message="test")
            await asyncio.wait_for(ready.wait(), 2)
            assert await rpc("tasks/cancel", id=ack["task_id"]) == {"cancel": "acknowledged"}
            result = await terminal(rpc, ack)
            assert result["state"] == "CANCELED" and result["reason"] == "canceled by sender"
            assert aborted.is_set() and not instance.active
    asyncio.run(test())


def test_cancel_before_dispatch_starts_releases_slot(tmp_path, monkeypatch):
    async def test():
        async with running(tmp_path, monkeypatch) as (instance, rpc, seen, _, hold, *_):
            ack = instance.admit("fixture", {"messageId": "scheduled", "message": "test"})
            instance.pump()  # Schedule dispatch without yielding to it yet.
            assert await instance.request("fixture", "tasks/cancel", {"id": ack["task_id"]}) == {
                "cancel": "acknowledged"}
            assert (await terminal(rpc, ack))["state"] == "CANCELED"
            assert not seen and not instance.active
            next_ack = await rpc("tasks/send", messageId="next", message="test")
            hold.set()
            assert (await terminal(rpc, next_ack))["state"] == "COMPLETED"
    asyncio.run(test())


def test_terminal_task_cannot_be_canceled(tmp_path, monkeypatch):
    async def test():
        async with running(tmp_path, monkeypatch) as (instance, rpc, _, _, hold, *_):
            ack = await rpc("tasks/send", messageId="terminal", message="test")
            hold.set()
            assert (await terminal(rpc, ack))["state"] == "COMPLETED"
            with pytest.raises(wire.Refusal, match="not-cancelable"):
                await instance.request("fixture", "tasks/cancel", {"id": ack["task_id"]})
    asyncio.run(test())


def test_configured_deadline(tmp_path, monkeypatch):
    async def test():
        async with running(tmp_path, monkeypatch, deadline_s=1) as (_, rpc, *_):
            ack = await rpc("tasks/send", messageId="deadline", message="test")
            assert (await terminal(rpc, ack))["state"] == "TIMED_OUT"
    asyncio.run(test())


@pytest.mark.parametrize("selector", ["submission_id", "task_id", "context_id", "pending"])
def test_cancel_tool(tmp_path, monkeypatch, selector):
    async def test():
        async with running(tmp_path, monkeypatch) as (_, rpc, _, ready, *_):
            ack = decoded(await asyncio.to_thread(plugin.dispatch, {"peer": "fixture", "message": "test"}))
            await asyncio.wait_for(ready.wait(), 2)
            if selector == "pending":
                with closing(plugin.journal()) as db, db:
                    db.execute("UPDATE submission SET task=NULL, context=NULL, received=NULL WHERE sid=?",
                               (ack["submission_id"],))
            key = "submission_id" if selector == "pending" else selector
            result = decoded(await asyncio.to_thread(plugin.cancel, {key: ack[key]}))
            assert result["state"] == "CANCELED" and result["reason"] == "canceled by sender"
            assert result["received_at"] == ack["received_at"]
            assert result["working_at"] and result["completed_at"] and result["elapsed_s"] >= 0
            assert (await terminal(rpc, ack))["state"] == "CANCELED"
    asyncio.run(test())


def test_invalid_deadlines_refuse_listener(tmp_path, monkeypatch):
    async def test():
        async with running(tmp_path, monkeypatch) as (instance, *_):
            assert instance.deadline_s == 1800
            await instance.disconnect()
            for invalid in (0, -1, True, 1.5, float("inf"), "invalid", 10**400, None):
                instance.config.extra["deadline_s"] = invalid
                assert not await instance.connect()
                assert instance.server is None
    asyncio.run(test())
