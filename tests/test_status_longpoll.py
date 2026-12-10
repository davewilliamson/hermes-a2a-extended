import asyncio

from async_fixture import decoded, plugin, running


def test_dispatch_zero_wait_preserves_receipt(tmp_path, monkeypatch):
    async def test():
        async with running(tmp_path, monkeypatch):
            ack = decoded(await asyncio.to_thread(plugin.dispatch, {
                "peer": "fixture", "message": "hello", "wait_s": 0,
            }))
            assert set(ack) == {"outcome", "submission_id", "task_id", "context_id", "received_at"}
    asyncio.run(test())


def test_status_returns_snapshot_on_timeout_and_change(tmp_path, monkeypatch):
    async def test():
        async with running(tmp_path, monkeypatch) as (_, _, _, ready, hold, *_):
            ack = decoded(await asyncio.to_thread(plugin.dispatch, {
                "peer": "fixture", "message": "hello", "wait_s": 0,
            }))
            await asyncio.wait_for(ready.wait(), 2)
            args = {"task_id": ack["task_id"], "wait_s": 1}
            result = decoded(await asyncio.to_thread(plugin.status, args))
            assert result["state"] == "WORKING"
            assert result["received_at"] == ack["received_at"]
            assert result["waited_s"] >= .9
            pending = asyncio.create_task(asyncio.to_thread(plugin.status, dict(args, wait_s=5)))
            await asyncio.sleep(.25)
            hold.set()
            result = decoded(await asyncio.wait_for(pending, 3))
            assert result["state"] == "COMPLETED"
            assert result["reply"] == "final reply"
            assert result["waited_s"] < 3
    asyncio.run(test())
