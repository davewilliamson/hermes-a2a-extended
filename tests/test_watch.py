import asyncio
import sqlite3
from contextlib import closing
from types import SimpleNamespace

import pytest
from gateway import wake

from async_fixture import decoded, plugin, running, wire


def rows(tmp_path):
    with closing(sqlite3.connect(tmp_path / "a2a-async.sqlite3")) as db:
        return db.execute("SELECT settled, delivered FROM watch ORDER BY created").fetchall()


def origin(monkeypatch):
    for key, value in {"PLATFORM": "local", "CHAT_ID": "test-chat", "ID": "test-session"}.items():
        monkeypatch.setenv("HERMES_SESSION_" + key, value)


async def dispatch(message="hello", **options):
    return decoded(await asyncio.to_thread(plugin.dispatch, dict(peer="fixture", message=message, **options)))


async def eventually(predicate):
    async with asyncio.timeout(8):
        while not predicate():
            await asyncio.sleep(.05)


def test_fail_fast_dispatch_settles_in_turn(tmp_path, monkeypatch):
    async def fail(*_):
        raise RuntimeError("fixture failed")

    async def test():
        origin(monkeypatch)
        calls = []

        async def deliver(*_, **__):
            calls.append(1)

        monkeypatch.setattr(wake, "deliver_wake", deliver)
        async with running(tmp_path, monkeypatch, fail) as (instance, *_):
            instance.gateway_runner = SimpleNamespace(_adapter_for_source=lambda source: instance)
            result = await dispatch(wait_s=3)
            assert result["state"] == "FAILED"
            # Journalled before the bounded wait and closed by it: settled, never woken.
            assert rows(tmp_path) == [("FAILED", 1)]
            assert calls == []
    asyncio.run(test())


@pytest.mark.parametrize("mode, expected, delivered, category", [
    ("complete", "COMPLETED", 1, "result"), ("fail", "FAILED", 1, "diagnostic"),
    ("unknown", "unknown", 1, "result"), ("raise", "COMPLETED", 0, "result"),
    ("restart", "COMPLETED", 1, "result"), ("limit", "COMPLETED", 1, "result"),
    ("notify", "COMPLETED", -1, None),
])
def test_durable_watch(tmp_path, monkeypatch, mode, expected, delivered, category):
    async def test():
        origin(monkeypatch)
        calls = []
        release = asyncio.Event()

        async def handler(*_):
            await release.wait()
            if mode == "fail":
                raise RuntimeError("fixture failed")
            return "fixture reply"

        async def deliver(destination, **fields):
            assert destination is target
            calls.append(fields)
            if mode == "raise" and len(calls) == 1:
                raise TypeError("incompatible seam")

        target = object()
        monkeypatch.setattr(wake, "deliver_wake", deliver)
        watch = {"first_interval_s": .1, "max_interval_s": .2, "max_wakes_per_hour": 1 if mode == "limit" else 6}
        async with running(tmp_path, monkeypatch, handler, watch=watch) as (instance, rpc, _, ready, *_):
            instance.gateway_runner = SimpleNamespace(_adapter_for_source=lambda source: target)
            if mode == "restart":
                await asyncio.to_thread(instance.watcher.stop)
            result = await dispatch(wait_s=1, wake="notify" if mode == "notify" else "auto")
            assert result["state"] in {"SUBMITTED", "WORKING"}
            assert rows(tmp_path) == [(None, 0)]
            await asyncio.wait_for(ready.wait(), 2)
            if mode == "unknown":
                instance.rows.pop(result["task_id"])
            release.set()
            if mode == "restart":
                instance.watcher.start(instance)
            try:
                await eventually(lambda: rows(tmp_path) == [(expected, delivered)] and
                                 (category is None or len(calls) == 1))
            except TimeoutError:
                pytest.fail(f"mode={mode} first row={rows(tmp_path)} calls={len(calls)}")
            if category is not None:
                assert calls[0]["notification_category"] == category
                assert calls[0]["session_id"] == "test-session"
                assert calls[0]["source"].chat_id == "test-chat"
                if mode == "unknown":
                    assert "task not visible to this peer" in calls[0]["text"]
            if mode in {"raise", "limit"}:
                await dispatch("second", wait_s=0)
                second = (expected, 1 if mode == "raise" else -1)
                try:
                    await eventually(lambda: len(rows(tmp_path)) == 2 and rows(tmp_path)[1] == second)
                except TimeoutError:
                    pytest.fail(f"second row={rows(tmp_path)} calls={len(calls)}")
                assert len(calls) == (2 if mode == "raise" else 1)
            await asyncio.to_thread(instance.watcher.stop)
            instance.watcher.start(instance)
            await asyncio.sleep(1.1)
            # A failed delivery stays claimed (delivered=0) for a bounded re-drive; it never fires
            # a second wake from a settled row on restart.
            assert len(calls) == (0 if mode == "notify" else 2 if mode == "raise" else 1)
    asyncio.run(test())


def test_unroutable_wake_fails_closed(tmp_path, monkeypatch):
    """No adapter owns the captured route: never substitute the a2a adapter, give up after retries."""
    async def test():
        origin(monkeypatch)
        calls = []

        async def handler(*_):
            return "fixture reply"

        async def deliver(*_, **__):
            calls.append(1)

        monkeypatch.setattr(wake, "deliver_wake", deliver)
        watch = {"first_interval_s": .1, "max_interval_s": .2}
        async with running(tmp_path, monkeypatch, handler, watch=watch) as (instance, *_):
            instance.gateway_runner = SimpleNamespace(_adapter_for_source=lambda source: None)
            await dispatch(wait_s=0)
            await eventually(lambda: rows(tmp_path) == [("COMPLETED", 0)])
            assert calls == []
            # Burn the one bounded re-drive immediately instead of waiting the retry delay.
            with closing(sqlite3.connect(tmp_path / "a2a-async.sqlite3")) as db, db:
                db.execute("UPDATE watch SET next_poll=0")
            await eventually(lambda: rows(tmp_path) == [("COMPLETED", -1)])
            assert calls == []
    asyncio.run(test())


def test_automated_turn_does_not_chain_wakes(tmp_path, monkeypatch):
    async def test():
        origin(monkeypatch)
        calls = []

        async def handler(*_):
            return "fixture reply"

        async def deliver(*_, **__):
            calls.append(1)

        monkeypatch.setattr(wake, "deliver_wake", deliver)
        monkeypatch.setattr(plugin, "automated_turn", lambda: True)
        async with running(tmp_path, monkeypatch, handler) as (instance, *_):
            instance.gateway_runner = SimpleNamespace(_adapter_for_source=lambda source: instance)
            await dispatch(wait_s=0)
            await eventually(lambda: rows(tmp_path) == [("COMPLETED", -1)])
            assert calls == []
    asyncio.run(test())


def test_unreachable_peer_settles_as_local_timeout(tmp_path, monkeypatch):
    async def test():
        origin(monkeypatch)
        calls = []

        async def deliver(_, **fields):
            calls.append(fields)

        monkeypatch.setattr(wake, "deliver_wake", deliver)
        async with running(tmp_path, monkeypatch, deadline_s=1) as (instance, *_):
            instance.gateway_runner = SimpleNamespace(_adapter_for_source=lambda source: instance)
            await dispatch(wait_s=0)
            real = wire.rpc

            def unreachable(config, method, params):
                if method == "tasks/get":
                    raise OSError("fixture peer unavailable")
                return real(config, method, params)

            monkeypatch.setattr(wire, "rpc", unreachable)
            await eventually(lambda: rows(tmp_path) == [("TIMED_OUT", 1)] and len(calls) == 1)
            assert calls[0]["notification_category"] == "diagnostic"
            assert "local watch deadline elapsed" in calls[0]["text"]
    asyncio.run(test())


@pytest.mark.parametrize("invalid", [{"enabled": "true"}, {"first_interval_s": 20},
                                     {"backoff": float("inf")}, {"max_concurrent": 0},
                                     {"wake": "unsupported"}])
def test_bad_watch_config_refuses_listener(tmp_path, monkeypatch, invalid):
    async def test():
        async with running(tmp_path, monkeypatch) as (instance, *_):
            await instance.disconnect()
            instance.config.extra["watch"] = invalid
            assert not await instance.connect()
            assert instance.server is None
    asyncio.run(test())
