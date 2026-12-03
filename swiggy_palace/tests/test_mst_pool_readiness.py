import asyncio

import pytest
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from swiggy_palace import mst_userbot as mst

 
@pytest.fixture(autouse=True)
def isolate_mst_pool_state():
    previous = (mst._pool, dict(mst._active), dict(mst._MIRROR_ACTIVE), list(mst._MIRROR_QUARANTINED))
    mst._pool = None
    mst._active.clear()
    mst._MIRROR_ACTIVE.clear()
    mst._MIRROR_QUARANTINED.clear()
    yield
    mst._pool, active, mirror_active, quarantined = previous
    mst._active.clear()
    mst._active.update(active)
    mst._MIRROR_ACTIVE.clear()
    mst._MIRROR_ACTIVE.update(mirror_active)
    mst._MIRROR_QUARANTINED[:] = quarantined


def test_pool_is_not_configured_when_no_sessions_initialized():
    mst._pool = None
    mst._active.clear()
    mst._MIRROR_ACTIVE.clear()
    mst._MIRROR_QUARANTINED.clear()
    assert mst.mirror_pool_configured() is False


def test_idle_provider_pool_is_configured():
    mst._pool = asyncio.Queue()
    mst._pool.put_nowait(object())
    mst._active.clear()
    mst._MIRROR_ACTIVE.clear()
    mst._MIRROR_QUARANTINED.clear()
    assert mst.mirror_pool_configured() is True


def test_leased_provider_client_still_counts_as_real_capacity():
    mst._pool = asyncio.Queue()
    mst._active["order-1"] = object()
    mst._MIRROR_ACTIVE.clear()
    mst._MIRROR_QUARANTINED.clear()
    assert mst.mirror_pool_configured() is True


def test_recovering_quarantined_client_is_not_reported_as_empty_pool():
    mst._pool = asyncio.Queue()
    mst._active.clear()
    mst._MIRROR_ACTIVE.clear()
    mst._MIRROR_QUARANTINED.append({"client": object(), "user_key": "test"})
    try:
        assert mst.mirror_pool_configured() is True
    finally:
        mst._MIRROR_QUARANTINED.clear()


def test_quarantined_client_is_not_returned_by_order_release():
    class FakeSession:
        timer = None
        def __init__(self, client):
            self.c = client

    client = object()
    mst._pool = asyncio.Queue()
    mst._active["order-quarantined"] = FakeSession(client)
    mst._MIRROR_QUARANTINED.append({"client": client, "user_key": "order-quarantined"})
    mst._release("order-quarantined")
    assert mst._pool.empty()
    assert "order-quarantined" not in mst._active


def test_healthy_client_is_returned_once_when_order_releases():
    class FakeSession:
        timer = None
        def __init__(self, client):
            self.c = client

    client = object()
    mst._pool = asyncio.Queue()
    mst._active["order-healthy"] = FakeSession(client)
    mst._release("order-healthy")
    assert mst._pool.qsize() == 1


@pytest.mark.asyncio
async def test_shutdown_disconnects_idle_active_and_quarantined_clients():
    class FakeClient:
        def __init__(self):
            self.connected = True
        async def disconnect(self):
            self.connected = False

    class FakeSession:
        timer = None
        def __init__(self, client):
            self.c = client

    idle = FakeClient()
    active = FakeClient()
    mirror = FakeClient()
    quarantined = FakeClient()
    mst._pool = asyncio.Queue()
    mst._pool.put_nowait(idle)
    mst._active["order"] = FakeSession(active)
    mst._MIRROR_ACTIVE["customer"] = FakeSession(mirror)
    mst._MIRROR_QUARANTINED.append({"client": quarantined, "user_key": "customer"})
    await mst.shutdown()
    assert not any((idle.connected, active.connected, mirror.connected, quarantined.connected))
    assert mst._pool is None
    assert not mst._active and not mst._MIRROR_ACTIVE and not mst._MIRROR_QUARANTINED
