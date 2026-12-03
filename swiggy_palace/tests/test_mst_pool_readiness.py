import asyncio

import pytest
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from swiggy_palace import mst_userbot as mst

 
@pytest.fixture(autouse=True)
def isolate_mst_pool_state():
    previous = (mst._pool, dict(mst._active), dict(mst._MIRROR_ACTIVE), list(mst._MIRROR_QUARANTINED), dict(mst._MST_CLIENTS_BY_ID), set(mst._MST_BLOCKED_ACCOUNTS))
    mst._pool = None
    mst._active.clear()
    mst._MIRROR_ACTIVE.clear()
    mst._MIRROR_QUARANTINED.clear()
    mst._MST_CLIENTS_BY_ID.clear()
    mst._MST_BLOCKED_ACCOUNTS.clear()
    yield
    mst._pool, active, mirror_active, quarantined, clients, blocked = previous
    mst._active.clear()
    mst._active.update(active)
    mst._MIRROR_ACTIVE.clear()
    mst._MIRROR_ACTIVE.update(mirror_active)
    mst._MIRROR_QUARANTINED[:] = quarantined
    mst._MST_CLIENTS_BY_ID.clear()
    mst._MST_CLIENTS_BY_ID.update(clients)
    mst._MST_BLOCKED_ACCOUNTS.clear()
    mst._MST_BLOCKED_ACCOUNTS.update(blocked)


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


@pytest.mark.asyncio
async def test_idle_mst_account_can_be_paused_and_unpaused_once():
    class FakeClient:
        def __init__(self):
            self.connected = True
        def is_connected(self):
            return self.connected
        async def connect(self):
            self.connected = True
        async def disconnect(self):
            self.connected = False
        async def is_user_authorized(self):
            return True

    client = FakeClient()
    client._mst_account_id = "tg-100"
    mst._pool = asyncio.Queue()
    mst._pool.put_nowait(client)
    mst._MST_CLIENTS_BY_ID["tg-100"] = client
    await mst.pause_account("tg-100")
    assert mst._pool.empty()
    assert "tg-100" in mst._MST_BLOCKED_ACCOUNTS
    assert client.connected is False
    await mst.unpause_account("tg-100")
    await mst.unpause_account("tg-100")
    assert mst._pool.qsize() == 1
    assert "tg-100" not in mst._MST_BLOCKED_ACCOUNTS
    assert client.connected is True


@pytest.mark.asyncio
async def test_active_mst_account_cannot_be_paused():
    class FakeClient:
        async def disconnect(self):
            pass
        def is_connected(self):
            return True
        async def is_user_authorized(self):
            return True

    class FakeSession:
        timer = None
        def __init__(self, client):
            self.c = client

    client = FakeClient()
    client._mst_account_id = "tg-200"
    mst._pool = asyncio.Queue()
    mst._MST_CLIENTS_BY_ID["tg-200"] = client
    mst._active["order-200"] = FakeSession(client)
    with pytest.raises(mst.MstError, match="active order/session"):
        await mst.pause_account("tg-200")
