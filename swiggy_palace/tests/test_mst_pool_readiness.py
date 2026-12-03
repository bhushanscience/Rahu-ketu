import asyncio

from swiggy_palace import mst_userbot as mst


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
