import unittest
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import mst_userbot as mst


class FakeClient:
    def __init__(self, account_id):
        self._mst_account_id = account_id
        self.connected = True

    def is_connected(self):
        return self.connected

    async def connect(self):
        self.connected = True

    async def disconnect(self):
        self.connected = False

    async def is_user_authorized(self):
        return True


class AccountPoolTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        mst._pool = asyncio.Queue()
        mst._blocked_accounts.clear()
        mst._available_account_ids.clear()
        mst._leased_account_ids.clear()
        mst._clients_by_account.clear()
        mst._active.clear()
        mst._starting.clear()
        mst.MAX_CONCURRENT_ORDERS = 0
        self.client = FakeClient("tg-123")
        mst._clients_by_account["tg-123"] = self.client

    async def test_returning_same_client_twice_does_not_duplicate_pool_entry(self):
        await mst._return_client(self.client)
        await mst._return_client(self.client)
        self.assertEqual(mst._pool.qsize(), 1)
        self.assertEqual(mst._available_account_ids, {"tg-123"})

    async def test_pause_and_repeated_unpause_are_idempotent(self):
        await mst._return_client(self.client)
        await mst.block_account("tg-123")
        self.assertEqual(mst._pool.qsize(), 0)
        self.assertIn("tg-123", mst._blocked_accounts)

        await mst.unblock_account("tg-123")
        await mst.unblock_account("tg-123")
        self.assertEqual(mst._pool.qsize(), 1)
        self.assertEqual(mst._available_account_ids, {"tg-123"})
        self.assertNotIn("tg-123", mst._blocked_accounts)

    async def test_blocked_client_is_never_returned_to_pool(self):
        await mst.block_account("tg-123")
        await mst._return_client(self.client)
        self.assertEqual(mst._pool.qsize(), 0)
        self.assertFalse(self.client.is_connected())

    async def test_unpause_refuses_an_account_with_a_leased_order(self):
        mst._leased_account_ids.add("tg-123")
        with self.assertRaises(mst.MstError):
            await mst.unblock_account("tg-123")
        self.assertEqual(mst._pool.qsize(), 0)

    async def test_configured_concurrency_cap_blocks_additional_account_leases(self):
        second = FakeClient("tg-456")
        mst._pool.put_nowait(self.client)
        mst._pool.put_nowait(second)
        mst._available_account_ids.update({"tg-123", "tg-456"})
        mst.MAX_CONCURRENT_ORDERS = 1
        first_lease = await mst.reserve_account(wait_free=0)
        with self.assertRaises(mst.MstError):
            await mst.reserve_account(wait_free=0)
        await mst.release_reserved_account(first_lease)
        next_lease = await mst.reserve_account(wait_free=0)
        self.assertIn(next_lease._mst_account_id, {"tg-123", "tg-456"})
        await mst.release_reserved_account(next_lease)
        mst.MAX_CONCURRENT_ORDERS = 0

    async def test_reserve_account_leases_exactly_one_pool_slot_and_release_returns_it(self):
        mst._pool.put_nowait(self.client)
        mst._available_account_ids.add("tg-123")
        reserved = await mst.reserve_account(wait_free=0)
        self.assertIs(reserved, self.client)
        self.assertEqual(mst._leased_account_ids, {"tg-123"})
        with self.assertRaises(mst.MstError):
            await mst.reserve_account(wait_free=0)
        await mst.release_reserved_account(reserved)
        self.assertEqual(mst._pool.qsize(), 1)
        self.assertEqual(mst._available_account_ids, {"tg-123"})
        self.assertEqual(mst._leased_account_ids, set())


class EventOnlyClient:
    def __init__(self):
        self.handlers = []

    def add_event_handler(self, handler, builder):
        self.handlers.append((handler, builder))

    def remove_event_handler(self, handler):
        self.handlers = [item for item in self.handlers if item[0] != handler]


class MstEventFlowTests(unittest.IsolatedAsyncioTestCase):
    async def test_mst_reply_is_consumed_from_live_event_without_history_api(self):
        client = EventOnlyClient()
        session = mst.MstSession(client)
        message = type("Message", (), {
            "id": 42, "message": "Address Link bhejo", "out": False,
            "buttons": None, "photo": None
        })()
        await session._capture(type("Event", (), {"message": message})())
        received = await session._wait(text_has=["Address Link"], timeout=0.2)
        self.assertEqual(received.id, 42)
        self.assertEqual(len(client.handlers), 2)
        await session.close()
        self.assertEqual(client.handlers, [])


if __name__ == "__main__":
    unittest.main()
