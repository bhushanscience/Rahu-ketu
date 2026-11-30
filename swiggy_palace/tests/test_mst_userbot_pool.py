import unittest
import asyncio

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


if __name__ == "__main__":
    unittest.main()
