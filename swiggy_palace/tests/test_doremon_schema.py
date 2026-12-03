import os
import sys
from pathlib import Path

import asyncpg
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from swiggy_palace import doremon_bot


@pytest.mark.asyncio
async def test_doremon_schema_is_idempotent_and_contains_unified_features():
    conn = await asyncpg.connect(os.environ["DATABASE_URL"])
    try:
        async with conn.transaction():
            await conn.execute(doremon_bot.SCHEMA)
            await conn.execute(doremon_bot.SCHEMA)
            screenshot_column = await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM information_schema.columns "
                "WHERE table_schema=current_schema() AND table_name='dm_orders' "
                "AND column_name='cart_screenshot_file_id')"
            )
            refund_table = await conn.fetchval(
                "SELECT to_regclass('dm_refund_requests') IS NOT NULL"
            )
            assert screenshot_column is True
            assert refund_table is True
            raise RuntimeError("rollback schema test")
    except RuntimeError as exc:
        assert str(exc) == "rollback schema test"
    finally:
        await conn.close()
