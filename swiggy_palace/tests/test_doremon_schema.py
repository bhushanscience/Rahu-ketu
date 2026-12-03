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
            refund_table = await conn.fetchval("SELECT to_regclass('dm_refund_requests') IS NOT NULL")
            cancel_table = await conn.fetchval("SELECT to_regclass('dm_cancel_requests') IS NOT NULL")
            tip_table = await conn.fetchval("SELECT to_regclass('dm_tip_requests') IS NOT NULL")
            review_table = await conn.fetchval("SELECT to_regclass('dm_order_reviews') IS NOT NULL")
            blocked_column = await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM information_schema.columns "
                "WHERE table_schema=current_schema() AND table_name='dm_users' AND column_name='blocked_until')"
            )
            assert screenshot_column is True
            assert refund_table is True
            assert cancel_table is True
            assert tip_table is True
            assert review_table is True
            assert blocked_column is True
            await conn.execute("INSERT INTO dm_users(id) VALUES(99887766) ON CONFLICT(id) DO NOTHING")
            first = await conn.fetchrow(
                """UPDATE dm_users SET restriction_count=restriction_count+1,is_blocked=TRUE,
                   blocked_until=now()+make_interval(mins => LEAST(480,(15*power(2,LEAST(restriction_count,5)))::int))
                   WHERE id=99887766 RETURNING restriction_count,EXTRACT(EPOCH FROM (blocked_until-now()))/60 AS minutes"""
            )
            second = await conn.fetchrow(
                """UPDATE dm_users SET restriction_count=restriction_count+1,is_blocked=TRUE,
                   blocked_until=now()+make_interval(mins => LEAST(480,(15*power(2,LEAST(restriction_count,5)))::int))
                   WHERE id=99887766 RETURNING restriction_count,EXTRACT(EPOCH FROM (blocked_until-now()))/60 AS minutes"""
            )
            assert first["restriction_count"] == 1 and 14 <= float(first["minutes"]) <= 16
            assert second["restriction_count"] == 2 and 29 <= float(second["minutes"]) <= 31
            raise RuntimeError("rollback schema test")
    except RuntimeError as exc:
        assert str(exc) == "rollback schema test"
    finally:
        await conn.close()
