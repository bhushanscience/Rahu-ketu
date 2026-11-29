import asyncio
import os
from pathlib import Path
import asyncpg
import pytest

ROOT=Path(__file__).resolve().parents[1]

@pytest.mark.asyncio
async def test_schema_and_constraints():
    conn=await asyncpg.connect(os.environ["DATABASE_URL"])
    try:
        await conn.execute((ROOT/"schema.sql").read_text())
        await conn.execute((ROOT/"migrations/002_complete_workflows.sql").read_text())
        await conn.execute((ROOT/"migrations/003_admin_complete.sql").read_text())
        await conn.execute((ROOT/"migrations/004_notification_attachments.sql").read_text())
        await conn.execute((ROOT/"migrations/005_review_moderation.sql").read_text())
        tg=9911223344
        user=await conn.fetchval("INSERT INTO users(telegram_id,full_name) VALUES($1,'CI Test') RETURNING id",tg)
        order=await conn.fetchval("""INSERT INTO orders(order_code,user_id,cart_url,address_url)
          VALUES('CI-ORDER-1',$1,'https://example.com/cart','https://example.com/address') RETURNING id""",user)
        with pytest.raises(asyncpg.UniqueViolationError):
            await conn.execute("""INSERT INTO orders(order_code,user_id,cart_url,address_url)
              VALUES('CI-ORDER-2',$1,'https://example.com/cart','https://example.com/address')""",user)
        ticket=await conn.fetchval("INSERT INTO support_tickets(user_id,subject) VALUES($1,'CI ticket') RETURNING id",user)
        with pytest.raises(asyncpg.UniqueViolationError):
            await conn.execute("INSERT INTO support_tickets(user_id,subject) VALUES($1,'Duplicate')",user)
        await conn.execute("INSERT INTO payments(order_id,kind,amount) VALUES($1,'SWIGGY_ORDER',100)",order)
        await conn.execute("DELETE FROM support_tickets WHERE id=$1",ticket)
        await conn.execute("DELETE FROM payments WHERE order_id=$1",order)
        await conn.execute("DELETE FROM orders WHERE id=$1",order)
        await conn.execute("DELETE FROM users WHERE id=$1",user)
    finally:
        await conn.close()
