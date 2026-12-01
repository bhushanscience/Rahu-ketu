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


@pytest.mark.asyncio
async def test_tatkal_queue_order_history_and_rider_schema():
    conn = await asyncpg.connect(os.environ["DATABASE_URL"])
    uid = 9911223388
    try:
        await conn.execute((ROOT/"schema.sql").read_text())
        session_order = await conn.fetchval("INSERT INTO dm_orders(user_id,customer_name,status,interaction_type) VALUES($1,'Queue Test','session','service_session') RETURNING id", uid)
        food_order = await conn.fetchval("INSERT INTO dm_orders(user_id,customer_name,status,interaction_type) VALUES($1,'Queue Test','new','food_order') RETURNING id", uid)
        await conn.execute("INSERT INTO dm_mirror_queue(user_id,order_id,customer_name,status) VALUES($1,$2,'Queue Test','active')", uid, session_order)
        with pytest.raises(asyncpg.UniqueViolationError):
            await conn.execute("INSERT INTO dm_mirror_queue(user_id,order_id,customer_name,status) VALUES($1,$2,'Second Customer','active')", uid+1, session_order)
        await conn.execute("INSERT INTO dm_order_interactions(order_id,user_id,direction,kind,body) VALUES($1,$2,'customer','text','test interaction')", session_order, uid)
        await conn.execute("INSERT INTO dm_order_rider_history(order_id,rider_number,tracking_url,updated_by) VALUES($1,'RIDER-TEST','https://example.com/track',$2)", food_order, uid)
        proof_id = await conn.fetchval("INSERT INTO dm_late_payment_proofs(order_id,user_id,file_id) VALUES($1,$2,$3) RETURNING id", food_order, uid, "ci-proof-file")
        await conn.execute("UPDATE dm_late_payment_proofs SET status=$2,reviewed_by=$3,reviewed_at=now() WHERE id=$1", proof_id, "verified", uid)
        assert await conn.fetchval("SELECT status FROM dm_late_payment_proofs WHERE id=$1", proof_id) == "verified"
        assert await conn.fetchval("SELECT rider_tracking_url FROM dm_orders WHERE id=$1", food_order) is None
        history_count = await conn.fetchval("SELECT COUNT(*) FROM dm_order_interactions i JOIN dm_orders o ON o.id=i.order_id WHERE i.user_id=$1 AND o.interaction_type='service_session'", uid)
        assert history_count == 1
        my_orders_count = await conn.fetchval("SELECT COUNT(*) FROM dm_orders WHERE user_id=$1 AND interaction_type='food_order'", uid)
        assert my_orders_count == 1
    finally:
        await conn.execute("DELETE FROM dm_mirror_queue WHERE user_id IN ($1,$2)", uid, uid+1)
        await conn.execute("DELETE FROM dm_orders WHERE user_id IN ($1,$2)", uid, uid+1)
        await conn.close()
