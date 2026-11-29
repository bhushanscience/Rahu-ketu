import os
from pathlib import Path
import asyncpg

DATABASE_URL = os.environ["DATABASE_URL"]
SCHEMA = "doremoon_swiggy"

async def connect():
    conn = await asyncpg.connect(DATABASE_URL)
    await conn.execute(f'CREATE SCHEMA IF NOT EXISTS {SCHEMA}')
    await conn.execute(f'SET search_path TO {SCHEMA}')
    return conn

async def init_database():
    conn = await asyncpg.connect(DATABASE_URL)
    try:
        await conn.execute("SELECT pg_advisory_lock(781204119)")
        await conn.execute(f'CREATE SCHEMA IF NOT EXISTS {SCHEMA}')
        await conn.execute(f'SET search_path TO {SCHEMA}')
        base = Path(__file__).with_name("schema.sql").read_text(encoding="utf-8")
        migration = (Path(__file__).parent / "migrations" / "002_complete_workflows.sql").read_text(encoding="utf-8")
        migration_003 = (Path(__file__).parent / "migrations" / "003_admin_complete.sql").read_text(encoding="utf-8")
        migration_004 = (Path(__file__).parent / "migrations" / "004_notification_attachments.sql").read_text(encoding="utf-8")
        migration_005 = (Path(__file__).parent / "migrations" / "005_review_moderation.sql").read_text(encoding="utf-8")
        await conn.execute(base)
        await conn.execute(migration)
        await conn.execute(migration_003)
        await conn.execute(migration_004)
        await conn.execute(migration_005)
        await conn.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS terms_version TEXT")
        await conn.execute("SELECT pg_advisory_unlock(781204119)")
    finally:
        await conn.close()
