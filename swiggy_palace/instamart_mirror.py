"""Independent Instamart Telegram mirror with its own client pool.

It reuses the already configured Telegram account session strings and API
credentials, but creates separate Telethon clients so MST order traffic cannot
consume Instamart's available slots or share provider-dialog state.
"""
import asyncio
import logging
import os

import mst_userbot as mst

INSTAMART_BOT = os.environ.get("INSTAMART_BOT", "swiggyactivation_bot").strip().lstrip("@")
_ACTIVE = {}
_LOCK = asyncio.Lock()
_POOL = None
_INIT_LOCK = asyncio.Lock()
_QUARANTINED = []


async def init():
    global _POOL
    if _POOL is not None:
        return
    async with _INIT_LOCK:
        if _POOL is not None:
            return
        if not mst.SESSION_STRINGS:
            raise mst.MstError("Telegram user-session configuration missing.")
        pool = asyncio.Queue()
        created = []
        try:
            for session_string in mst.SESSION_STRINGS:
                client = mst.TelegramClient(
                    mst.StringSession(session_string), mst.API_ID, mst.API_HASH
                )
                await client.connect()
                if not await client.is_user_authorized():
                    await client.disconnect()
                    raise mst.MstError("Configured Telegram user session is not authorized.")
                me = await client.get_me()
                if getattr(me, "bot", False):
                    await client.disconnect()
                    raise mst.MstError("Instamart mirror requires an authorized personal Telegram account.")
                created.append(client)
                pool.put_nowait(client)
            _POOL = pool
            logging.getLogger(__name__).info(
                "Instamart isolated session pool ready; slots=%s", pool.qsize()
            )
        except Exception:
            for client in created:
                try:
                    await client.disconnect()
                except Exception:
                    pass
            raise


async def mirror_start(user_key):
    await init()
    key = str(user_key)
    if key in _ACTIVE:
        await mirror_close(key)
    try:
        client = await asyncio.wait_for(
            _POOL.get(),
            max(10, int(os.environ.get("INSTAMART_START_WAIT_SECONDS", "60")))
        )
    except asyncio.TimeoutError as exc:
        raise mst.MstError("Instamart user-session pool busy hai; current sessions finish hone ka wait karein.") from exc

    session = mst.MstMirrorSession(client, target_bot=INSTAMART_BOT)
    try:
        peer = await client.get_entity(INSTAMART_BOT)
        if not getattr(peer, "bot", False):
            raise mst.MstError(f"Configured Instamart target @{INSTAMART_BOT} is not a Telegram bot")
        session.peer = peer
        updates = await session.start()
        _ACTIVE[key] = session
        return updates
    except Exception:
        try:
            await client.send_message(session.peer or INSTAMART_BOT, "/cancel")
            cleanup = await session._collect(timeout=8)
            if cleanup:
                _POOL.put_nowait(client)
            else:
                _QUARANTINED.append(client)
        except Exception:
            _QUARANTINED.append(client)
        raise


async def mirror_send(user_key, value):
    session = _ACTIVE.get(str(user_key))
    if not session:
        raise mst.MstError("Instamart session expire ho gaya; option dobara open karein.")
    return await session.send_text(value)


async def mirror_send_media(user_key, data, caption="", filename="upload.jpg"):
    session = _ACTIVE.get(str(user_key))
    if not session:
        raise mst.MstError("Instamart session expire ho gaya; option dobara open karein.")
    return await session.send_media(data, caption, filename)


async def mirror_click(user_key, message_id, row, col):
    session = _ACTIVE.get(str(user_key))
    if not session:
        raise mst.MstError("Instamart session expire ho gaya; option dobara open karein.")
    return await session.click(message_id, row, col)


async def mirror_close(user_key):
    key = str(user_key)
    session = _ACTIVE.pop(key, None)
    if not session:
        return True
    try:
        await session.c.send_message(session.peer or INSTAMART_BOT, "/cancel")
        updates = await session._collect(timeout=8)
        if not updates:
            raise mst.MstError("Instamart reset reply not confirmed; session isolated from pool")
        _POOL.put_nowait(session.c)
        return True
    except Exception:
        _QUARANTINED.append(session.c)
        logging.getLogger(__name__).warning(
            "Instamart cleanup unconfirmed; client held out of Instamart pool"
        )
        return False
