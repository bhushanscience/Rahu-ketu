"""Independent Instamart Telegram provider mirror; shares only the authorized client pool."""
import asyncio
import logging
import os
import mst_userbot as mst

INSTAMART_BOT = os.environ.get("INSTAMART_BOT", "swiggyactivation_bot").strip().lstrip("@")
_ACTIVE = {}
_LOCK = asyncio.Lock()
# A client whose Instamart reset cannot be confirmed is deliberately held out
# of the shared pool; MST recovery must never reset the wrong provider.
_QUARANTINED = []


async def mirror_start(user_key):
    await mst.init()
    key = str(user_key)
    if key in _ACTIVE:
        await mirror_close(key)
    try:
        client = await asyncio.wait_for(mst._pool.get(), max(10, int(os.environ.get("INSTAMART_START_WAIT_SECONDS", "60"))))
    except asyncio.TimeoutError as exc:
        raise mst.MstError("Telegram user-session pool temporarily busy hai.") from exc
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
        # Do not send repeated /cancel attempts. One reset is allowed; if we
        # cannot observe a reply, retain the client outside the pool.
        try:
            await client.send_message(session.peer or INSTAMART_BOT, "/cancel")
            cleanup = await session._collect(timeout=8)
            if cleanup:
                mst._pool.put_nowait(client)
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
        mst._pool.put_nowait(session.c)
        return True
    except Exception:
        _QUARANTINED.append(session.c)
        logging.getLogger(__name__).warning("Instamart session cleanup unconfirmed; client held out of shared pool")
        return False
