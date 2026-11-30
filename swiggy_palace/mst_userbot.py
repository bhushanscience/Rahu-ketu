"""
MST Food Agent userbot (Telethon) - @mstfoodagent

Flow (screenshots ke hisaab se):
  /start -> Order Directly -> Restaurant Coupon + Extra off -> Start Order
  -> Swiggy Group Cart Link bhejo -> Swiggy Address Link bhejo
  -> Sync Cart & Apply Coupon -> Generate QR -> (customer pay kare) -> Verify
  -> "Payment Verified & Order Confirmed" + Tracking Link

Doremon bot se 4 functions call karo:

    info = await start_order(order_key, group_link, address_link)
        -> {"amount": "98", "bill_text": "...", "order_id": "...",
            "upi_intent": "upi://pay?...", "qr_bytes": b"..."}
        QR + amount customer ko bhejo.

    res = await confirm_payment(order_key)      # jab customer "Paid" dabaye
        -> {"ok": True, "tracking_link": "...", "order_id": "...", "text": "..."}
        ya {"ok": False, "error": "expired" / "timeout", "text": "..."}

    info = await regenerate_qr(order_key)       # QR expire ho jaye to
    await cancel_order(order_key)               # cancel / reject par

order_key = Doremon ka apna order id (string).

ENV (Render me daalo):
    API_ID, API_HASH
    SESSION_STRINGS   (ek ya zyada, comma se alag; har account ek time par 1 order)
Session string banane ke liye:  python mst_userbot.py login
Test ke liye:  python mst_userbot.py test <group_link> <address_link>
"""
import asyncio
import os
import re
import sys
import time
import logging
from datetime import datetime, timedelta, timezone

from telethon import TelegramClient
from telethon.sessions import StringSession

API_ID = int(os.environ.get("API_ID", "0"))
API_HASH = os.environ.get("API_HASH", "")
SESSION_STRINGS = [
    s.strip()
    for s in os.environ.get("SESSION_STRINGS", os.environ.get("SESSION_STRING", "")).split(",")
    if s.strip()
]
MST_BOT = os.environ.get("MST_BOT", "mstfoodagent")

# MST bot ke button names (text ka hissa kaafi hai)
BTN_ORDER_DIRECT = "Order Directly"
BTN_OFFER = "Restaurant Coupon"
BTN_START = "Start Order"
BTN_SYNC = "Sync Cart"
BTN_GEN_QR = "Generate QR"
BTN_VERIFY = "Verify"
BTN_NEW_QR = "Generate New QR"
BTN_CANCEL = "Cancel"

STEP_TIMEOUT = 25        # har step ka intezaar (sec)
VERIFY_TIMEOUT = 330     # payment verify ka max intezaar (MST bot 5 min me auto-verify karta hai)
VERIFY_RETRY = 45        # itne sec baad Verify dubara dabao
HOLD_MAX = 20 * 60       # account itni der se zyada order par atka na rahe


class MstError(Exception):
    pass


def _now():
    return datetime.now(timezone.utc) - timedelta(seconds=5)


def _find_button(msg, part):
    if not msg or not msg.buttons:
        return None
    for row in msg.buttons:
        for b in row:
            if part.lower() in (b.text or "").lower():
                return b
    return None


def _urls(msg):
    t = msg.message or ""
    urls = re.findall(r"https?://[^\s]+", t)
    for e in (msg.entities or []):
        u = getattr(e, "url", None)
        if u:
            urls.append(u)
    return list(dict.fromkeys(urls))


class MstSession:
    def __init__(self, client):
        self.c = client
        self.qr_msg_id = None
        self.timer = None

    async def _base(self):
        m = await self.c.get_messages(MST_BOT, limit=1)
        return m[0].id if m else 0

    async def _last_bot_text(self):
        msgs = await self.c.get_messages(MST_BOT, limit=5)
        for m in msgs:
            if not m.out and m.message:
                return m.message[:300]
        return ""

    async def _wait(self, base, since, text_has=None, button=None, photo=False, timeout=STEP_TIMEOUT):
        end = time.time() + timeout
        while time.time() < end:
            msgs = await self.c.get_messages(MST_BOT, limit=12)
            for m in msgs:  # newest first
                if m.out:
                    continue
                fresh = m.id > base or (m.edit_date and m.edit_date > since)
                if not fresh:
                    continue
                txt = (m.message or "").lower()
                if text_has and not any(t.lower() in txt for t in text_has):
                    continue
                if button and not _find_button(m, button):
                    continue
                if photo and not m.photo:
                    continue
                return m
            await asyncio.sleep(1.2)
        raise MstError(f"MST bot ne expected reply nahi diya. Last reply: {await self._last_bot_text()}")

    async def _click(self, m, part):
        b = _find_button(m, part)
        if not b:
            raise MstError(f"Button nahi mila: {part}")
        try:
            await b.click()
        except Exception as e:  # bot callback answer na de to ignore
            if "Timeout" not in type(e).__name__:
                raise

    async def _click_and_wait(self, m, part, **wait):
        base = await self._base()
        since = _now()
        await self._click(m, part)
        return await self._wait(base, since, **wait)

    async def _send_and_wait(self, text, **wait):
        base = await self._base()
        since = _now()
        await self.c.send_message(MST_BOT, text)
        return await self._wait(base, since, **wait)

    def _qr_info(self, m, bill_text):
        t = m.message or ""
        order_id = re.search(r"Order ID:\s*(\d+)", t)
        upi = re.search(r"upi://pay\?[^\s]+", t.replace("\n", ""))
        amount = re.search(r"Amount:\s*[₹Rs.\s]*([\d.,]+)", t)
        self.qr_msg_id = m.id
        return {
            "amount": amount.group(1) if amount else None,
            "bill_text": bill_text,
            "order_id": order_id.group(1) if order_id else None,
            "upi_intent": upi.group(0) if upi else None,
        }

    async def create(self, group_link, address_link):
        base = await self._base()
        since = _now()
        await self.c.send_message(MST_BOT, "/start")
        m = await self._wait(base, since, button=BTN_ORDER_DIRECT)
        m = await self._click_and_wait(m, BTN_ORDER_DIRECT, button=BTN_OFFER)
        m = await self._click_and_wait(m, BTN_OFFER, button=BTN_START)
        m = await self._click_and_wait(m, BTN_START, text_has=["Group Cart"])
        # session sirf 60 sec ka hai, isliye turant bhejo
        await self._send_and_wait(group_link, text_has=["Address Link"], timeout=40)
        m = await self._send_and_wait(address_link, button=BTN_SYNC, timeout=40)
        m = await self._click_and_wait(m, BTN_SYNC, button=BTN_GEN_QR, timeout=60)
        bill_text = m.message or ""
        m = await self._click_and_wait(m, BTN_GEN_QR, button=BTN_VERIFY, photo=True, timeout=60)
        info = self._qr_info(m, bill_text)
        if not info["amount"]:
            fp = re.search(r"Final Payable Amount:\s*[₹Rs.\s]*([\d.,]+)", bill_text)
            info["amount"] = fp.group(1) if fp else None
        info["qr_bytes"] = await m.download_media(bytes)
        return info

    async def regenerate(self):
        msgs = await self.c.get_messages(MST_BOT, limit=12)
        target = next((m for m in msgs if not m.out and _find_button(m, BTN_NEW_QR)), None)
        if not target:
            raise MstError("Generate New QR button nahi mila")
        m = await self._click_and_wait(target, BTN_NEW_QR, button=BTN_VERIFY, photo=True, timeout=60)
        info = self._qr_info(m, "")
        info["qr_bytes"] = await m.download_media(bytes)
        return info

    async def verify(self):
        if not self.qr_msg_id:
            raise MstError("QR bana hi nahi")
        base = await self._base()
        since = _now()
        last_click = 0
        end = time.time() + VERIFY_TIMEOUT
        while time.time() < end:
            if time.time() - last_click >= VERIFY_RETRY:
                qm = await self.c.get_messages(MST_BOT, ids=self.qr_msg_id)
                try:
                    await self._click(qm, BTN_VERIFY)
                except Exception:
                    pass  # button hat chuka ho sakta hai (order confirm ho gaya)
                last_click = time.time()
            msgs = await self.c.get_messages(MST_BOT, limit=12)
            for m in msgs:
                if m.out:
                    continue
                fresh = m.id > base or (m.edit_date and m.edit_date > since)
                if not fresh:
                    continue
                t = m.message or ""
                if "Payment Verified" in t or "Order Confirmed" in t:
                    urls = _urls(m)
                    track = next((u for u in urls if "track" in u.lower()), urls[0] if urls else None)
                    oid = re.search(r"Order ID:\s*(\d+)", t)
                    return {"ok": True, "tracking_link": track, "order_id": oid.group(1) if oid else None, "text": t}
                if "EXPIRED" in t.upper():
                    return {"ok": False, "error": "expired", "text": t}
            await asyncio.sleep(3)
        return {"ok": False, "error": "timeout", "text": await self._last_bot_text()}

    async def cancel(self):
        try:
            msgs = await self.c.get_messages(MST_BOT, limit=8)
            target = next((m for m in msgs if not m.out and _find_button(m, BTN_CANCEL)), None)
            if target:
                await self._click(target, BTN_CANCEL)
        except Exception:
            pass


# ---------------- account pool + public functions ----------------
# One process owns each Telegram account at a time. PostgreSQL will own the
# durable order queue; this manager only owns live Telegram connections.
log = logging.getLogger("mst_userbot")
_pool = None
_init_lock = asyncio.Lock()
_pool_lock = asyncio.Lock()
_active = {}
_starting = set()
_order_locks = {}
_blocked_accounts = set()
_clients_by_account = {}
_available_account_ids = set()
_leased_account_ids = set()


def _order_lock(order_key):
    key = str(order_key)
    lock = _order_locks.get(key)
    if lock is None:
        lock = asyncio.Lock()
        _order_locks[key] = lock
    return lock


async def init(blocked_accounts=None):
    """Initialize configured sessions, excluding persistently paused accounts."""
    if blocked_accounts:
        _blocked_accounts.update(str(x) for x in blocked_accounts)
    global _pool
    if _pool is not None:
        return
    async with _init_lock:
        if _pool is not None:
            return
        if API_ID <= 0 or not API_HASH:
            raise RuntimeError("API_ID / API_HASH environment variables set nahi hain")
        if not SESSION_STRINGS:
            raise RuntimeError("SESSION_STRINGS khali hai (private environment variable me set karo)")
        q = asyncio.Queue()
        connected = []
        seen_accounts = set()
        try:
            for index, session_string in enumerate(SESSION_STRINGS, start=1):
                client = TelegramClient(StringSession(session_string), API_ID, API_HASH)
                await client.connect()
                if not await client.is_user_authorized():
                    raise RuntimeError(f"Telegram session #{index} authorized nahi hai")
                connected.append(client)
                me = await client.get_me()
                client._mst_account_id = f"tg-{me.id}"
                if client._mst_account_id in seen_accounts:
                    raise RuntimeError(
                        f"Same Telegram account multiple SESSION_STRINGS me configured hai: {client._mst_account_id}"
                    )
                seen_accounts.add(client._mst_account_id)
                _clients_by_account[client._mst_account_id] = client
                if client._mst_account_id not in _blocked_accounts:
                    q.put_nowait(client)
                    _available_account_ids.add(client._mst_account_id)
                else:
                    log.warning("MST account %s is paused; not adding it to pool", client._mst_account_id)
        except Exception:
            for client in connected:
                try:
                    await client.disconnect()
                except Exception:
                    log.exception("Failed to disconnect partially initialized session")
            _clients_by_account.clear()
            _available_account_ids.clear()
            raise
        _pool = q
        log.info("MST session pool ready: %d authorized account(s)", q.qsize())


async def _return_client(client):
    """Return a healthy client once; blocked, leased or unauthorized accounts stay out."""
    if client is None or _pool is None:
        return
    account_id = str(getattr(client, "_mst_account_id", ""))
    try:
        if not client.is_connected():
            await client.connect()
        authorized = await client.is_user_authorized()
    except Exception:
        authorized = False
        log.exception("MST account %s could not be recovered", account_id)
    async with _pool_lock:
        _leased_account_ids.discard(account_id)
        if not authorized or account_id in _blocked_accounts:
            should_disconnect = True
        elif account_id in _available_account_ids:
            # Idempotent return: never insert the same Telegram client twice.
            should_disconnect = False
        else:
            _pool.put_nowait(client)
            _available_account_ids.add(account_id)
            should_disconnect = False
    if should_disconnect:
        if not authorized:
            log.error("MST account %s became unauthorized; keeping it out of the pool", account_id)
        try:
            await client.disconnect()
        except Exception:
            pass


async def _release(order_key):
    key = str(order_key)
    session = _active.pop(key, None)
    if session:
        if session.timer:
            session.timer.cancel()
            session.timer = None
        await _return_client(session.c)
        log.info("Released MST session for order %s", key)


async def _take_client(wait_free):
    """Take one account and atomically mark it leased, respecting concurrent pauses."""
    deadline = time.monotonic() + max(0, wait_free)
    while True:
        remaining = max(0, deadline - time.monotonic())
        try:
            client = await asyncio.wait_for(_pool.get(), remaining)
        except asyncio.TimeoutError:
            raise MstError("Saare userbot accounts busy hain; order persistent queue me wait kare")
        account_id = str(getattr(client, "_mst_account_id", ""))
        async with _pool_lock:
            _available_account_ids.discard(account_id)
            if account_id in _blocked_accounts:
                blocked = True
            else:
                _leased_account_ids.add(account_id)
                blocked = False
        if blocked:
            try:
                await client.disconnect()
            except Exception:
                pass
            if time.monotonic() >= deadline:
                raise MstError("MST account paused hai; available account ka wait timeout ho gaya")
            continue
        return client


async def start_order(order_key, group_link, address_link, wait_free=60):
    key = str(order_key)
    await init()
    # Reserve the key before waiting for an account. Concurrent duplicate calls
    # cannot both create an MST order for the same Doremon order.
    async with _pool_lock:
        if key in _active or key in _starting:
            raise MstError("Is order ka MST session pehle se chal raha hai")
        _starting.add(key)
    client = None
    try:
        client = await _take_client(wait_free)
        if not client.is_connected():
            await client.connect()
        if not await client.is_user_authorized():
            raise MstError("Allocated Telegram account authorized nahi hai")
        session = MstSession(client)
        info = await session.create(group_link, address_link)
        info["account_id"] = str(getattr(client, "_mst_account_id", "unknown"))
        # Publish as active only after MST successfully creates the QR.
        _active[key] = session
        session.timer = asyncio.get_running_loop().call_later(
            HOLD_MAX, lambda: asyncio.create_task(cancel_order(key))
        )
        log.info("MST order %s started", key)
        client = None  # ownership transferred to _active
        return info
    except Exception:
        if client is not None:
            try:
                # Best-effort cancel only if the MST flow got far enough.
                await MstSession(client).cancel()
            except Exception:
                log.exception("MST cleanup failed for order %s", key)
            await _return_client(client)
        raise
    finally:
        async with _pool_lock:
            _starting.discard(key)


async def confirm_payment(order_key):
    key = str(order_key)
    lock = _order_lock(key)
    async with lock:
        session = _active.get(key)
        if not session:
            raise MstError("Is order ka active MST session nahi mila; restart recovery required")
        result = await session.verify()
        if result.get("ok"):
            await _release(key)
        return result


async def regenerate_qr(order_key):
    key = str(order_key)
    async with _order_lock(key):
        session = _active.get(key)
        if not session:
            raise MstError("Is order ka active MST session nahi mila")
        account_id = str(getattr(session.c, "_mst_account_id", "unknown"))
        if account_id in _blocked_accounts:
            raise MstError("MST account 3 unpaid QR ke baad paused hai; admin review required")
        info = await session.regenerate()
        info["account_id"] = str(getattr(session.c, "_mst_account_id", "unknown"))
        return info


async def cancel_order(order_key):
    key = str(order_key)
    async with _order_lock(key):
        session = _active.get(key)
        if session:
            try:
                await session.cancel()
            finally:
                await _release(key)


async def block_account(account_id):
    """Atomically pause an account and remove it from the available pool."""
    account_id = str(account_id)
    to_disconnect = []
    async with _pool_lock:
        _blocked_accounts.add(account_id)
        if _pool is not None:
            keep = []
            while True:
                try:
                    client = _pool.get_nowait()
                except asyncio.QueueEmpty:
                    break
                cid = str(getattr(client, "_mst_account_id", ""))
                if cid == account_id:
                    _available_account_ids.discard(cid)
                    to_disconnect.append(client)
                else:
                    keep.append(client)
            for client in keep:
                _pool.put_nowait(client)
    for client in to_disconnect:
        try:
            await client.disconnect()
        except Exception:
            log.exception("Could not disconnect paused MST account %s", account_id)


async def unblock_account(account_id):
    """Reconnect and return an administratively unpaused account exactly once."""
    account_id = str(account_id)
    async with _pool_lock:
        if account_id in _leased_account_ids or any(
            str(getattr(s.c, "_mst_account_id", "")) == account_id for s in _active.values()
        ):
            raise MstError("Account par active MST order hai; order settle/cancel hone ke baad unpause karein")
        if account_id in _available_account_ids:
            _blocked_accounts.discard(account_id)
            return
        client = _clients_by_account.get(account_id)
        if client is None:
            raise MstError("Account runtime me nahi mila; service restart ke baad retry karein")
    if not client.is_connected():
        await client.connect()
    if not await client.is_user_authorized():
        raise MstError("Telegram account authorized nahi hai")
    async with _pool_lock:
        if account_id in _leased_account_ids:
            raise MstError("Account par naya MST order start ho gaya; baad me retry karein")
        if account_id not in _available_account_ids:
            _blocked_accounts.discard(account_id)
            _pool.put_nowait(client)
            _available_account_ids.add(account_id)


def session_pool_status():
    """Non-secret operational snapshot for the admin panel."""
    return {
        "configured_accounts": len(SESSION_STRINGS),
        "available_accounts": _pool.qsize() if _pool is not None else 0,
        "active_orders": len(_active),
        "starting_orders": len(_starting),
        "active_order_keys": list(_active.keys()),
        "paused_accounts": sorted(_blocked_accounts),
    }


# ---------------- login / test ----------------
async def _login():
    async with TelegramClient(StringSession(), API_ID, API_HASH) as c:
        print("\nSESSION_STRING (isse SESSION_STRINGS env me daalo):\n")
        print(c.session.save())


async def _test(group_link, address_link):
    info = await start_order("test", group_link, address_link)
    print({k: v for k, v in info.items() if k != "qr_bytes"})
    with open("qr_test.jpg", "wb") as f:
        f.write(info["qr_bytes"] or b"")
    print("QR qr_test.jpg me save hua. Payment karke Enter dabao...")
    input()
    print(await confirm_payment("test"))


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "login":
        asyncio.run(_login())
    elif len(sys.argv) > 3 and sys.argv[1] == "test":
        asyncio.run(_test(sys.argv[2], sys.argv[3]))
    else:
        print(__doc__)