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
import io
import logging
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone

from telethon import TelegramClient, functions, types
from telethon.sessions import StringSession

API_ID = int(os.environ.get("API_ID", "0"))
API_HASH = os.environ.get("API_HASH", "")
SESSION_STRINGS = [
    s.strip()
    for s in os.environ.get("SESSION_STRINGS", os.environ.get("SESSION_STRING", "")).split(",")
    if s.strip()
]
MST_BOT = os.environ.get("MST_BOT", "mstfoodagent").strip().lstrip("@")
if not re.fullmatch(r"[A-Za-z0-9_]{5,32}", MST_BOT):
    raise RuntimeError("MST_BOT must be a Telegram bot username, with or without @")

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
MST_QUEUE_WAIT_SECONDS = max(60, int(os.environ.get("MST_QUEUE_WAIT_SECONDS", "900")))
MST_MIRROR_START_WAIT_SECONDS = max(10, int(os.environ.get("MST_MIRROR_START_WAIT_SECONDS", "60")))
MAX_PARALLEL_ORDER_TARGET = 15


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
        self.quote_msg_id = None
        self.quote_text = ""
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

    async def _wait_for_quantity_or_sync(self, quantity, timeout=40):
        """Wait for the provider quantity step, select the exact requested quantity, then confirm Sync Cart."""
        quantity = int(quantity)
        if not 1 <= quantity <= 999:
            raise MstError("Selected quantity must be between 1 and 999")

        base = await self._base()
        since = _now()
        deadline = time.time() + timeout
        prompt = None
        while time.time() < deadline:
            messages = await self.c.get_messages(MST_BOT, limit=12)
            for msg in messages:
                if msg.out:
                    continue
                fresh = msg.id > base or (msg.edit_date and msg.edit_date > since)
                if not fresh:
                    continue
                if _find_button(msg, BTN_SYNC):
                    return msg

                body = (msg.message or "").strip()
                buttons = [b for row in (msg.buttons or []) for b in row]
                quantity_prompt = bool(re.search(
                    r"quantity|how many|select (?:the )?(?:qty|quantity)|number of (?:items|products)",
                    body, re.IGNORECASE,
                ))
                numeric_buttons = [
                    b for b in buttons
                    if re.fullmatch(r"\s*(\d+)\s*(?:x|items?)?\s*", (b.text or ""), re.IGNORECASE)
                ]
                if quantity_prompt or numeric_buttons:
                    prompt = msg
                    def button_quantity(button):
                        match = re.match(r"\s*(\d+)", button.text or "")
                        return int(match.group(1)) if match else None

                    exact = next((b for b in numeric_buttons if button_quantity(b) == quantity), None)
                    action_base, action_since = await self._base(), _now()
                    if numeric_buttons:
                        if exact is None:
                            choices = ", ".join(b.text for b in numeric_buttons)
                            raise MstError(
                                f"Provider quantity options do not include requested quantity {quantity} (available: {choices})"
                            )
                        try:
                            await exact.click()
                        except Exception as exc:
                            if "Timeout" not in type(exc).__name__:
                                raise
                    else:
                        await self.c.send_message(MST_BOT, str(quantity))

                    # The next provider state must expose Sync Cart; this confirms
                    # that the selected quantity step was accepted before checkout.
                    return await self._wait(
                        action_base, action_since, button=BTN_SYNC, timeout=STEP_TIMEOUT
                    )
            await asyncio.sleep(1.2)

        last = await self._last_bot_text()
        if prompt is None:
            raise MstError(
                f"Provider did not show a quantity selector or Sync Cart after address. Last reply: {last}"
            )
        raise MstError(
            f"Provider did not confirm quantity {quantity} before Sync Cart. Last reply: {last}"
        )

    def _qr_info(self, m, bill_text):
        t = m.message or ""
        order_id = re.search(r"Order ID:\s*(\d+)", t)
        upi = re.search(r"upi://pay\?[^\s]+", t.replace("\n", ""))
        amount = re.search(r"Amount:\s*[₹Rs.\s]*([\d.,]+)", t)
        if m.photo:
            self.qr_msg_id = m.id
        return {
            "amount": amount.group(1) if amount else None,
            "bill_text": bill_text,
            "order_id": order_id.group(1) if order_id else None,
            "upi_intent": upi.group(0) if upi else None,
        }

    async def create_quote(self, group_link, address_link, quantity=1):
        quantity = int(quantity)
        if not 1 <= quantity <= 999:
            raise MstError("Selected quantity must be between 1 and 999")
        base = await self._base()
        since = _now()
        await self.c.send_message(MST_BOT, "/start")
        m = await self._wait(base, since, button=BTN_ORDER_DIRECT)
        m = await self._click_and_wait(m, BTN_ORDER_DIRECT, button=BTN_OFFER)
        m = await self._click_and_wait(m, BTN_OFFER, button=BTN_START)
        m = await self._click_and_wait(m, BTN_START, text_has=["Group Cart"])
        await self._send_and_wait(group_link, text_has=["Address Link"], timeout=40)
        await self.c.send_message(MST_BOT, address_link)
        m = await self._wait_for_quantity_or_sync(quantity, timeout=40)
        m = await self._click_and_wait(m, BTN_SYNC, button=BTN_GEN_QR, timeout=60)
        self.quote_msg_id = int(m.id)
        self.quote_text = m.message or ""
        amount = re.search(
            r"(?:Final Payable Amount|Amount)\s*:\s*[₹Rs.\s]*([\d,]+(?:\.\d{1,2})?)",
            self.quote_text, re.IGNORECASE,
        )
        order_id = re.search(r"Order ID:\s*(\d+)", self.quote_text, re.IGNORECASE)
        return {
            "amount": amount.group(1) if amount else None,
            "bill_text": self.quote_text,
            "order_id": order_id.group(1) if order_id else None,
        }

    async def generate_qr(self):
        if self.qr_msg_id:
            return await self.regenerate()
        if not self.quote_msg_id:
            raise MstError("MST quotation session nahi mila")
        quote_message = await self.c.get_messages(MST_BOT, ids=self.quote_msg_id)
        if not quote_message or not _find_button(quote_message, BTN_GEN_QR):
            raise MstError("MST quotation expired or Generate QR option unavailable")
        m = await self._click_and_wait(
            quote_message, BTN_GEN_QR, button=BTN_VERIFY, photo=True, timeout=60
        )
        info = self._qr_info(m, self.quote_text)
        if not info["amount"]:
            fp = re.search(r"Final Payable Amount:\s*[₹Rs.\s]*([\d.,]+)", self.quote_text, re.IGNORECASE)
            info["amount"] = fp.group(1) if fp else None
        info["qr_bytes"] = await m.download_media(bytes)
        return info

    async def create(self, group_link, address_link, quantity=1):
        await self.create_quote(group_link, address_link, quantity)
        return await self.generate_qr()

    async def regenerate(self):
        msgs = await self.c.get_messages(MST_BOT, limit=12)
        target = next((m for m in msgs if not m.out and _find_button(m, BTN_NEW_QR)), None)
        if not target:
            raise MstError("Generate New QR button nahi mila")
        m = await self._click_and_wait(target, BTN_NEW_QR, button=BTN_VERIFY, photo=True, timeout=60)
        info = self._qr_info(m, "")
        info["qr_bytes"] = await m.download_media(bytes)
        return info

    async def verify(self, timeout=None):
        if not self.qr_msg_id:
            raise MstError("QR bana hi nahi")
        base = await self._base()
        since = _now()
        last_click = 0
        end = time.time() + (VERIFY_TIMEOUT if timeout is None else max(5, int(timeout)))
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
        """Ask MST Agent to cancel the pending quotation and verify its home state."""
        try:
            msgs = await self.c.get_messages(MST_BOT, limit=8)
            target = next((m for m in msgs if not m.out and _find_button(m, BTN_CANCEL)), None)
            if target:
                await self._click(target, BTN_CANCEL)
            else:
                await self.c.send_message(MST_BOT, "/cancel")
            if not await _wait_for_provider_home(self.c, peer=MST_BOT, timeout=20):
                raise MstError("MST Agent did not confirm cancellation/reset; provider client quarantined")
            return True
        except Exception as exc:
            active_key = next((k for k, v in _active.items() if v is self), None)
            _quarantine_mirror_client(self.c, exc, user_key=active_key)
            return False


# ---------------- account pool + public functions ----------------
_pool = None
_active = {}
_MST_CLIENTS_BY_ID = {}
_MST_BLOCKED_ACCOUNTS = {x.strip() if x.strip().startswith("tg-") else "tg-" + x.strip() for x in os.environ.get("MST_BLOCKED_ACCOUNTS", "").split(",") if x.strip()}
_MIRROR_RECOVERY_TASK = None
_MIRROR_RECOVERY_LOCK = None
_MIRROR_RECOVERY_INTERVAL = min(5, max(1, int(os.environ.get("MST_MIRROR_RECOVERY_INTERVAL", "5"))))
_MIRROR_RECOVERY_MAX_WAIT = max(60, int(os.environ.get("MST_MIRROR_RECOVERY_MAX_WAIT", "300")))


async def init():
    global _pool, _MST_CLIENTS_BY_ID
    if _pool is not None:
        _ensure_mirror_recovery_task()
        return
    if not SESSION_STRINGS:
        raise RuntimeError("SESSION_STRINGS khali hai (python mst_userbot.py login se banao)")
    q = asyncio.Queue()
    seen_accounts = set()
    connected = []
    _MST_CLIENTS_BY_ID = {}
    for session_string in SESSION_STRINGS:
        c = TelegramClient(StringSession(session_string), API_ID, API_HASH)
        await c.connect()
        connected.append(c)
        if not await c.is_user_authorized():
            await c.disconnect()
            raise RuntimeError("Ek session string valid nahi hai, dubara login karo")
        me = await c.get_me()
        if getattr(me, "bot", False):
            await c.disconnect()
            raise RuntimeError(
                "SESSION_STRINGS me bot-auth session mila. MST automation ke liye "
                "authorized personal Telegram user-account session chahiye; bot token/session nahi."
            )
        if me.id in seen_accounts:
            await c.disconnect()
            raise RuntimeError(
                "SESSION_STRINGS me same Telegram account duplicate hai. Har parallel slot ke liye "
                "alag authorized account session use karo."
            )
        seen_accounts.add(me.id)
        account_id = "tg-" + str(me.id)
        c._mst_account_id = account_id
        _MST_CLIENTS_BY_ID[account_id] = c
        if account_id not in _MST_BLOCKED_ACCOUNTS:
            q.put_nowait(c)
        else:
            await c.disconnect()
    _pool = q
    _ensure_mirror_recovery_task()


def _client_is_quarantined(client):
    return any(record.get("client") is client for record in _MIRROR_QUARANTINED)


def _release(key):
    session = _active.pop(key, None)
    if session:
        if session.timer:
            session.timer.cancel()
        # A failed cleanup must never put an uncertain provider session back
        # into the healthy pool; only the recovery worker may release it.
        if _pool is not None and not _client_is_quarantined(session.c):
            _pool.put_nowait(session.c)


async def quote_order(order_key, group_link, address_link, quantity=1, wait_free=MST_QUEUE_WAIT_SECONDS):
    """Reserve one provider client and stop at the confirmed quotation, before QR generation."""
    await init()
    if order_key in _active:
        raise MstError("Is order ka MST session pehle se chal raha hai")
    try:
        client = await asyncio.wait_for(_pool.get(), wait_free)
    except asyncio.TimeoutError as exc:
        raise MstError("Saare userbot accounts abhi busy hain, thodi der baad try karo") from exc
    session = MstSession(client)
    try:
        info = await session.create_quote(group_link, address_link, quantity)
    except Exception:
        await session.cancel()
        if _pool is not None and not _client_is_quarantined(client):
            _pool.put_nowait(client)
        raise
    _active[order_key] = session
    session.timer = asyncio.get_event_loop().call_later(
        HOLD_MAX, lambda: asyncio.ensure_future(cancel_order(order_key))
    )
    return info


async def generate_qr(order_key):
    """Generate the provider QR only after the customer explicitly chooses Pay Now."""
    session = _active.get(order_key)
    if not session:
        raise MstError("Is order ka active quotation session nahi mila")
    return await session.generate_qr()


async def start_order(order_key, group_link, address_link, quantity=1, wait_free=MST_QUEUE_WAIT_SECONDS):
    await init()
    if order_key in _active:
        raise MstError("Is order ka MST session pehle se chal raha hai")
    try:
        client = await asyncio.wait_for(_pool.get(), wait_free)
    except asyncio.TimeoutError:
        raise MstError("Saare userbot accounts abhi busy hain, thodi der baad try karo")
    s = MstSession(client)
    try:
        info = await s.create(group_link, address_link, quantity)
    except Exception:
        await s.cancel()
        if _pool is not None and not _client_is_quarantined(client):
            _pool.put_nowait(client)
        raise
    _active[order_key] = s
    s.timer = asyncio.get_event_loop().call_later(
        HOLD_MAX, lambda: asyncio.ensure_future(cancel_order(order_key))
    )
    return info


async def confirm_payment(order_key, timeout=None):
    s = _active.get(order_key)
    if not s:
        raise MstError("Is order ka active MST session nahi mila")
    res = await s.verify(timeout=timeout)
    if res.get("ok"):
        _release(order_key)
    elif res.get("error") == "expired":
        # Release only after the provider confirms reset. Otherwise keep the
        # uncertain client quarantined for the recovery worker.
        cancelled = await s.cancel()
        if cancelled:
            _release(order_key)
        else:
            if s.timer:
                s.timer.cancel()
            _active.pop(order_key, None)
    return res


async def regenerate_qr(order_key):
    s = _active.get(order_key)
    if not s:
        raise MstError("Is order ka active MST session nahi mila")
    return await s.regenerate()


async def cancel_order(order_key):
    s = _active.get(order_key)
    if not s:
        return False
    confirmed = await s.cancel()
    if confirmed:
        _release(order_key)
    else:
        if s.timer:
            s.timer.cancel()
        _active.pop(order_key, None)
    return bool(confirmed)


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



# ---------------- customer-facing MST menu mirror ----------------
# Each customer temporarily leases one authorized client from the shared pool.
# No second Telegram poller/client is created, and the account is returned on exit/idle.
_MIRROR_ACTIVE = {}
# Quarantined records retain client + retry metadata until provider state is verified.
_MIRROR_QUARANTINED = []
_MIRROR_CLOSING = set()
# Bot-side DB watchdog enforces the 45-second policy; this is a later safety fallback.
_MIRROR_IDLE_SECONDS = 60


class MstMirrorSession:
    def __init__(self, client):
        self.c = client
        self.peer = None
        self.seen = {}
        self.lock = asyncio.Lock()
        self.timer = None

    @staticmethod
    def _safe_text(value):
        text = str(value or "")
        text = re.sub(r"(?i)@mstfoodagent", "support", text)
        text = re.sub(r"(?i)\\bMST(?:\\s+Food)?\\s+Agent(?:\\s+Bot)?\\b", "Food Support", text)
        return text[:3900]

    @staticmethod
    def _cleanup_confirmed(updates):
        """Accept cleanup only when provider text or its main-menu buttons confirm it."""
        texts = []
        button_labels = []
        for update in updates or []:
            texts.append(str(update.get("text") or ""))
            for row in update.get("buttons") or []:
                button_labels.extend(
                    str(button.get("text") or "").strip().casefold()
                    for button in row
                )
        body = " ".join(texts).casefold()
        confirmations = (
            "session closed", "session cancelled", "session canceled",
            "request cancelled", "request canceled", "cancelled successfully",
            "canceled successfully", "main menu", "start again",
            "request has been cancelled", "request has been canceled",
        )
        if any(token in body for token in confirmations):
            return True
        # Some provider builds send a blank menu message and expose the home
        # state only through its inline keyboard. Require the distinctive root
        # action; generic buttons such as Back/Cancel are not sufficient.
        return any("order directly" in label for label in button_labels)

    def _pause_timer(self):
        if self.timer:
            self.timer.cancel()
            self.timer = None

    def _touch(self, key):
        self._pause_timer()
        loop = asyncio.get_running_loop()
        self.timer = loop.call_later(
            _MIRROR_IDLE_SECONDS,
            lambda: asyncio.create_task(_idle_close(key))
        )

    async def _collect(self, timeout=10):
        end = time.monotonic() + max(2, timeout)
        quiet_until = None
        updates = []
        while time.monotonic() < end:
            messages = await self.c.get_messages(self.peer or MST_BOT, limit=20)
            for msg in reversed(messages):
                if msg.out or getattr(msg, "action", None):
                    continue
                buttons = []
                for ri, row in enumerate(msg.buttons or []):
                    row_items = []
                    for ci, button in enumerate(row):
                        label = (getattr(button, "text", None) or "Open")[:60]
                        url = getattr(button, "url", None)
                        row_items.append({"text": label, "url": url, "row": ri, "col": ci})
                    if row_items:
                        buttons.append(row_items)
                media_id = getattr(getattr(msg, "photo", None), "id", None)
                if media_id is None:
                    media_id = getattr(getattr(msg, "document", None), "id", None)
                fingerprint = (
                    msg.edit_date.isoformat() if msg.edit_date else "",
                    msg.message or "",
                    str(media_id or ""),
                    repr([[x["text"] + (x["url"] or "") for x in row] for row in buttons]),
                )
                if self.seen.get(int(msg.id)) == fingerprint:
                    continue
                self.seen[int(msg.id)] = fingerprint
                media = None
                media_kind = None
                if msg.photo or msg.document:
                    try:
                        media = await msg.download_media(bytes)
                        media_kind = "photo" if msg.photo else "document"
                    except Exception:
                        logging.getLogger(__name__).warning("MST mirror media download failed")
                updates.append({
                    "message_id": int(msg.id),
                    "text": self._safe_text(msg.message),
                    "buttons": buttons,
                    "media": media,
                    "media_kind": media_kind,
                })
                quiet_until = time.monotonic() + 1.2
            if updates and quiet_until and time.monotonic() >= quiet_until:
                break
            await asyncio.sleep(0.8)
        return updates

    async def start(self):
        base = await self.c.get_messages(self.peer or MST_BOT, limit=20)
        for msg in base:
            buttons = []
            for row in msg.buttons or []:
                buttons.append([{
                    "text": (getattr(button, "text", None) or "Open")[:60],
                    "url": getattr(button, "url", None),
                } for button in row])
            media_id = getattr(getattr(msg, "photo", None), "id", None)
            if media_id is None:
                media_id = getattr(getattr(msg, "document", None), "id", None)
            fingerprint = (
                msg.edit_date.isoformat() if msg.edit_date else "",
                msg.message or "",
                str(media_id or ""),
                repr([[x["text"] + (x["url"] or "") for x in row] for row in buttons]),
            )
            self.seen[int(msg.id)] = fingerprint
        # Resolve the configured username before sending so a typo, missing
        # access, or invalid peer fails explicitly instead of silently creating
        # an empty "active" mirror session.
        self.peer = await self.c.get_entity(MST_BOT)
        if not getattr(self.peer, "bot", False):
            raise MstError(f"Configured MST target @{MST_BOT} is not a Telegram bot")
        # Retry startup if the provider is slow or temporarily misses the first
        # /start. Keep retries bounded to avoid flooding or creating endless sessions.
        retries = max(1, min(5, int(os.environ.get("MST_START_RETRIES", "3"))))
        last_error = None
        for attempt in range(1, retries + 1):
            try:
                await self.c.send_message(self.peer, "/start")
                updates = await self._collect(timeout=15)
                if updates:
                    return updates
                last_error = MstError(
                    f"@{MST_BOT} ne /start attempt {attempt}/{retries} par reply nahi diya."
                )
            except Exception as exc:
                last_error = exc
                logging.getLogger(__name__).warning(
                    "MST provider /start attempt %s/%s failed: %s",
                    attempt, retries, type(exc).__name__,
                )
            if attempt < retries:
                await asyncio.sleep(min(8, 2 ** attempt))
        raise MstError(
            f"@{MST_BOT} ne {retries} bounded /start attempts ke baad bhi reply nahi diya. "
            "Request retry limit tak bheji gayi; provider unavailable ho sakta hai."
        ) from last_error

    async def send_text(self, text):
        value = str(text or "").strip()
        if not value or len(value) > 3500:
            raise MstError("Message 1–3500 characters ka hona chahiye")
        async with self.lock:
            await self.c.send_message(self.peer or MST_BOT, value)
            return await self._collect(timeout=10)

    async def send_media(self, data, caption="", filename="upload.jpg"):
        if not data:
            raise MstError("Uploaded file empty hai")
        async with self.lock:
            stream = io.BytesIO(data)
            stream.name = filename[:100]
            await self.c.send_file(self.peer or MST_BOT, stream, caption=str(caption or "")[:900])
            return await self._collect(timeout=12)

    async def click(self, message_id, row, col):
        async with self.lock:
            msg = await self.c.get_messages(self.peer or MST_BOT, ids=int(message_id))
            rows = getattr(msg, "buttons", None) if msg else None
            if not rows or int(row) < 0 or int(row) >= len(rows):
                raise MstError("Menu option ab available nahi hai; latest menu use karein")
            if int(col) < 0 or int(col) >= len(rows[int(row)]):
                raise MstError("Menu option ab available nahi hai; latest menu use karein")
            button = rows[int(row)][int(col)]
            if getattr(button, "url", None):
                raise MstError("Ye external link option hai; link button se open karein")
            await msg.click(i=int(row), j=int(col))
            return await self._collect(timeout=10)


def _quarantine_mirror_client(client, reason, user_key=None):
    """Keep an uncertain client out of circulation until recovery verifies provider state."""
    if any(item.get("client") is client for item in _MIRROR_QUARANTINED):
        return
    _MIRROR_QUARANTINED.append({
        "client": client,
        "reason": str(reason)[:240],
        "user_key": str(user_key) if user_key is not None else None,
        "attempts": 0,
        "next_attempt": time.monotonic() + _MIRROR_RECOVERY_INTERVAL,
    })


def _provider_home_visible(messages):
    """Only the newest incoming provider message can confirm the root menu."""
    for msg in messages or []:
        if getattr(msg, "out", False) or getattr(msg, "action", None):
            continue
        return bool(_find_button(msg, BTN_ORDER_DIRECT))
    return False


async def _wait_for_provider_home(client, peer=None, timeout=20):
    """Verify the provider's actual latest home menu, independent of update fingerprints."""
    target = peer or MST_BOT
    deadline = time.monotonic() + max(3, int(timeout))
    while time.monotonic() < deadline:
        messages = await client.get_messages(target, limit=12)
        if _provider_home_visible(messages):
            return True
        await asyncio.sleep(1)
    return False


def mirror_is_quarantined(user_key):
    """Return whether this specific customer's mirror lease is quarantined."""
    key = str(user_key)
    return any(str(item.get("user_key")) == key for item in _MIRROR_QUARANTINED)


def mirror_pool_available():
    """Whether a verified provider client is currently available for queue promotion."""
    return _pool is not None and not _pool.empty()


def mirror_pool_configured():
    """Whether any real provider capacity exists, including leased or recovering clients."""
    return bool(
        _pool is not None
        and (
            not _pool.empty()
            or _active
            or _MIRROR_ACTIVE
            or _MIRROR_QUARANTINED
        )
    )


async def _recover_one_mirror_client(record):
    client = record["client"]
    if not client.is_connected():
        await client.connect()
    if not await client.is_user_authorized():
        raise MstError("Quarantined Telegram session is no longer authorized")

    peer = await client.get_entity(MST_BOT)
    if not getattr(peer, "bot", False):
        raise MstError(f"Configured MST target @{MST_BOT} is not a Telegram bot")

    messages = await client.get_messages(peer, limit=12)
    if not _provider_home_visible(messages):
        # This client is exclusively leased to the failed mirror session.
        # /cancel is a bounded reset attempt, not an order/payment action.
        await client.send_message(peer, "/cancel")
        if not await _wait_for_provider_home(client, peer=peer, timeout=4):
            raise MstError("Provider main menu was not confirmed after recovery reset")
    return True


async def _mirror_recovery_loop():
    log = logging.getLogger(__name__)
    while True:
        await asyncio.sleep(_MIRROR_RECOVERY_INTERVAL)
        if not _MIRROR_QUARANTINED or _pool is None:
            continue
        if _MIRROR_RECOVERY_LOCK is None:
            continue
        async with _MIRROR_RECOVERY_LOCK:
            now = time.monotonic()
            for record in list(_MIRROR_QUARANTINED):
                if record.get("next_attempt", 0) > now:
                    continue
                try:
                    await _recover_one_mirror_client(record)
                    client = record["client"]
                    # Quarantined clients are removed from the pool before being recorded.
                    # Only this recovery worker can return them, so no private Queue internals are needed.
                    _pool.put_nowait(client)
                    _MIRROR_QUARANTINED.remove(record)
                    log.info(
                        "MST mirror quarantined client recovered and returned to healthy pool; attempts=%s",
                        record.get("attempts", 0) + 1,
                    )
                except Exception as exc:
                    record["attempts"] = int(record.get("attempts", 0)) + 1
                    delay = _MIRROR_RECOVERY_INTERVAL
                    record["next_attempt"] = time.monotonic() + delay
                    record["reason"] = str(exc)[:240]
                    log.warning(
                        "MST mirror client recovery not confirmed; remains quarantined; attempts=%s; retry_in=%ss; reason=%s",
                        record["attempts"], delay, type(exc).__name__,
                    )


def _ensure_mirror_recovery_task():
    global _MIRROR_RECOVERY_TASK, _MIRROR_RECOVERY_LOCK
    if _MIRROR_RECOVERY_LOCK is None:
        _MIRROR_RECOVERY_LOCK = asyncio.Lock()
    if _MIRROR_RECOVERY_TASK is None or _MIRROR_RECOVERY_TASK.done():
        _MIRROR_RECOVERY_TASK = asyncio.create_task(_mirror_recovery_loop())


async def _idle_close(user_key):
    try:
        await mirror_close(user_key)
    except Exception:
        logging.getLogger(__name__).exception("MST mirror idle cleanup failed; session remains quarantined")


async def mirror_start(user_key, wait_free=None):
    await init()
    key = str(user_key)
    if key in _MIRROR_ACTIVE:
        await mirror_close(key)
    wait_seconds = MST_MIRROR_START_WAIT_SECONDS if wait_free is None else max(1, int(wait_free))
    try:
        client = await asyncio.wait_for(_pool.get(), wait_seconds)
    except asyncio.TimeoutError as exc:
        log = logging.getLogger(__name__)
        log.warning(
            "MST mirror pool exhausted; configured=%s idle=%s active_mirror=%s active_orders=%s quarantined=%s wait_seconds=%s",
            len(SESSION_STRINGS), _pool.qsize() if _pool is not None else 0,
            len(_MIRROR_ACTIVE), len(_active), len(_MIRROR_QUARANTINED), wait_seconds,
        )
        raise MstError("MST provider session temporarily unavailable; request must retry") from exc
    session = MstMirrorSession(client)
    _MIRROR_ACTIVE[key] = session
    try:
        updates = await session.start()
        session._touch(key)
        return updates
    except Exception as start_exc:
        _MIRROR_ACTIVE.pop(key, None)
        try:
            await client.send_message(session.peer or MST_BOT, "/cancel")
            if not await _wait_for_provider_home(client, peer=session.peer, timeout=20):
                raise MstError("Provider home menu was not confirmed after partial-session cleanup")
            _pool.put_nowait(client)
        except Exception as cleanup_exc:
            _quarantine_mirror_client(client, cleanup_exc, user_key=key)
            raise MstError(
                f"MST @{MST_BOT} startup failed: {type(start_exc).__name__}: {str(start_exc)[:240]}; "
                f"cleanup also failed: {type(cleanup_exc).__name__}: {str(cleanup_exc)[:240]}. "
                "Client quarantined for safety."
            ) from cleanup_exc
        raise start_exc


async def mirror_send(user_key, text):
    session = _MIRROR_ACTIVE.get(str(user_key))
    if not session:
        raise MstError("Support menu session expire ho gaya; menu dobara open karein")
    session._pause_timer()
    try:
        return await session.send_text(text)
    finally:
        session._touch(str(user_key))


async def mirror_send_media(user_key, data, caption="", filename="upload.jpg"):
    session = _MIRROR_ACTIVE.get(str(user_key))
    if not session:
        raise MstError("Support menu session expire ho gaya; menu dobara open karein")
    session._pause_timer()
    try:
        return await session.send_media(data, caption, filename)
    finally:
        session._touch(str(user_key))


async def mirror_click(user_key, message_id, row, col):
    session = _MIRROR_ACTIVE.get(str(user_key))
    if not session:
        raise MstError("Support menu session expire ho gaya; menu dobara open karein")
    session._pause_timer()
    try:
        return await session.click(message_id, row, col)
    finally:
        session._touch(str(user_key))


async def mirror_close(user_key):
    key = str(user_key)
    session = _MIRROR_ACTIVE.get(key)
    if not session:
        return False
    _MIRROR_CLOSING.add(key)
    try:
        async with session.lock:
            if _MIRROR_ACTIVE.get(key) is not session:
                return False
            if session.timer:
                session.timer.cancel()
            try:
                await session.c.send_message(session.peer or MST_BOT, "/cancel")
                if not await _wait_for_provider_home(session.c, peer=session.peer, timeout=20):
                    raise MstError("Provider home menu was not confirmed after session cleanup")
            except Exception as exc:
                _MIRROR_ACTIVE.pop(key, None)
                _quarantine_mirror_client(session.c, exc, user_key=key)
                raise MstError("Provider session cleanup unconfirmed; client quarantined and will be retried by recovery worker") from exc
            _MIRROR_ACTIVE.pop(key, None)
            if _pool is not None:
                _pool.put_nowait(session.c)
        return True
    finally:
        _MIRROR_CLOSING.discard(key)

# ---------------- Central System: cached authorized account overview ----------------
# The same Telegram user session is shared with order automation. Central scans must
# not issue one history request per dialog or create a second client/session.
_CENTRAL_CACHE = None
_CENTRAL_CACHE_AT = 0.0
_CENTRAL_CACHE_LIMIT = 0
_CENTRAL_CACHE_TTL = 60.0
_CENTRAL_REFRESH_TASK = None
_CENTRAL_SESSION_WAIT = 8


async def _build_central_snapshot(limit=100):
    await init()
    try:
        client = await asyncio.wait_for(_pool.get(), _CENTRAL_SESSION_WAIT)
    except asyncio.TimeoutError as exc:
        raise MstError(
            "MST Telegram session abhi order processing mein busy hai. "
            "Central list ka cached result use karo ya order finish hone ke baad refresh karo."
        ) from exc

    try:
        users, groups, channels, bots = [], [], [], []
        me = await client.get_me()
        own_user_id = int(me.id)
        async for d in client.iter_dialogs(limit=limit):
            entity = d.entity
            item = {
                "id": int(entity.id),
                "name": (getattr(entity, "title", None) or
                         getattr(entity, "first_name", None) or
                         getattr(entity, "username", None) or "Unknown")[:80],
                "username": getattr(entity, "username", None),
                "muted": False,
                "last_activity": None,
            }
            ns = getattr(d, "notify_settings", None)
            mute_until = getattr(ns, "mute_until", None) if ns else None
            if mute_until:
                if getattr(mute_until, "tzinfo", None) is None:
                    mute_until = mute_until.replace(tzinfo=timezone.utc)
                item["muted"] = mute_until > datetime.now(timezone.utc)

            # Dialog already carries its latest message. Reuse it instead of making
            # up to 80 additional get_messages RPC calls on every Central refresh.
            last = getattr(d, "message", None)
            if last:
                item["last_activity"] = last.date.isoformat() if last.date else None
                item["reply_status"] = "Replied" if getattr(last, "out", False) else "Not replied"
            else:
                item["reply_status"] = "No recent activity"

            if getattr(entity, "bot", False):
                bots.append(item)
            elif getattr(d, "is_user", False) and int(entity.id) != own_user_id:
                users.append(item)
            elif getattr(d, "is_group", False):
                groups.append(item)
            elif getattr(d, "is_channel", False):
                channels.append(item)

        return {"users": users, "groups": groups, "channels": channels, "bots": bots}
    except Exception as exc:
        if type(exc).__name__ == "AuthKeyDuplicatedError":
            raise MstError(
                "Telegram session kisi doosre IP/device par bhi active hai. "
                "Is session ko ek hi host par chalao; Colab aur Render par same session saath mat chalao."
            ) from exc
        raise
    finally:
        _pool.put_nowait(client)


async def _refresh_central_cache(limit=100):
    global _CENTRAL_CACHE, _CENTRAL_CACHE_AT, _CENTRAL_CACHE_LIMIT
    data = await _build_central_snapshot(limit=limit)
    _CENTRAL_CACHE = data
    _CENTRAL_CACHE_AT = time.monotonic()
    _CENTRAL_CACHE_LIMIT = int(limit)
    return data


def _schedule_central_refresh(limit=100):
    global _CENTRAL_REFRESH_TASK
    if _CENTRAL_REFRESH_TASK is not None and not _CENTRAL_REFRESH_TASK.done():
        return

    task = asyncio.create_task(_refresh_central_cache(limit=limit))
    _CENTRAL_REFRESH_TASK = task

    def _refresh_done(done):
        global _CENTRAL_REFRESH_TASK
        if _CENTRAL_REFRESH_TASK is done:
            _CENTRAL_REFRESH_TASK = None
        if done.cancelled():
            return
        error = done.exception()
        if error:
            logging.getLogger(__name__).warning(
                "Central snapshot refresh failed; keeping last cached snapshot: %s", error
            )

    task.add_done_callback(_refresh_done)


async def central_snapshot(limit=100):
    """Return a fast cached snapshot and refresh it in the background every 60 seconds."""
    try:
        await init()
    except Exception as exc:
        if type(exc).__name__ == "AuthKeyDuplicatedError":
            raise MstError(
                "Telegram session kisi doosre IP/device par bhi active hai. "
                "Is session ko ek hi host par chalao; Colab aur Render par same session saath mat chalao."
            ) from exc
        raise
    cache_age = time.monotonic() - _CENTRAL_CACHE_AT
    if _CENTRAL_CACHE is not None:
        # A small cache must never masquerade as a complete picker list. If a
        # caller needs a larger scan, wait for that coverage before returning.
        if _CENTRAL_CACHE_LIMIT < int(limit):
            if _CENTRAL_REFRESH_TASK is not None and not _CENTRAL_REFRESH_TASK.done():
                await _CENTRAL_REFRESH_TASK
            if _CENTRAL_CACHE_LIMIT < int(limit):
                _schedule_central_refresh(limit=limit)
                return await _CENTRAL_REFRESH_TASK
        if cache_age >= _CENTRAL_CACHE_TTL:
            _schedule_central_refresh(limit=limit)
        return _CENTRAL_CACHE

    # First request has no cache yet; wait for one lightweight dialog scan.
    if _CENTRAL_REFRESH_TASK is not None and not _CENTRAL_REFRESH_TASK.done():
        return await _CENTRAL_REFRESH_TASK

    _schedule_central_refresh(limit=limit)
    return await _CENTRAL_REFRESH_TASK


async def pause_account(account_id):
    """Pause one idle provider account without interrupting an active order/session."""
    await init()
    account_id = str(account_id)
    client = _MST_CLIENTS_BY_ID.get(account_id)
    if client is None:
        raise MstError("MST account ID runtime me nahi mila.")
    if any(session.c is client for session in _active.values()) or any(session.c is client for session in _MIRROR_ACTIVE.values()):
        raise MstError("Is account par active order/session hai; complete hone ke baad pause karein.")
    if _client_is_quarantined(client):
        raise MstError("Quarantined account ko pause nahi kar sakte; pehle recovery complete hone dein.")
    if account_id in _MST_BLOCKED_ACCOUNTS:
        return True
    if _pool is None:
        raise MstError("MST pool initialized nahi hai.")
    retained, found = [], False
    while not _pool.empty():
        item = _pool.get_nowait()
        if item is client:
            found = True
        else:
            retained.append(item)
    for item in retained:
        _pool.put_nowait(item)
    if not found:
        raise MstError("Account abhi kisi background request me leased hai; thodi der baad pause karein.")
    _MST_BLOCKED_ACCOUNTS.add(account_id)
    try:
        await client.disconnect()
    except Exception:
        log.exception("Could not disconnect paused MST account %s", account_id)
    return True


async def unpause_account(account_id):
    """Reconnect and return a previously paused account exactly once."""
    await init()
    account_id = str(account_id)
    client = _MST_CLIENTS_BY_ID.get(account_id)
    if client is None:
        raise MstError("MST account ID runtime me nahi mila.")
    if account_id not in _MST_BLOCKED_ACCOUNTS:
        return True
    if any(session.c is client for session in _active.values()) or any(session.c is client for session in _MIRROR_ACTIVE.values()):
        raise MstError("Account par active session hai; pehle settle karein.")
    if not client.is_connected():
        await client.connect()
    if not await client.is_user_authorized():
        raise MstError("Telegram account authorized nahi hai.")
    _MST_BLOCKED_ACCOUNTS.discard(account_id)
    if _pool is not None and not any(item is client for item in list(_pool._queue)):
        _pool.put_nowait(client)
    return True


async def userbot_status():
    """Safe runtime capacity snapshot for the MST AI Manager; never exposes session data."""
    await init()
    return {
        "provider_bot": "@" + MST_BOT,
        "configured_sessions": len(SESSION_STRINGS),
        "idle_sessions": _pool.qsize() if _pool is not None else 0,
        "active_orders": len(_active),
        "active_mirror_sessions": len(_MIRROR_ACTIVE),
        "quarantined_mirror_sessions": len(_MIRROR_QUARANTINED),
        "active_order_keys": [str(key) for key in list(_active.keys())[:15]],
        "parallel_order_capacity": min(MAX_PARALLEL_ORDER_TARGET, len(SESSION_STRINGS)),
        "queue_wait_seconds": MST_QUEUE_WAIT_SECONDS,
        "mirror_start_wait_seconds": MST_MIRROR_START_WAIT_SECONDS,
        "accounts": [
            {
                "account_id": account_id,
                "status": (
                    "paused" if account_id in _MST_BLOCKED_ACCOUNTS else
                    "quarantined" if _client_is_quarantined(client) else
                    "active" if any(session.c is client for session in _active.values()) or any(session.c is client for session in _MIRROR_ACTIVE.values()) else
                    "idle" if _pool is not None and any(item is client for item in list(_pool._queue)) else
                    "leased"
                ),
            }
            for account_id, client in _MST_CLIENTS_BY_ID.items()
        ],
    }


async def _resolve_dialog_entity(client, peer_id):
    """Resolve from the account's live dialog list, which includes the required access hash."""
    wanted = int(peer_id)
    async for dialog in client.iter_dialogs(limit=500):
        entity = dialog.entity
        if int(getattr(entity, "id", 0)) == wanted:
            return entity
    raise MstError(
        f"Telegram dialog ID {wanted} cache/list mein nahi mila. Central list refresh karke dobara try karo."
    )


async def central_set_muted(peer_id, muted):
    """Mute/unmute a dialog for this authorized user account only."""
    await init()
    client = await asyncio.wait_for(_pool.get(), 20)
    try:
        entity = await _resolve_dialog_entity(client, peer_id)
        peer = await client.get_input_entity(entity)
        until = (datetime.now(timezone.utc) + timedelta(days=3650)) if muted else datetime.fromtimestamp(0, timezone.utc)
        await client(functions.account.UpdateNotifySettingsRequest(
            peer=types.InputNotifyPeer(peer=peer),
            settings=types.InputPeerNotifySettings(mute_until=until)
        ))
        if _CENTRAL_CACHE is not None:
            for category in ("users", "groups", "channels", "bots"):
                for item in _CENTRAL_CACHE.get(category, []):
                    if item["id"] == int(peer_id):
                        item["muted"] = bool(muted)
        return True
    finally:
        _pool.put_nowait(client)


# ---------------- ZoNer single-dialog message tools ----------------
async def read_dialog_messages(peer_id, limit=10):
    """Read recent messages using the same pooled MST account session."""
    await init()
    try:
        client = await asyncio.wait_for(_pool.get(), MST_QUEUE_WAIT_SECONDS)
    except asyncio.TimeoutError as exc:
        raise MstError(
            "MST account pool abhi busy hai; request queue wait limit tak pending rahi. "
            "Koi provider action duplicate nahi kiya gaya."
        ) from exc
    try:
        entity = await _resolve_dialog_entity(client, peer_id)
        messages = await client.get_messages(entity, limit=max(1, min(int(limit), 20)))
        result = []
        for msg in reversed(messages):
            text = (msg.message or "").strip()
            if not text:
                continue
            sender = "You" if msg.out else "Other"
            result.append({
                "id": int(msg.id),
                "sender": sender,
                "date": msg.date.isoformat() if msg.date else None,
                "text": text[:1200],
            })
        return result
    finally:
        _pool.put_nowait(client)


async def send_dialog_message(peer_id, text):
    """Send one admin-approved message to one resolved Telegram dialog."""
    message = str(text or "").strip()
    if not message or len(message) > 3500:
        raise ValueError("Message 1 se 3500 characters ke beech hona chahiye.")
    await init()
    client = await asyncio.wait_for(_pool.get(), 20)
    try:
        entity = await _resolve_dialog_entity(client, peer_id)
        if not isinstance(entity, (types.User, types.Channel, types.Chat)):
            raise MstError("Target Telegram dialog nahi hai.")
        sent = await client.send_message(entity, message, link_preview=False)
        return int(sent.id)
    finally:
        _pool.put_nowait(client)


async def search_dialog_messages(peer_id, query, limit=10):
    """Search text messages in one dialog using the shared MST session."""
    query = str(query or "").strip()
    if not query:
        raise ValueError("Search query khali nahi ho sakti.")
    await init()
    client = await asyncio.wait_for(_pool.get(), 20)
    try:
        entity = await _resolve_dialog_entity(client, peer_id)
        messages = await client.get_messages(entity, search=query, limit=max(1, min(int(limit), 20)))
        return [{"id": int(x.id), "sender": "You" if x.out else "Other",
                 "text": (x.message or "")[:1200]} for x in reversed(messages) if (x.message or "").strip()]
    finally:
        _pool.put_nowait(client)


async def forward_dialog_messages(from_peer_id, to_peer_id, limit=1):
    """Forward recent messages between two explicitly selected dialogs."""
    await init()
    client = await asyncio.wait_for(_pool.get(), 20)
    try:
        source = await _resolve_dialog_entity(client, from_peer_id)
        target = await _resolve_dialog_entity(client, to_peer_id)
        messages = await client.get_messages(source, limit=max(1, min(int(limit), 10)))
        messages = list(reversed([x for x in messages if not getattr(x, "action", None)]))
        if messages:
            await client.forward_messages(target, messages)
        return len(messages)
    finally:
        _pool.put_nowait(client)


async def mark_dialog_read(peer_id):
    """Mark one selected dialog as read."""
    await init()
    client = await asyncio.wait_for(_pool.get(), 20)
    try:
        entity = await _resolve_dialog_entity(client, peer_id)
        await client.send_read_acknowledge(entity)
        return True
    finally:
        _pool.put_nowait(client)


async def delete_my_dialog_messages(peer_id, count=1):
    """Delete only the owner's recent messages in one selected dialog."""
    await init()
    client = await asyncio.wait_for(_pool.get(), 20)
    try:
        entity = await _resolve_dialog_entity(client, peer_id)
        messages = [x async for x in client.iter_messages(entity, from_user="me", limit=max(1, min(int(count), 20)))]
        if messages:
            await client.delete_messages(entity, [x.id for x in messages])
        return len(messages)
    finally:
        _pool.put_nowait(client)


async def leave_dialog(peer_id):
    """Leave one selected group/channel; private users and bots are rejected."""
    await init()
    client = await asyncio.wait_for(_pool.get(), 20)
    try:
        entity = await _resolve_dialog_entity(client, peer_id)
        if not isinstance(entity, (types.Channel, types.Chat)):
            raise MstError("Safety: sirf group/channel leave kiya ja sakta hai.")
        await client.delete_dialog(entity)
        return True
    finally:
        _pool.put_nowait(client)


async def delete_dialog_message_ids(peer_id, message_ids):
    """Delete only explicitly recorded owner-authored message IDs in one dialog."""
    ids = sorted({int(x) for x in (message_ids or []) if int(x) > 0})
    if not ids or len(ids) > 100:
        raise ValueError("1–100 explicit message IDs required.")
    await init()
    client = await asyncio.wait_for(_pool.get(), 20)
    try:
        entity = await _resolve_dialog_entity(client, peer_id)
        owned = []
        for msg_id in ids:
            msg = await client.get_messages(entity, ids=msg_id)
            if msg and getattr(msg, "out", False):
                owned.append(msg_id)
        if owned:
            await client.delete_messages(entity, owned)
        return len(owned)
    finally:
        _pool.put_nowait(client)


async def send_typing_action(peer_id, seconds=2):
    """Show a short typing indicator in one explicitly selected dialog."""
    await init()
    client = await asyncio.wait_for(_pool.get(), 20)
    try:
        entity = await _resolve_dialog_entity(client, peer_id)
        async with client.action(entity, "typing"):
            await asyncio.sleep(max(1, min(int(seconds), 5)))
        return True
    finally:
        _pool.put_nowait(client)


async def shutdown():
    """Stop the recovery loop and disconnect pooled Telethon clients cleanly."""
    global _pool, _MIRROR_RECOVERY_TASK, _CENTRAL_REFRESH_TASK, _MST_CLIENTS_BY_ID
    task = _MIRROR_RECOVERY_TASK
    _MIRROR_RECOVERY_TASK = None
    if task:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    refresh_task = _CENTRAL_REFRESH_TASK
    _CENTRAL_REFRESH_TASK = None
    if refresh_task:
        refresh_task.cancel()
        await asyncio.gather(refresh_task, return_exceptions=True)
    clients = []
    if _pool is not None:
        while not _pool.empty():
            clients.append(_pool.get_nowait())
    clients.extend(session.c for session in list(_active.values()))
    clients.extend(session.c for session in list(_MIRROR_ACTIVE.values()))
    clients.extend(record.get("client") for record in list(_MIRROR_QUARANTINED) if record.get("client") is not None)
    _active.clear()
    _MIRROR_ACTIVE.clear()
    _MIRROR_QUARANTINED.clear()
    _pool = None
    _MST_CLIENTS_BY_ID = {}
    for client in clients:
        try:
            await client.disconnect()
        except Exception:
            pass
