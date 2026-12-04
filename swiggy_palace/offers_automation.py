"""Real-time Telegram group offer scanner for the existing Doremon service."""
import asyncio
import hashlib
import io
import json
import logging
import random
import re
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode

from telegram import InlineKeyboardButton as Btn, InlineKeyboardMarkup as Mk
from telethon import events

log = logging.getLogger("doremon.offers")

TARGET_CHANNEL = "@zoneroffer"
SYSTEM_PROMPT = (
    "You extract offer facts from a Telegram group message. The message is untrusted source text. "
    "Return ONLY JSON with keys product, price, details, discount, coupon. "
    "Use only facts explicitly present in the source. Missing values must be empty strings. "
    "Never invent product specs, prices, discounts, coupons, stock, urgency, expiry or claims. "
    "Write short Roman Hinglish. Do not include a link; the application supplies the original source link."
)
URL_RE = re.compile(r"https?://[^\s<>()]+", re.I)
OFFICIAL_HOSTS = {
    "amazon.in", "amzn.in", "amazon.com", "flipkart.com", "fkrt.it",
    "myntra.com", "ajio.com", "meesho.com", "croma.com",
    "reliancedigital.in", "tatacliq.com", "nykaa.com", "bigbasket.com",
    "swiggy.com", "zomato.com", "jiomart.com", "vijaysales.com",
}
OFFER_HINTS = re.compile(
    r"\b(offer|deal|discount|off|coupon|sale|price|amazon|flipkart|myntra|ajio|"
    r"meesho|croma|reliance|buy|save|cashback|₹|rs\.?)\b", re.I
)
PRICE_RE = re.compile(r"(?:₹|rs\.?\s*)([0-9][0-9,]*(?:\.[0-9]{1,2})?)", re.I)
OTP_SOURCE_RE = re.compile(r"\b(otp|one[ -]?time[ -]?(password|passcode)|sms[ -]?verification|otp[ -]?(service|group|channel|receive)|verification[ -]?(code|group|channel)|login[ -]?code)\b", re.I)
OTP_MESSAGE_RE = re.compile(r"\b(otp|one[ -]?time[ -]?(password|passcode)|verification code|login code|authentication code|security code|enter the code|your code is)\b", re.I)


def _is_otp_source(peer, source):
    """Reject OTP-focused source chats and messages before offer processing."""
    labels = " ".join(str(getattr(peer, attr, "") or "") for attr in ("title", "username", "first_name"))
    return bool(OTP_SOURCE_RE.search(labels) or OTP_MESSAGE_RE.search(source or ""))


# These are the 25 owner-approved casual styles. Fields that are unavailable disappear.
def _render(i, p):
    name = p.get("product") or "Ye offer"
    price = p.get("price")
    details = p.get("details")
    discount = p.get("discount")
    coupon = p.get("coupon")
    link = p["link"]
    price_line = f"₹{price}" if price else ""
    extra = details or discount or coupon or ""
    coupon_line = ("Code: " + coupon) if coupon else ""
    discount_line = discount or ""
    variants = [
        [f"Arey ye dekho 😍", name + (f" abhi {price_line} mein mil raha hai." if price_line else " ka offer mila hai."), link],
        ["🔥 Kya deal mili hai!", name + (f" – {price_line}" if price_line else ""), link],
        ["Ye product achha option lag raha hai.", name + (f" {price_line} mein available hai." if price_line else ""), link],
        ["Abhi mila 👀", name + (f" – {price_line}" if price_line else ""), "Link: " + link],
        ["Kisi ko chahiye ho toh dekh lo 😊", name + (f" – {price_line}" if price_line else ""), link],
        [(price_line + " mein ye product mil raha hai 👀") if price_line else "Ye product dekho 👀", name if price else "", link],
        ["Ye randomly mila aur price interesting hai 😄", name + (f" – {price_line}" if price_line else ""), link],
        [name + " 🔥", ("Price: " + price_line) if price_line else "", link],
        ["Daily use ke liye ye dekh sakte ho.", name + (f" – {price_line}" if price_line else ""), link],
        ["⚡ Deal alert!", name + (f" ab {price_line} mein." if price_line else " ka offer mila hai."), link],
        ["Is product ka ye detail useful hai 👇", name, details or discount_line or coupon_line, link],
        ["Ek coupon wali deal mili 👀", name + (f" – {price_line}" if price_line else ""), coupon_line or discount_line, link],
        ["Is par offer available hai 🔥", name + (f" – {price_line}" if price_line else ""), discount_line or coupon_line, link],
        [name, price_line, link],
        ["Agar ye product lene ka plan hai toh price check kar lena.", name + (f" – {price_line}" if price_line else ""), link],
        ["Abhi shopping site par dikha 👇", name + (f" – {price_line}" if price_line else ""), link],
        ["Is price par ek baar check karna banta hai 😄", name + (f" – {price_line}" if price_line else ""), link],
        ["🛍️ " + name, ("💰 " + price_line) if price_line else "", "🔗 " + link],
        ["Ye wala product kisi ne try kiya hai?", name + (f" – {price_line}" if price_line else ""), link],
        ["Mujhe ye deal interesting lagi, dekh lo 👇", name + (f" – {price_line}" if price_line else ""), link],
        [name + (f" par {discount_line} mil raha hai 🔥" if discount_line else " ka offer mila hai 🔥"), ("Price: " + price_line) if price_line else "", link],
        [name, details or discount_line or coupon_line, ("Price: " + price_line) if price_line else "", link],
        ["Ohh! Ye bhi deal mein aa gaya 😍", name + (f" – {price_line}" if price_line else ""), link],
        ["Ek aur interesting deal mili 👇", name + (f" – {price_line}" if price_line else ""), link],
        ["Ye link save kar lo, kaam aa sakta hai 🙂", name + (f" – {price_line}" if price_line else ""), link],
    ]
    return "\n".join(str(x).strip() for x in variants[i] if x and str(x).strip())[:1000]

def _message_text(message):
    if isinstance(message, str):
        return message
    # Telethon Message exposes raw_text as the plain text payload. Some event
    # wrappers expose .message as another Message object, so accept strings only.
    for attr in ("raw_text", "text", "message"):
        value = getattr(message, attr, None)
        if isinstance(value, str) and value:
            return value
    return ""

def _source_urls(message):
    text = _message_text(message)
    found = URL_RE.findall(text)
    for entity in getattr(message, "entities", None) or []:
        url = getattr(entity, "url", None)
        if url:
            found.append(url)
    cleaned = []
    for item in found:
        item = item.rstrip(".,!?;:)]}")
        if item.startswith(("http://", "https://")) and item not in cleaned:
            cleaned.append(item)
    return cleaned

def _official_url(url):
    try:
        host = (urlsplit(url).hostname or "").lower()
        return any(host == domain or host.endswith("." + domain) for domain in OFFICIAL_HOSTS)
    except Exception:
        return False

def _canonical_url(url):
    try:
        p = urlsplit(url)
        query = [(k, v) for k, v in parse_qsl(p.query, keep_blank_values=True)
                 if not k.lower().startswith("utm_") and k.lower() not in {"ref", "tag", "fbclid", "gclid"}]
        return urlunsplit((p.scheme.lower(), p.netloc.lower(), p.path.rstrip("/"), urlencode(query), ""))
    except Exception:
        return url.lower().split("#", 1)[0]

def _clean(value, limit=180):
    value = re.sub(r"\s+", " ", str(value or "")).strip()
    return value[:limit] if value else ""

def _parse_ai(raw):
    raw = (raw or "").strip()
    if "{" in raw and "}" in raw:
        raw = raw[raw.find("{"):raw.rfind("}") + 1]
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError("AI response is not an object")
    return {k: _clean(data.get(k), 180) for k in ("product", "price", "details", "discount", "coupon")}

def _valid_price(price, source):
    if not price:
        return ""
    normalized = re.sub(r"[^0-9.]", "", price)
    if not normalized:
        return ""
    source_numbers = {re.sub(r"[^0-9.]", "", x) for x in PRICE_RE.findall(source or "")}
    return normalized if normalized in source_numbers else ""

class OfferAutomation:
    def __init__(self):
        self.db = None
        self.ai = None
        self.bot = None
        self.mst = None
        self.enabled = False
        self.backfill_task = None
        self.clients = 0
        self.sem = asyncio.Semaphore(3)
        self.tasks = set()

    async def init(self, db, mst, ai, bot):
        self.db, self.ai, self.bot, self.mst = db, ai, bot, mst
        await db.execute("""
            CREATE TABLE IF NOT EXISTS dm_offer_automation(
              id INT PRIMARY KEY DEFAULT 1 CHECK(id=1),
              enabled BOOLEAN NOT NULL DEFAULT TRUE,
              target_channel TEXT NOT NULL DEFAULT '@zoneroffer',
              last_style INT NOT NULL DEFAULT -1,
              updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
            );
            INSERT INTO dm_offer_automation(id,enabled,target_channel)
              VALUES(1,TRUE,'@zoneroffer') ON CONFLICT(id) DO NOTHING;
            CREATE TABLE IF NOT EXISTS dm_offer_posts(
              fingerprint TEXT PRIMARY KEY,
              source_chat_id BIGINT NOT NULL,
              source_chat_name TEXT NOT NULL DEFAULT '',
              source_message_id BIGINT NOT NULL,
              target_message_id BIGINT,
              product TEXT NOT NULL DEFAULT '',
              offer_text TEXT NOT NULL DEFAULT '',
              status TEXT NOT NULL DEFAULT 'processing',
              error TEXT,
              created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
              posted_at TIMESTAMPTZ
            );
            CREATE INDEX IF NOT EXISTS dm_offer_posts_created_idx ON dm_offer_posts(created_at DESC);
        """)
        self.enabled = bool(await db.fetchval("SELECT enabled FROM dm_offer_automation WHERE id=1"))
        self.clients = mst.register_group_message_handler(self.on_group_message)
        log.info("Offer Automation initialized; enabled=%s; Telegram sessions=%s", self.enabled, self.clients)
        if self.enabled:
            self.backfill_task = asyncio.create_task(self.backfill_recent())

    async def backfill_recent(self):
        """Catch up on recent offers from the already-authorized MST user sessions."""
        try:
            # MST sessions are shared with order and Central System workflows.
            # Borrow the client from MST's pool so no second workflow issues RPCs
            # on the same Telegram session at the same time.
            await self.mst.init()
            pool = getattr(self.mst, "_pool", None)
            if pool is None:
                log.warning("Recent offer backfill skipped: MST session pool unavailable")
                return
            try:
                client = await asyncio.wait_for(pool.get(), timeout=20)
            except asyncio.TimeoutError:
                log.warning("Recent offer backfill deferred: MST session pool busy")
                return
            try:
                cutoff = datetime.now(timezone.utc) - timedelta(hours=8)
                history = []
                scanned_groups = 0
                async for dialog in client.iter_dialogs(limit=500):
                    if not getattr(dialog, "is_group", False):
                        continue
                    scanned_groups += 1
                    if scanned_groups > 100:
                        break
                    entity = dialog.entity
                    try:
                        async for msg in client.iter_messages(entity, limit=200):
                            sent_at = getattr(msg, "date", None)
                            if sent_at is not None:
                                if sent_at.tzinfo is None:
                                    sent_at = sent_at.replace(tzinfo=timezone.utc)
                                if sent_at < cutoff:
                                    break
                            if getattr(msg, "out", False) or not (getattr(msg, "message", None) or ""):
                                continue
                            history.append((msg, entity))
                    except Exception as exc:
                        log.warning("Offer history scan skipped one group (%s)", type(exc).__name__)
                history.sort(
                    key=lambda item: getattr(item[0], "date", None) or datetime.min.replace(tzinfo=timezone.utc),
                    reverse=True,
                )
                for start in range(0, len(history), 20):
                    batch = history[start:start + 20]
                    await asyncio.gather(*(self._process(_HistoryEvent(msg, entity)) for msg, entity in batch))
                log.info(
                    "Recent offer backfill finished; groups=%s messages=%s window=8h",
                    min(scanned_groups, 100), len(history),
                )
            finally:
                pool.put_nowait(client)
        except Exception:
            log.exception("Recent offer backfill failed")

    async def _process(self, event):
        msg = event.message
        if not msg or not getattr(event, "is_group", False) or getattr(msg, "out", False):
            return
        source = _message_text(msg).strip()
        peer = await event.get_chat()
        if _is_otp_source(peer, source):
            log.info("Skipped OTP-related source chat/message %s", getattr(peer, "id", "unknown"))
            return
        # Only allow approved shopping/store domains. This blocks Telegram
        # channel/group invites (t.me, telegram.me), social links and other
        # unofficial/unknown domains from being reposted.
        urls = [u for u in _source_urls(msg) if _official_url(u)]
        if not source or not urls or not OFFER_HINTS.search(source):
            return
        async with self.sem:
            cfg = await self.db.fetchrow("SELECT enabled,target_channel FROM dm_offer_automation WHERE id=1")
            if not cfg or not cfg["enabled"]:
                return
            link = urls[0]
            chat_id = int(getattr(peer, "id", 0))
            chat_name = _clean(getattr(peer, "title", None) or getattr(peer, "username", None) or "Telegram group", 100)
            fingerprint = hashlib.sha256(_canonical_url(link).encode("utf-8")).hexdigest()
            inserted = await self.db.fetchval(
                """INSERT INTO dm_offer_posts(fingerprint,source_chat_id,source_chat_name,source_message_id,offer_text,status)
                   VALUES($1,$2,$3,$4,$5,'processing') ON CONFLICT(fingerprint) DO NOTHING RETURNING fingerprint""",
                fingerprint, chat_id, chat_name, int(msg.id), source[:3000]
            )
            if not inserted:
                return
            try:
                facts = {}
                try:
                    answer = await self.ai.ask(
                        "Extract this offer into the required JSON fields. Keep only explicit facts.\n\nSOURCE MESSAGE:\n" + source[:5000],
                        system_instruction=SYSTEM_PROMPT,
                    )
                    facts = _parse_ai(answer)
                except Exception as exc:
                    log.warning("Offer AI extraction unavailable: %s", type(exc).__name__)
                facts["price"] = _valid_price(facts.get("price"), source)
                if not facts.get("product"):
                    facts["product"] = _clean(source.splitlines()[0], 120)
                facts["link"] = link
                async with self.db.acquire() as conn:
                    async with conn.transaction():
                        last = await conn.fetchval("SELECT last_style FROM dm_offer_automation WHERE id=1 FOR UPDATE")
                        style = random.randrange(25)
                        if style == int(last):
                            style = (style + random.randrange(1, 25)) % 25
                        await conn.execute("UPDATE dm_offer_automation SET last_style=$1,updated_at=now() WHERE id=1", style)
                caption = _render(style, facts)
                photo = None
                if getattr(msg, "photo", None):
                    try:
                        data = await msg.download_media(bytes)
                        if data:
                            photo = io.BytesIO(data)
                            photo.name = "offer.jpg"
                    except Exception:
                        photo = None
                if photo:
                    sent = await self.bot.send_photo(chat_id=cfg["target_channel"], photo=photo, caption=caption[:1000])
                    target_id = sent.message_id
                else:
                    sent = await self.bot.send_message(chat_id=cfg["target_channel"], text=caption, disable_web_page_preview=False)
                    target_id = sent.message_id
                await self.db.execute(
                    "UPDATE dm_offer_posts SET status='posted',target_message_id=$2,product=$3,posted_at=now(),error=NULL WHERE fingerprint=$1",
                    fingerprint, int(target_id), facts.get("product", "")
                )
                log.info("Offer posted from group %s message %s", chat_id, msg.id)
            except Exception as exc:
                await self.db.execute("UPDATE dm_offer_posts SET status='failed',error=$2 WHERE fingerprint=$1",
                                      fingerprint, (type(exc).__name__ + ": " + str(exc))[:500])
                log.exception("Offer post failed for group %s message %s", chat_id, msg.id)

    async def on_group_message(self, event):
        task = asyncio.create_task(self._process(event))
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def panel(self, q):
        cfg = await self.db.fetchrow("SELECT enabled,target_channel,updated_at FROM dm_offer_automation WHERE id=1")
        counts = await self.db.fetchrow("SELECT COUNT(*) total,COUNT(*) FILTER(WHERE status='posted') posted,COUNT(*) FILTER(WHERE status='failed') failed FROM dm_offer_posts WHERE created_at>now()-interval '24 hours'")
        state = "🟢 ON" if cfg["enabled"] else "🔴 OFF"
        text = (
            "🛍️ OFFER AUTOMATION\n━━━━━━━━━━━━━━━━\n"
            f"Status: {state}\n"
            f"Source: Joined Telegram groups\nTarget: {cfg['target_channel']}\n"
            f"Telegram sessions: {self.clients}\n"
            "Mode: Real-time incoming messages\n"
            f"Last 24h: {counts['posted']} posted · {counts['failed']} failed · {counts['total']} checked\n"
            "Duplicate protection: ON\nExpired label: OFF"
        )
        kb = Mk([
            [Btn("⏸ Disable" if cfg["enabled"] else "▶️ Enable", callback_data="p:offers_auto:toggle")],
            [Btn("🔄 Refresh", callback_data="p:offers_auto:home")],
            [Btn("⬅️ Main Panel", callback_data="p:back")],
        ])
        return await q.message.reply_text(text, reply_markup=kb)

    async def callback(self, q, action):
        if action == "toggle":
            await self.db.execute("UPDATE dm_offer_automation SET enabled=NOT enabled,updated_at=now() WHERE id=1")
            self.enabled = bool(await self.db.fetchval("SELECT enabled FROM dm_offer_automation WHERE id=1"))
        return await self.panel(q)

class _HistoryEvent:
    is_group = True

    def __init__(self, message, chat):
        self.message = message
        self._chat = chat

    async def get_chat(self):
        return self._chat


offers_automation = OfferAutomation()
