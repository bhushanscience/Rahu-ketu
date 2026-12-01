#!/usr/bin/env python3
"""
TG AI CONTROL  -  Telethon userbot (engine) + colored Bot API control panel (admin UI)

Install : pip install telethon openai httpx
Session : python tg_ai_control.py session     (ek baar, apna NAYA session string banane ke liye)

ENV (required): API_ID, API_HASH, CONTROL_BOT_TOKEN, OWNER_ID, SESSION_STRING
ENV (AI)      : GEMINI_API_KEY and/or GROQ_API_KEY
ENV (optional): DB_PATH=control.db  TZ_NAME=Asia/Kolkata
                FORBIDDEN_SESSIONS=<MST ki session strings, comma separated>  (safety guard)

ISOLATION: apna alag session, alag DB (sqlite), alag process. MST/Doremon ko import ya touch nahi karta.
Protected list (default: @mstfoodagent, @Doramoon_swagbot) par broadcast/auto-reply/AI kuch nahi chalta.
Orders aur MST Workflow screens abhi placeholder hain (mst_userbot.py dekhe bina unhe nahi banaya).
"""
import os, sys, json, html, time, random, asyncio, sqlite3, logging
from collections import deque
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
import httpx
from openai import AsyncOpenAI
from telethon import TelegramClient, events, utils, errors
from telethon.sessions import StringSession

logging.basicConfig(level=logging.WARNING)
TZ = ZoneInfo(os.getenv("TZ_NAME", "Asia/Kolkata"))
START = time.time()
PAGE = 8

# ============================================================ config store
DEFAULTS = {
    "menu": [
        {"id": "bc", "label": "Broadcast", "emoji": "📢", "color": "primary", "on": True},
        {"id": "ar", "label": "Auto-Reply", "emoji": "🤖", "color": "primary", "on": True},
        {"id": "ch", "label": "Chats and Lists", "emoji": "💬", "color": "primary", "on": True},
        {"id": "sc", "label": "Scheduled", "emoji": "⏰", "color": "primary", "on": True},
        {"id": "od", "label": "Orders", "emoji": "📦", "color": "primary", "on": True},
        {"id": "mw", "label": "MST Workflow", "emoji": "🔧", "color": "primary", "on": True},
        {"id": "ai", "label": "AI Command", "emoji": "🧠", "color": "primary", "on": True},
        {"id": "st", "label": "Status and Logs", "emoji": "📊", "color": "", "on": True},
        {"id": "se", "label": "Settings", "emoji": "⚙️", "color": "", "on": True},
        {"id": "cc", "label": "Control Center", "emoji": "🎛", "color": "", "on": True},
        {"id": "hp", "label": "Help", "emoji": "❓", "color": "", "on": True},
        {"id": "pa", "label": "Pause all", "emoji": "🛑", "color": "danger", "on": True},
    ],
    "texts": {
        "menu_title": "Neeche kisi section ko select karein.",
        "locked": "🔒 Ye private bot hai.",
        "help": "Menu se section chuno. ❌ Cancel kisi bhi input ko rok deta hai.\n"
                "Broadcast: message likho, chats chuno, preview dekho, Send dabao.\n"
                "Auto-Reply: chat chuno, instruction likho. Groups/channels mein sirf mention par.\n"
                "Har setting Control Center aur Settings se badal sakte ho.",
        "bc_ask": "Step 1/3: Jo message broadcast karna hai wo likho. {name} likhoge to har chat ka naam aa jayega.",
        "ar_ask": "Jis chat mein auto-reply lagana hai uska naam likho (search).",
        "sc_ask": "Jis chat mein schedule karna hai uska naam likho (search).",
        "sc_time_ask": "Kab bhejna hai? Likho: 30m, 2h, 18:30 ya 25-12 09:00 (IST).",
        "ai_ask": "Kaam likho (Hindi/English/Hinglish). Jaise: Rahul ko bolo main 5 baje call karunga.",
        "od_stub": "📦 Orders abhi connected nahi hai. MST ka persistent DB aur mst_userbot.py audit ke baad judega.",
        "mw_stub": "🔧 MST Workflow editor abhi connected nahi hai. mst_userbot.py dekhe bina ise banana MST ko tod sakta hai.",
    },
    "s": {
        "gap_min": 5, "gap_max": 10, "daily_limit": 200, "brain": "gemini",
        "gemini_model": "gemini-2.0-flash", "groq_model": "llama-3.3-70b-versatile",
        "ai_on": True, "quiet_start": "", "quiet_end": "", "loop_limit": 6,
        "takeover_min": 30, "retention_days": 30, "state_ttl_min": 10, "typing": True,
        "feat_broadcast": True, "feat_autoreply": True, "feat_schedule": True, "feat_ai": True,
    },
    "protected": ["mstfoodagent", "Doramoon_swagbot"],
    "blacklist": [],
    "rules": {},
    "paused": False,
}
SMETA = [
    ("gap_min", "Min gap (sec)", "int", 3, 600), ("gap_max", "Max gap (sec)", "int", 3, 900),
    ("daily_limit", "Daily send limit", "int", 1, 5000), ("brain", "AI brain", "choice", ["gemini", "groq"]),
    ("gemini_model", "Gemini model", "str"), ("groq_model", "Groq model", "str"),
    ("ai_on", "AI auto-reply", "bool"), ("quiet_start", "Quiet start HH:MM", "time"),
    ("quiet_end", "Quiet end HH:MM", "time"), ("loop_limit", "Replies/chat/hour", "int", 1, 100),
    ("takeover_min", "AI pause after my reply (min)", "int", 0, 1440),
    ("retention_days", "Log retention (days)", "int", 1, 365),
    ("state_ttl_min", "Input timeout (min)", "int", 1, 120), ("typing", "Typing delay", "bool"),
]
FEATS = [("feat_broadcast", "Broadcast"), ("feat_autoreply", "Auto-Reply"),
         ("feat_schedule", "Scheduled"), ("feat_ai", "AI Command")]
COLORS = ["primary", "success", "danger", ""]

db = sqlite3.connect(os.getenv("DB_PATH", "control.db"), check_same_thread=False)
db.executescript("""
CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS hist(id INTEGER PRIMARY KEY AUTOINCREMENT, k TEXT, old TEXT, ts REAL);
CREATE TABLE IF NOT EXISTS jobs(id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT, status TEXT, data TEXT, ts REAL);
CREATE TABLE IF NOT EXISTS logs(id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL, msg TEXT);
CREATE TABLE IF NOT EXISTS sent(job INTEGER, chat INTEGER, mid INTEGER);
""")


def cget(k):
    r = db.execute("SELECT v FROM kv WHERE k=?", (k,)).fetchone()
    return json.loads(r[0]) if r else json.loads(json.dumps(DEFAULTS[k]))


def cset(k, v, record=True):
    if record:
        r = db.execute("SELECT v FROM kv WHERE k=?", (k,)).fetchone()
        db.execute("INSERT INTO hist(k,old,ts) VALUES(?,?,?)",
                   (k, r[0] if r else json.dumps(DEFAULTS[k], ensure_ascii=False), time.time()))
    db.execute("INSERT OR REPLACE INTO kv VALUES(?,?)", (k, json.dumps(v, ensure_ascii=False)))
    db.commit()


def sget(n):
    return {**DEFAULTS["s"], **cget("s")}[n]


def sset(n, v):
    s = cget("s")
    s[n] = v
    cset("s", s)


def T(k):
    return cget("texts").get(k, DEFAULTS["texts"].get(k, k))


def log(m):
    print(time.strftime("%H:%M:%S"), m)
    db.execute("INSERT INTO logs(ts,msg) VALUES(?,?)", (time.time(), str(m)[:300]))
    db.commit()


def esc(s):
    return html.escape(str(s))


def sent_today():
    r = db.execute("SELECT v FROM kv WHERE k=?", ("sent:" + datetime.now(TZ).strftime("%Y%m%d"),)).fetchone()
    return int(r[0]) if r else 0


def sent_inc():
    k = "sent:" + datetime.now(TZ).strftime("%Y%m%d")
    db.execute("INSERT OR REPLACE INTO kv VALUES(?,?)", (k, str(sent_today() + 1)))
    db.commit()


def savejob(jid, job):
    db.execute("UPDATE jobs SET data=?, status=? WHERE id=?", (json.dumps(job, ensure_ascii=False), job.get("status", ""), jid))
    db.commit()


# ============================================================ clients
API_ID = int(os.environ.get("API_ID", "0"))
API_HASH = os.environ.get("API_HASH", "")
BOT_TOKEN = os.environ.get("CONTROL_BOT_TOKEN", "")
OWNER_ID = int(os.environ.get("OWNER_ID", "0"))
SESSION = os.getenv("SESSION_STRING", "")
client = TelegramClient(StringSession(SESSION), API_ID, API_HASH)
ME = None
LLMS = {}
if os.getenv("GEMINI_API_KEY"):
    LLMS["gemini"] = AsyncOpenAI(api_key=os.environ["GEMINI_API_KEY"],
                                 base_url="https://generativelanguage.googleapis.com/v1beta/openai/")
if os.getenv("GROQ_API_KEY"):
    LLMS["groq"] = AsyncOpenAI(api_key=os.environ["GROQ_API_KEY"], base_url="https://api.groq.com/openai/v1")
http = httpx.AsyncClient(timeout=60)


class ApiErr(Exception):
    pass


async def api(method, **p):
    r = await http.post(f"https://api.telegram.org/bot{BOT_TOKEN}/{method}", json=p)
    d = r.json()
    if not d.get("ok"):
        raise ApiErr(d.get("description", "error"))
    return d["result"]


async def llm(msgs, tools=None):
    order = [sget("brain")] + [x for x in ("gemini", "groq") if x != sget("brain")]
    last = None
    for name in order:
        c = LLMS.get(name)
        if not c:
            continue
        try:
            kw = dict(model=sget(name + "_model"), messages=msgs, temperature=0.3)
            if tools:
                kw["tools"] = tools
            return await c.chat.completions.create(**kw)
        except Exception as e:
            last = e
            log(f"AI {name} failed: {type(e).__name__}")
    raise last or RuntimeError("AI key set nahi hai")


# ============================================================ safety helpers
def blocked(ent):
    prot = {str(x).lower().lstrip("@") for x in cget("protected")} | {str(x) for x in cget("blacklist")}
    if isinstance(ent, int):
        return str(ent) in prot
    un = (getattr(ent, "username", None) or "").lower()
    ids = {str(getattr(ent, "id", ""))}
    try:
        ids.add(str(utils.get_peer_id(ent)))
    except Exception:
        pass
    return un in prot or bool(ids & prot)


def in_quiet():
    a, b_ = sget("quiet_start"), sget("quiet_end")
    if not a or not b_:
        return False
    now = datetime.now(TZ).strftime("%H:%M")
    return (a <= now < b_) if a <= b_ else (now >= a or now < b_)


BOT_SENT = set()
LAST_OWNER = {}
REPLIES = {}


def track(m):
    try:
        if len(BOT_SENT) > 5000:
            BOT_SENT.clear()
        BOT_SENT.add((m.chat_id, m.id))
    except Exception:
        pass


async def load_targets():
    out = {"c": [], "g": [], "h": []}
    async for d in client.iter_dialogs():
        e = d.entity
        if blocked(e) or getattr(e, "deleted", False):
            continue
        if d.is_user:
            if getattr(e, "bot", False) or e.id == ME.id:
                continue
            out["c"].append((d.id, d.name))
        elif d.is_group:
            out["g"].append((d.id, d.name))
        elif d.is_channel:
            ar = getattr(e, "admin_rights", None)
            if getattr(e, "creator", False) or (ar and ar.post_messages):
                out["h"].append((d.id, d.name))
    return out


async def search_dialogs(q, limit=8):
    q, out = q.lower(), []
    async for d in client.iter_dialogs():
        if q in (d.name or "").lower() and not blocked(d.entity):
            out.append((d.id, d.name, "c" if d.is_user else "g" if d.is_group else "h"))
            if len(out) >= limit:
                break
    return out


# ============================================================ UI helpers
def b(t, d, st=None):
    x = {"text": t, "callback_data": d}
    if st:
        x["style"] = st
    return x


CANCEL = [b("❌ Cancel", "cancel", "danger")]
BACK = [b("⬅️ Back", "home")]
RK = {"keyboard": [[{"text": "🏠 Menu", "style": "primary"}, {"text": "❓ Help"}, {"text": "❌ Cancel", "style": "danger"}]],
      "resize_keyboard": True, "is_persistent": True}
ST = {"st": None, "d": {}, "ts": 0}


def setst(st, **d):
    ST.update(st=st, d=d, ts=time.time())


def clrst():
    ST.update(st=None, d={}, ts=0)


async def show(cid, mid, text, kb=None):
    text = text[:4000]
    mk = {"inline_keyboard": kb or []}
    if mid:
        try:
            return await api("editMessageText", chat_id=cid, message_id=mid, text=text, parse_mode="HTML", reply_markup=mk)
        except ApiErr as e:
            if "not modified" in str(e):
                return
    return await api("sendMessage", chat_id=cid, text=text, parse_mode="HTML", reply_markup=mk)


async def scr(cid, mid, pair):
    await show(cid, mid, pair[0], pair[1])


def scr_main():
    paused = cget("paused")
    items = [i for i in cget("menu") if i["on"]]
    kb, row = [], []
    for i in items:
        if i["id"] == "pa":
            continue
        row.append(b(f'{i["emoji"]} {i["label"]}', "m:" + i["id"], i["color"] or None))
        if len(row) == 2:
            kb.append(row)
            row = []
    if row:
        kb.append(row)
    for i in items:
        if i["id"] == "pa":
            kb.append([b("▶️ Resume all", "m:pa", "success")] if paused else [b(f'{i["emoji"]} {i["label"]}', "m:pa", i["color"] or None)])
    t = f"<b>🎛 MST Control Panel</b>\n{esc(T('menu_title'))}"
    if paused:
        t += "\n\n🔴 <b>Paused</b>: broadcast, auto-reply aur schedule band hain."
    return t, kb


# ============================================================ broadcast
RUN = {}


def targets_count(d, c):
    return len(d["lists"][c]) if d["mode"][c] == "all" else len(d["sel"][c]) if d["mode"][c] == "some" else 0


def scr_targets():
    d = ST["d"]
    names = {"c": "👤 Chats", "g": "👥 Groups", "h": "📣 Channels"}
    total = sum(targets_count(d, c) for c in "cgh")
    kb = []
    for c in "cgh":
        m = d["mode"][c]
        kb.append([b(f"{names[c]} ({targets_count(d, c)} / {len(d['lists'][c])})", "noop")])
        kb.append([b("All", f"bt:all:{c}", "success" if m == "all" else None),
                   b("Some", f"bt:some:{c}", "primary" if m == "some" else None),
                   b("None", f"bt:none:{c}", "danger" if m == "none" else None)])
    kb.append([b("⬅️ Back", "bt:back"), b("Next ➡️", "bt:prev", "primary")])
    kb.append(CANCEL)
    return f"<b>Step 2/3</b>: kise bhejna hai?\nTotal: <b>{total}</b> chats\n<i>Protected chats aur jahan aap post nahi kar sakte wo list mein nahi hain.</i>", kb


def scr_pick():
    d = ST["d"]
    c = d["cur"]
    lst, sel = d["lists"][c], d["sel"][c]
    n = len(lst)
    pages = max(1, (n + PAGE - 1) // PAGE)
    d["page"] = max(0, min(d["page"], pages - 1))
    kb = []
    for i in range(d["page"] * PAGE, min(n, (d["page"] + 1) * PAGE)):
        kb.append([b(("☑️ " if lst[i][0] in sel else "⬜ ") + lst[i][1][:40], f"bt:tog:{i}")])
    kb.append([b("◀️", "bt:pg:-1"), b(f"{d['page'] + 1}/{pages}", "noop"), b("▶️", "bt:pg:1")])
    kb.append([b("✅ Select all", "bt:pall", "success"), b("🧹 Clear", "bt:pclr"), b("🔄 Invert", "bt:pinv")])
    kb.append([b("✔️ Done", "bt:pdone", "primary")])
    return f"Chuno ({len(sel)} selected, total {n})", kb


def build_targets():
    d, out, seen = ST["d"], [], set()
    for c in "cgh":
        ids = {x[0] for x in d["lists"][c]} if d["mode"][c] == "all" else d["sel"][c] if d["mode"][c] == "some" else set()
        for cid, name in d["lists"][c]:
            if cid in ids and cid not in seen:
                out.append({"id": cid, "name": name})
                seen.add(cid)
    return out


def scr_preview():
    d = ST["d"]
    tg = build_targets()
    avg = (sget("gap_min") + sget("gap_max")) / 2
    mins = int(len(tg) * avg / 60) + 1
    t = (f"<b>Step 3/3: Preview</b>\n\n<blockquote>{esc(d['text'])}</blockquote>\n"
         f"Chats: {targets_count(d, 'c')} | Groups: {targets_count(d, 'g')} | Channels: {targets_count(d, 'h')}\n"
         f"Total <b>{len(tg)}</b>, gap {sget('gap_min')}-{sget('gap_max')} sec, lagbhag {mins} min.\n"
         f"Aaj bheje: {sent_today()}/{sget('daily_limit')}")
    return t, [[b("⬅️ Back", "bt:back2"), b("✅ Send", "bt:send", "success")], CANCEL]


def bc_text(jid, job, status):
    n, i = len(job["targets"]), job["idx"]
    p = int(i / n * 100) if n else 100
    bar = "▓" * (p // 10) + "░" * (10 - p // 10)
    t = f"<b>📢 Broadcast #{jid}</b> ({esc(status)})\n{bar} {p}% ({i}/{n})\n✅ {job['ok']}  ❌ {len(job['fail'])}"
    if status in ("done", "stopped", "limit") and job["fail"]:
        t += "\n\nFailed:\n" + "\n".join(esc(x) for x in job["fail"][:15])
    return t


def bc_kb(jid, status):
    if status == "running":
        return [[b("⏸ Pause", f"bc:pause:{jid}"), b("⏹ Stop", f"bc:stop:{jid}", "danger")]]
    if status == "paused":
        return [[b("▶️ Resume", f"bc:resume:{jid}", "success"), b("⏹ Stop", f"bc:stop:{jid}", "danger")]]
    if status in ("interrupted", "limit"):
        return [[b("▶️ Resume", f"bc:resume:{jid}", "success")]]
    return [[b("↩️ Undo (sent delete karo)", f"bc:undo:{jid}", "danger")], BACK]


async def run_broadcast(jid, mid):
    job = json.loads(db.execute("SELECT data FROM jobs WHERE id=?", (jid,)).fetchone()[0])
    if jid in RUN:
        return
    ctl = RUN[jid] = {"stop": False, "pause": False}
    job["status"] = "running"
    savejob(jid, job)
    if not mid:
        mid = (await show(OWNER_ID, None, bc_text(jid, job, "running"), bc_kb(jid, "running")))["message_id"]
    try:
        while job["idx"] < len(job["targets"]):
            if ctl["stop"]:
                job["status"] = "stopped"
                break
            if ctl["pause"] or cget("paused"):
                await asyncio.sleep(2)
                continue
            if sent_today() >= sget("daily_limit"):
                job["status"] = "limit"
                break
            tg = job["targets"][job["idx"]]
            try:
                ent = await client.get_input_entity(tg["id"])
                if blocked(tg["id"]):
                    raise PermissionError("protected")
                m = await client.send_message(ent, job["text"].replace("{name}", tg["name"]))
                track(m)
                db.execute("INSERT INTO sent VALUES(?,?,?)", (jid, tg["id"], m.id))
                sent_inc()
                job["ok"] += 1
            except errors.FloodWaitError as e:
                log(f"FloodWait {e.seconds}s")
                await asyncio.sleep(e.seconds + 5)
                continue
            except Exception as e:
                job["fail"].append(f"{tg['name']}: {type(e).__name__}")
            job["idx"] += 1
            savejob(jid, job)
            try:
                await show(OWNER_ID, mid, bc_text(jid, job, "running"), bc_kb(jid, "running"))
            except Exception:
                pass
            await asyncio.sleep(random.uniform(sget("gap_min"), sget("gap_max")))
        else:
            job["status"] = "done"
    except Exception as e:
        job["status"] = "interrupted"
        log(f"broadcast error {e}")
    finally:
        RUN.pop(jid, None)
        savejob(jid, job)
        log(f"broadcast #{jid} {job['status']} ok={job['ok']} fail={len(job['fail'])}")
        try:
            await show(OWNER_ID, mid, bc_text(jid, job, job["status"]), bc_kb(jid, job["status"]))
        except Exception:
            pass


async def undo_broadcast(jid):
    rows = db.execute("SELECT chat,mid FROM sent WHERE job=?", (jid,)).fetchall()
    by = {}
    for c, m in rows:
        by.setdefault(c, []).append(m)
    n = 0
    for c, ids in by.items():
        try:
            await client.delete_messages(await client.get_input_entity(c), ids)
            n += len(ids)
            await asyncio.sleep(1)
        except Exception as e:
            log(f"undo fail {c}: {type(e).__name__}")
    db.execute("DELETE FROM sent WHERE job=?", (jid,))
    db.commit()
    return n


# ============================================================ auto reply
def scr_ar():
    rules = cget("rules")
    kb = [[b(f"{'🟢' if r['on'] else '🔴'} {r['name'][:28]}", f"ar:o:{k}")] for k, r in rules.items()]
    kb.append([b("➕ Naya rule", "ar:new", "success")])
    kb.append(BACK)
    return f"<b>🤖 Auto-Reply</b>\nRules: {len(rules)}. Groups/channels mein sirf mention ya reply par jawab.", kb


def scr_ar_item(k):
    r = cget("rules").get(k)
    if not r:
        return scr_ar()
    t = (f"<b>{esc(r['name'])}</b>\nStatus: {'ON' if r['on'] else 'OFF'}\nSirf mention par: {'haan' if r['mention'] else 'nahi'}\n\n"
         f"<blockquote>{esc(r['instr'])}</blockquote>")
    kb = [[b("🟢 ON" if not r["on"] else "🔴 OFF", f"ar:t:{k}", "success" if not r["on"] else "danger"),
           b("Mention-only", f"ar:m:{k}", "primary")],
          [b("✏️ Instruction", f"ar:e:{k}"), b("🗑 Delete", f"ar:d:{k}", "danger")],
          [b("⬅️ Back", "m:ar")]]
    return t, kb


async def ai_reply(rule, convo):
    r = await llm([{"role": "system", "content": f"You reply as the account owner on Telegram. Instruction: {rule['instr']}\n"
                    "Write ONLY the reply text, short and natural, in the other person's language (Hindi/English/Hinglish). "
                    "Never invent order, price or payment details; if unsure, say you will check and get back."},
                   {"role": "user", "content": convo}])
    return (r.choices[0].message.content or "").strip()


def register_handlers():
    @client.on(events.NewMessage(outgoing=True))
    async def _out(ev):
        await asyncio.sleep(1)
        if (ev.chat_id, ev.id) not in BOT_SENT:
            LAST_OWNER[ev.chat_id] = time.time()

    @client.on(events.NewMessage(incoming=True))
    async def _in(ev):
        try:
            if cget("paused") or not sget("feat_autoreply") or not sget("ai_on") or not ev.raw_text:
                return
            rule = cget("rules").get(str(ev.chat_id))
            if not rule or not rule["on"] or in_quiet():
                return
            ent = await ev.get_chat()
            if blocked(ent):
                return
            if time.time() - LAST_OWNER.get(ev.chat_id, 0) < sget("takeover_min") * 60:
                return
            if ev.is_group or ev.is_channel:
                if rule["mention"]:
                    rm = await ev.message.get_reply_message()
                    un = (ME.username or "").lower()
                    ok = ev.message.mentioned or (rm is not None and rm.out) or (un and "@" + un in ev.raw_text.lower())
                    if not ok:
                        return
            q = REPLIES.setdefault(ev.chat_id, deque())
            now = time.time()
            while q and now - q[0] > 3600:
                q.popleft()
            if len(q) >= sget("loop_limit"):
                return
            hist = await client.get_messages(ev.chat_id, limit=10)
            convo = "\n".join(f"{'me' if m.out else 'them'}: {m.text}" for m in reversed(hist) if m.text)
            text = await ai_reply(rule, convo)
            if not text:
                return
            if sget("typing"):
                async with client.action(ev.chat_id, "typing"):
                    await asyncio.sleep(random.uniform(2, 6))
            m = await (ev.message.reply(text) if (ev.is_group or ev.is_channel) else client.send_message(ev.chat_id, text))
            track(m)
            q.append(now)
        except Exception as e:
            log(f"auto-reply error {type(e).__name__}: {e}")


# ============================================================ AI command agent
FUT = {}


async def confirm(desc):
    tok = str(int(time.time() * 1000))[-8:]
    fut = asyncio.get_event_loop().create_future()
    FUT[tok] = fut
    await api("sendMessage", chat_id=OWNER_ID, parse_mode="HTML", text=f"⚠️ <b>Confirm karo</b>\n{esc(desc)}",
              reply_markup={"inline_keyboard": [[b("✅ Haan", "cf:y:" + tok, "success"), b("❌ Nahi", "cf:n:" + tok, "danger")]]})
    try:
        return await asyncio.wait_for(fut, 120)
    except asyncio.TimeoutError:
        return False
    finally:
        FUT.pop(tok, None)


async def resolve_chat(ref):
    ref, ent = str(ref).strip(), None
    if ref.lstrip("-").isdigit():
        ent = await client.get_entity(int(ref))
    elif ref.startswith("@"):
        ent = await client.get_entity(ref)
    else:
        async for d in client.iter_dialogs():
            if ref.lower() in (d.name or "").lower():
                ent = d.entity
                break
    if ent is None:
        raise ValueError("chat not found: " + ref)
    if blocked(ent):
        raise PermissionError("protected/blacklisted chat, is par kaam allowed nahi")
    return ent


async def t_list_chats(query="", limit=15):
    out = []
    async for d in client.iter_dialogs():
        if query.lower() in (d.name or "").lower() and not blocked(d.entity):
            out.append(f"{d.name} | id={d.id}")
            if len(out) >= int(limit):
                break
    return "\n".join(out) or "no chats"


async def t_read_chat(chat, limit=15):
    ent = await resolve_chat(chat)
    ms = await client.get_messages(ent, limit=int(limit))
    return "\n".join(f"[{m.date:%d %b %H:%M}] {'me' if m.out else 'them'}: {m.text or '<media>'}" for m in reversed(ms)) or "empty"


async def t_search_messages(chat, query, limit=10):
    ms = await client.get_messages(await resolve_chat(chat), search=query, limit=int(limit))
    return "\n".join(f"[{m.date:%d %b %H:%M}] {m.text}" for m in ms) or "nothing found"


async def t_send_message(chat, text):
    m = await client.send_message(await resolve_chat(chat), text)
    track(m)
    return "sent"


async def t_forward_messages(from_chat, to_chat, limit=1):
    src, dst = await resolve_chat(from_chat), await resolve_chat(to_chat)
    ms = await client.get_messages(src, limit=int(limit))
    await client.forward_messages(dst, list(reversed(ms)))
    return f"forwarded {len(ms)}"


async def t_mark_read(chat):
    await client.send_read_acknowledge(await resolve_chat(chat))
    return "marked read"


async def t_delete_my_messages(chat, count=1):
    ent = await resolve_chat(chat)
    if not await confirm(f"{chat} mein aapke last {count} messages delete honge"):
        return "owner ne cancel kiya"
    mine = [m async for m in client.iter_messages(ent, from_user="me", limit=int(count))]
    await client.delete_messages(ent, mine)
    return f"deleted {len(mine)}"


async def t_leave_chat(chat):
    ent = await resolve_chat(chat)
    if not await confirm(f"{chat} chhodna hai"):
        return "owner ne cancel kiya"
    await client.delete_dialog(ent)
    return "left"


TFUN = {f.__name__[2:]: f for f in [t_list_chats, t_read_chat, t_search_messages, t_send_message,
                                     t_forward_messages, t_mark_read, t_delete_my_messages, t_leave_chat]}


def TL(name, desc, props=None, req=None):
    return {"type": "function", "function": {"name": name, "description": desc,
            "parameters": {"type": "object", "properties": props or {}, "required": req or []}}}


_S, _I = {"type": "string"}, {"type": "integer"}
_C = {"chat": {"type": "string", "description": "chat name, @username or id"}}
TOOLS = [
    TL("list_chats", "List/search chats by name", {"query": _S, "limit": _I}),
    TL("read_chat", "Read recent messages", {**_C, "limit": _I}, ["chat"]),
    TL("search_messages", "Search text in a chat", {**_C, "query": _S, "limit": _I}, ["chat", "query"]),
    TL("send_message", "Send a message to one chat", {**_C, "text": _S}, ["chat", "text"]),
    TL("forward_messages", "Forward last N messages", {"from_chat": _S, "to_chat": _S, "limit": _I}, ["from_chat", "to_chat"]),
    TL("mark_read", "Mark chat read", _C, ["chat"]),
    TL("delete_my_messages", "Delete my last N messages (needs confirmation)", {**_C, "count": _I}, ["chat"]),
    TL("leave_chat", "Leave a chat (needs confirmation)", _C, ["chat"]),
]


async def agent(cmd):
    msgs = [{"role": "system", "content": "You manage the owner's Telegram account. Owner speaks Hindi/English/Hinglish. "
             "Use tools and COMPLETE the task step by step. If unsure about a chat, call list_chats first; never invent names. "
             "Reply in the owner's language in 1-3 short lines. Now: " + datetime.now(TZ).strftime("%A %d %b %Y %H:%M")},
            {"role": "user", "content": cmd}]
    for _ in range(8):
        m = (await llm(msgs, TOOLS)).choices[0].message
        msgs.append(m.model_dump(exclude_none=True))
        if not m.tool_calls:
            return m.content or "Done."
        for tc in m.tool_calls:
            try:
                out = await TFUN[tc.function.name](**json.loads(tc.function.arguments or "{}"))
            except Exception as e:
                out = f"ERROR: {type(e).__name__}: {e}"
            msgs.append({"role": "tool", "tool_call_id": tc.id, "content": str(out)[:6000]})
    return "Bahut steps ho gaye, kaam adhoora ho sakta hai."


# ============================================================ schedule
def parse_when(s):
    s, now = s.strip().lower(), datetime.now(TZ)
    try:
        if s.endswith("m") and s[:-1].isdigit():
            return (now + timedelta(minutes=int(s[:-1]))).timestamp()
        if s.endswith("h") and s[:-1].isdigit():
            return (now + timedelta(hours=int(s[:-1]))).timestamp()
        if len(s) <= 5 and ":" in s:
            h, m = map(int, s.split(":"))
            t = now.replace(hour=h, minute=m, second=0, microsecond=0)
            return (t if t > now else t + timedelta(days=1)).timestamp()
        d, hm = s.split()
        dd, mm = map(int, d.split("-"))
        h, m = map(int, hm.split(":"))
        t = now.replace(month=mm, day=dd, hour=h, minute=m, second=0, microsecond=0)
        return (t if t > now else t.replace(year=now.year + 1)).timestamp()
    except Exception:
        return None


def scr_sc():
    rows = db.execute("SELECT id,data FROM jobs WHERE kind='sc' AND status='pending' ORDER BY id").fetchall()
    kb, t = [], "<b>⏰ Scheduled</b>\n"
    for jid, data in rows[:15]:
        j = json.loads(data)
        w = datetime.fromtimestamp(j["when"], TZ).strftime("%d %b %H:%M")
        t += f"\n#{jid} {esc(j['name'])} ({w})"
        kb.append([b(f"🗑 #{jid} cancel", f"sc:x:{jid}", "danger")])
    if not rows:
        t += "\nKoi pending schedule nahi."
    kb.insert(0, [b("➕ Naya schedule", "sc:new", "success")])
    kb.append(BACK)
    return t, kb


async def scheduler():
    while True:
        await asyncio.sleep(15)
        try:
            if cget("paused") or not sget("feat_schedule"):
                continue
            for jid, data in db.execute("SELECT id,data FROM jobs WHERE kind='sc' AND status='pending'").fetchall():
                j = json.loads(data)
                if j["when"] > time.time():
                    continue
                try:
                    if blocked(j["chat"]):
                        raise PermissionError("protected")
                    m = await client.send_message(await client.get_input_entity(j["chat"]), j["text"])
                    track(m)
                    j["status"] = "done"
                except Exception as e:
                    j["status"] = "failed"
                    await api("sendMessage", chat_id=OWNER_ID, text=f"⚠️ Schedule #{jid} fail: {type(e).__name__}")
                savejob(jid, j)
                log(f"schedule #{jid} {j['status']}")
        except Exception as e:
            log(f"scheduler error {e}")


async def janitor():
    while True:
        await asyncio.sleep(3600)
        cut = time.time() - sget("retention_days") * 86400
        db.execute("DELETE FROM logs WHERE ts<?", (cut,))
        db.execute("DELETE FROM jobs WHERE ts<? AND status NOT IN ('pending','running','paused','interrupted')", (cut,))
        db.execute("DELETE FROM sent WHERE job NOT IN (SELECT id FROM jobs)")
        db.commit()


# ============================================================ settings / control center screens
def fmt(v):
    return "ON" if v is True else "OFF" if v is False else (str(v) or "-")


def scr_settings():
    s = {**DEFAULTS["s"], **cget("s")}
    kb = [[b(f"{m[1]}: {fmt(s[m[0]])}", "se:" + m[0])] for m in SMETA]
    kb.append(BACK)
    return "<b>⚙️ Settings</b>\nAPI keys server ke environment mein rehti hain (panel mein nahi).", kb


def scr_cc():
    return "<b>🎛 Control Center</b>\nMenu, texts, features, rollback, backup sab yahan se.", [
        [b("🧩 Menu aur buttons", "cc:menu", "primary"), b("📝 Texts", "cc:txt", "primary")],
        [b("🔀 Features on/off", "cc:feat", "primary"), b("♻️ Rollback", "cc:hist")],
        [b("💾 Backup", "cc:bk", "success"), b("📥 Restore", "cc:rs")],
        [b("🛡 Protected", "cc:prot"), b("🚫 Blacklist", "cc:bl")], BACK]


def scr_menu_ed():
    kb = [[b(f"{i['emoji']} {i['label']} · {'ON' if i['on'] else 'OFF'}", "mn:o:" + i["id"])] for i in cget("menu")]
    kb.append([b("♻️ Reset menu", "mn:reset", "danger")])
    kb.append([b("⬅️ Back", "m:cc")])
    return "<b>🧩 Menu aur buttons</b>\nItem chuno: rename, emoji, rang, order, on/off.", kb


def scr_menu_item(i):
    m = next((x for x in cget("menu") if x["id"] == i), None)
    if not m:
        return scr_menu_ed()
    t = f"<b>{esc(m['emoji'])} {esc(m['label'])}</b>\nRang: {m['color'] or 'grey'} | {'ON' if m['on'] else 'OFF'}"
    return t, [[b("✏️ Rename", f"mn:ren:{i}"), b("😀 Emoji", f"mn:emo:{i}")],
               [b("🎨 Rang badlo", f"mn:col:{i}", m["color"] or None), b("👁 On/Off", f"mn:tg:{i}")],
               [b("⬆️", f"mn:up:{i}"), b("⬇️", f"mn:dn:{i}")], [b("⬅️ Back", "cc:menu")]]


def scr_texts():
    kb = [[b(k, "tx:o:" + k)] for k in DEFAULTS["texts"]]
    kb.append([b("⬅️ Back", "m:cc")])
    return "<b>📝 Texts</b>\nKisi bhi message ka text badlo.", kb


def scr_feats():
    s = {**DEFAULTS["s"], **cget("s")}
    kb = [[b(f"{n}: {fmt(s[k])}", "ft:" + k, "success" if s[k] else "danger")] for k, n in FEATS]
    kb.append([b("⬅️ Back", "m:cc")])
    return "<b>🔀 Features</b>\nOff karne par wo function band ho jayega.", kb


def scr_hist():
    rows = db.execute("SELECT id,k,ts FROM hist ORDER BY id DESC LIMIT 10").fetchall()
    kb = [[b(f"↩️ #{i} {k} ({datetime.fromtimestamp(ts, TZ):%d %b %H:%M})", f"hs:{i}")] for i, k, ts in rows]
    kb.append([b("⬅️ Back", "m:cc")])
    return "<b>♻️ Rollback</b>\nPichli value wapas laane ke liye chuno (ye bhi undo ho sakta hai).", kb


def scr_list(key, title, back="m:cc"):
    items = cget(key)
    kb = [[b(f"🗑 {x}", f"ls:{key}:{x}", "danger")] for x in items]
    kb.append([b("➕ Add", f"ls:{key}:+", "success")])
    kb.append([b("⬅️ Back", back)])
    return f"<b>{title}</b>\n" + ("\n".join(esc(x) for x in items) or "khaali"), kb


def scr_status():
    rules = cget("rules")
    n_sc = db.execute("SELECT COUNT(*) FROM jobs WHERE kind='sc' AND status='pending'").fetchone()[0]
    lg = db.execute("SELECT ts,msg FROM logs ORDER BY id DESC LIMIT 8").fetchall()
    lb = db.execute("SELECT id,data FROM jobs WHERE kind='bc' ORDER BY id DESC LIMIT 1").fetchone()
    up = int((time.time() - START) / 60)
    t = (f"<b>📊 Status</b>\nPaused: {'haan' if cget('paused') else 'nahi'} | Uptime: {up} min\n"
         f"Aaj bheje: {sent_today()}/{sget('daily_limit')}\nAuto-reply rules ON: {sum(1 for r in rules.values() if r['on'])}/{len(rules)}\n"
         f"Pending schedule: {n_sc}")
    if lb:
        j = json.loads(lb[1])
        t += f"\nAakhri broadcast #{lb[0]}: {j['status']} ✅{j['ok']} ❌{len(j['fail'])}"
    t += "\n\n<b>Logs</b>\n" + "\n".join(f"{datetime.fromtimestamp(ts, TZ):%H:%M} {esc(m)}" for ts, m in lg)
    return t, [[b("🔄 Refresh", "m:st", "primary")], BACK]


# ============================================================ input handling
def validate(key, raw):
    meta = next(m for m in SMETA if m[0] == key)
    raw = raw.strip()
    if meta[2] == "int":
        if not raw.lstrip("-").isdigit() or not meta[3] <= int(raw) <= meta[4]:
            return False, None, f"{meta[3]} se {meta[4]} ke beech number likho"
        v = int(raw)
        if key == "gap_min" and v > sget("gap_max"):
            return False, None, "Min gap, max gap se bada nahi ho sakta"
        if key == "gap_max" and v < sget("gap_min"):
            return False, None, "Max gap, min gap se chhota nahi ho sakta"
        return True, v, ""
    if meta[2] == "time":
        if raw in ("", "-"):
            return True, "", ""
        try:
            datetime.strptime(raw, "%H:%M")
            return True, raw, ""
        except ValueError:
            return False, None, "HH:MM likho (jaise 23:30) ya '-' khaali karne ke liye"
    return (True, raw, "") if raw else (False, None, "Khaali nahi ho sakta")


async def handle_input(cid, text):
    st, d = ST["st"], ST["d"]
    text = text.strip()
    if st == "bc_text":
        if not text:
            return await show(cid, None, "Pehle message likho.", [CANCEL])
        lists = await load_targets()
        setst("bc_targets", text=text, lists=lists, mode={c: "none" for c in "cgh"}, sel={c: set() for c in "cgh"}, cur="c", page=0)
        return await scr(cid, None, scr_targets())
    if st in ("pick_ar", "pick_sc", "pick_bl"):
        res = await search_dialogs(text)
        if not res:
            return await show(cid, None, "Kuch nahi mila. Dobara naam likho.", [CANCEL])
        d["res"] = res
        kb = [[b(f"{'👤' if k == 'c' else '👥' if k == 'g' else '📣'} {n[:36]}", f"pk:{i}")] for i, (_, n, k) in enumerate(res)]
        return await show(cid, None, "Chat chuno:", kb + [CANCEL])
    if st == "ar_instr":
        d["instr"] = text
        d.setdefault("mention", d["kind"] != "c")
        setst("ar_opts", **d)
        return await show(cid, None, f"<b>{esc(d['name'])}</b>\n<blockquote>{esc(text)}</blockquote>\nSirf mention par: <b>{'haan' if d['mention'] else 'nahi'}</b>",
                          [[b("Mention-only toggle", "arn:m", "primary")], [b("💾 Save", "arn:save", "success")], CANCEL])
    if st == "ar_edit":
        rules = cget("rules")
        if d["key"] in rules:
            rules[d["key"]]["instr"] = text
            cset("rules", rules)
        clrst()
        return await scr(cid, None, scr_ar_item(d["key"]))
    if st == "sc_text":
        d["text"] = text
        setst("sc_time", **d)
        return await show(cid, None, esc(T("sc_time_ask")), [CANCEL])
    if st == "sc_time":
        w = parse_when(text)
        if not w:
            return await show(cid, None, "Samajh nahi aaya. 30m, 2h, 18:30 ya 25-12 09:00 likho.", [CANCEL])
        job = {"chat": d["chat"], "name": d["name"], "text": d["text"], "when": w, "status": "pending"}
        db.execute("INSERT INTO jobs(kind,status,data,ts) VALUES('sc','pending',?,?)", (json.dumps(job, ensure_ascii=False), time.time()))
        db.commit()
        clrst()
        return await scr(cid, None, scr_sc())
    if st == "ai_cmd":
        clrst()
        w = await show(cid, None, "⏳ Kaam chal raha hai...", [])
        try:
            out = await agent(text)
        except Exception as e:
            out = f"Error: {type(e).__name__}: {e}"
        return await show(cid, w["message_id"], esc(out[:3800]), [BACK])
    if st == "set_val":
        ok, v, err = validate(d["key"], text)
        if not ok:
            return await show(cid, None, "❌ " + esc(err), [CANCEL])
        sset(d["key"], v)
        clrst()
        return await scr(cid, None, scr_settings())
    if st == "tx_edit":
        if not text:
            return await show(cid, None, "Khaali nahi ho sakta.", [CANCEL])
        tx = cget("texts")
        tx[d["key"]] = text
        cset("texts", tx)
        clrst()
        return await scr(cid, None, scr_texts())
    if st in ("mn_ren", "mn_emo"):
        if not text:
            return
        menu = cget("menu")
        for m in menu:
            if m["id"] == d["id"]:
                m["label" if st == "mn_ren" else "emoji"] = text[:30] if st == "mn_ren" else text[:4]
        cset("menu", menu)
        clrst()
        return await scr(cid, None, scr_menu_item(d["id"]))
    if st == "ls_add":
        items = cget(d["key"])
        v = text.lstrip("@")
        if v and v not in items:
            items.append(v)
            cset(d["key"], items)
        clrst()
        return await scr(cid, None, scr_list(d["key"], "🛡 Protected" if d["key"] == "protected" else "🚫 Blacklist"))
    await show(cid, None, "Menu se option chuno.", [BACK])


async def on_message(m):
    uid, cid = m["from"]["id"], m["chat"]["id"]
    if uid != OWNER_ID:
        return await api("sendMessage", chat_id=cid, text=T("locked"))
    if ST["st"] and time.time() - ST["ts"] > sget("state_ttl_min") * 60:
        clrst()
    text = m.get("text", "")
    if text in ("/start", "/menu", "🏠 Menu"):
        clrst()
        if text == "/start":
            await api("sendMessage", chat_id=cid, text="✅ Ready", reply_markup=RK)
        return await scr(cid, None, scr_main())
    if text in ("❌ Cancel", "/cancel"):
        clrst()
        await api("sendMessage", chat_id=cid, text="Cancel kar diya.")
        return await scr(cid, None, scr_main())
    if text in ("❓ Help", "/help"):
        return await show(cid, None, esc(T("help")), [BACK])
    if m.get("document") and ST["st"] == "restore":
        return await do_restore(cid, m["document"]["file_id"])
    if ST["st"]:
        return await handle_input(cid, text)
    await scr(cid, None, scr_main())


async def do_restore(cid, fid):
    try:
        f = await api("getFile", file_id=fid)
        r = await http.get(f"https://api.telegram.org/file/bot{BOT_TOKEN}/{f['file_path']}")
        data = r.json()
        if not isinstance(data, dict) or not set(data) <= set(DEFAULTS):
            raise ValueError("galat backup file")
        for k, v in data.items():
            if type(v) is not type(DEFAULTS[k]):
                raise ValueError(f"{k} ka type galat hai")
        for k, v in data.items():
            cset(k, v)
        clrst()
        await show(cid, None, "✅ Restore ho gaya.", [BACK])
    except Exception as e:
        await show(cid, None, f"❌ Restore fail: {esc(e)}", [CANCEL])


async def feat_check(cid, mid, key):
    if not sget(key):
        await show(cid, mid, "Ye feature off hai. Control Center → Features se on karo.", [BACK])
        return False
    return True


async def on_callback(q):
    if q["from"]["id"] != OWNER_ID:
        return await api("answerCallbackQuery", callback_query_id=q["id"])
    cid, mid, data = q["message"]["chat"]["id"], q["message"]["message_id"], q["data"]
    await api("answerCallbackQuery", callback_query_id=q["id"])
    if ST["st"] and time.time() - ST["ts"] > sget("state_ttl_min") * 60:
        clrst()
    p = data.split(":")
    a = p[0]
    try:
        if data == "noop":
            return
        if data in ("home", "cancel"):
            clrst()
            return await scr(cid, mid, scr_main())
        if a == "m":
            return await menu_route(cid, mid, p[1])
        if a == "cf":
            f = FUT.get(p[2])
            if f and not f.done():
                f.set_result(p[1] == "y")
            return await show(cid, mid, "✅ Haan" if p[1] == "y" else "❌ Nahi", [])
        if a == "bt":
            return await bt_route(cid, mid, p)
        if a == "bc":
            return await bc_route(cid, mid, p)
        if a == "ar":
            return await ar_route(cid, mid, p)
        if a == "arn":
            d = ST["d"]
            if p[1] == "m":
                d["mention"] = not d.get("mention", True)
                return await show(cid, mid, f"Sirf mention par: <b>{'haan' if d['mention'] else 'nahi'}</b>",
                                  [[b("Mention-only toggle", "arn:m", "primary")], [b("💾 Save", "arn:save", "success")], CANCEL])
            rules = cget("rules")
            rules[str(d["chat"])] = {"name": d["name"], "instr": d["instr"], "mention": d.get("mention", True), "on": True}
            cset("rules", rules)
            clrst()
            return await scr(cid, mid, scr_ar())
        if a == "pk":
            d = ST["d"]
            cid2, name, kind = d["res"][int(p[1])]
            if ST["st"] == "pick_ar":
                setst("ar_instr", chat=cid2, name=name, kind=kind)
                return await show(cid, mid, f"<b>{esc(name)}</b>\nAb instruction likho (AI kaise reply kare).", [CANCEL])
            if ST["st"] == "pick_sc":
                setst("sc_text", chat=cid2, name=name)
                return await show(cid, mid, f"<b>{esc(name)}</b>\nAb message likho.", [CANCEL])
            if ST["st"] == "pick_bl":
                bl = cget("blacklist")
                bl.append(str(cid2))
                cset("blacklist", bl)
                clrst()
                return await scr(cid, mid, scr_list("blacklist", "🚫 Blacklist"))
        if a == "sc":
            if p[1] == "new":
                if not await feat_check(cid, mid, "feat_schedule"):
                    return
                setst("pick_sc")
                return await show(cid, mid, esc(T("sc_ask")), [CANCEL])
            if p[1] == "x":
                row = db.execute("SELECT data FROM jobs WHERE id=?", (int(p[2]),)).fetchone()
                if row:
                    j = json.loads(row[0])
                    j["status"] = "cancelled"
                    savejob(int(p[2]), j)
                return await scr(cid, mid, scr_sc())
        if a == "se":
            return await se_route(cid, mid, p[1])
        if a == "ft":
            sset(p[1], not sget(p[1]))
            return await scr(cid, mid, scr_feats())
        if a == "cc":
            return await cc_route(cid, mid, p[1])
        if a == "mn":
            return await mn_route(cid, mid, p)
        if a == "tx":
            return await tx_route(cid, mid, p)
        if a == "hs":
            row = db.execute("SELECT k,old FROM hist WHERE id=?", (int(p[1]),)).fetchone()
            if row:
                cset(row[0], json.loads(row[1]))
            return await scr(cid, mid, scr_hist())
        if a == "ls":
            key, val = p[1], ":".join(p[2:])
            if val == "+":
                setst("ls_add", key=key)
                return await show(cid, mid, "Username (@ ke saath/bina) ya chat id likho.", [CANCEL])
            items = cget(key)
            if val in items:
                items.remove(val)
                cset(key, items)
            return await scr(cid, mid, scr_list(key, "🛡 Protected" if key == "protected" else "🚫 Blacklist"))
    except Exception as e:
        log(f"callback error {data}: {type(e).__name__}: {e}")
        await show(cid, mid, f"⚠️ Error: {esc(type(e).__name__)}", [BACK])


async def menu_route(cid, mid, i):
    if i == "pa":
        cset("paused", not cget("paused"))
        log("paused" if cget("paused") else "resumed")
        return await scr(cid, mid, scr_main())
    if i == "bc":
        if not await feat_check(cid, mid, "feat_broadcast"):
            return
        setst("bc_text")
        return await show(cid, mid, esc(T("bc_ask")), [CANCEL])
    if i == "ar":
        if not await feat_check(cid, mid, "feat_autoreply"):
            return
        return await scr(cid, mid, scr_ar())
    if i == "ch":
        return await show(cid, mid, "<b>💬 Chats and Lists</b>", [[b("🛡 Protected", "cc:prot"), b("🚫 Blacklist", "cc:bl")], BACK])
    if i == "sc":
        return await scr(cid, mid, scr_sc())
    if i == "od":
        return await show(cid, mid, esc(T("od_stub")), [BACK])
    if i == "mw":
        return await show(cid, mid, esc(T("mw_stub")), [BACK])
    if i == "ai":
        if not await feat_check(cid, mid, "feat_ai"):
            return
        setst("ai_cmd")
        return await show(cid, mid, esc(T("ai_ask")), [CANCEL])
    if i == "st":
        return await scr(cid, mid, scr_status())
    if i == "se":
        return await scr(cid, mid, scr_settings())
    if i == "cc":
        return await scr(cid, mid, scr_cc())
    if i == "hp":
        return await show(cid, mid, esc(T("help")), [BACK])
    if i == "ar":
        return await scr(cid, mid, scr_ar())


async def bt_route(cid, mid, p):
    if ST["st"] not in ("bc_targets", "bc_pick"):
        return await show(cid, mid, "Session expire ho gaya. Dobara Broadcast se shuru karo.", [BACK])
    d, c = ST["d"], p[1]
    if c in ("all", "none"):
        d["mode"][p[2]] = c
        if c == "none":
            d["sel"][p[2]] = set()
        return await scr(cid, mid, scr_targets())
    if c == "some":
        d["cur"], d["page"] = p[2], 0
        d["mode"][p[2]] = "some"
        ST["st"] = "bc_pick"
        return await scr(cid, mid, scr_pick())
    if c == "tog":
        cur = d["cur"]
        x = d["lists"][cur][int(p[2])][0]
        d["sel"][cur] ^= {x}
        return await scr(cid, mid, scr_pick())
    if c == "pg":
        d["page"] += int(p[2])
        return await scr(cid, mid, scr_pick())
    if c == "pall":
        d["sel"][d["cur"]] = {x[0] for x in d["lists"][d["cur"]]}
        return await scr(cid, mid, scr_pick())
    if c == "pclr":
        d["sel"][d["cur"]] = set()
        return await scr(cid, mid, scr_pick())
    if c == "pinv":
        d["sel"][d["cur"]] = {x[0] for x in d["lists"][d["cur"]]} - d["sel"][d["cur"]]
        return await scr(cid, mid, scr_pick())
    if c == "pdone":
        cur, n = d["cur"], len(d["sel"][d["cur"]])
        d["mode"][cur] = "none" if n == 0 else "all" if n == len(d["lists"][cur]) else "some"
        ST["st"] = "bc_targets"
        return await scr(cid, mid, scr_targets())
    if c == "back":
        setst("bc_text")
        return await show(cid, mid, esc(T("bc_ask")), [CANCEL])
    if c in ("prev", "back2"):
        if c == "back2":
            return await scr(cid, mid, scr_targets())
        if not build_targets():
            return await show(cid, mid, "Kam se kam ek chat chuno.", scr_targets()[1])
        return await scr(cid, mid, scr_preview())
    if c == "send":
        tg = build_targets()
        if sent_today() + len(tg) > sget("daily_limit"):
            return await show(cid, mid, f"Daily limit {sget('daily_limit')} hai, aaj {sent_today()} bheje. Kam chats chuno ya Settings mein limit badlo.",
                              [[b("⬅️ Back", "bt:back2")]])
        job = {"text": d["text"], "targets": tg, "idx": 0, "ok": 0, "fail": [], "status": "running"}
        db.execute("INSERT INTO jobs(kind,status,data,ts) VALUES('bc','running',?,?)", (json.dumps(job, ensure_ascii=False), time.time()))
        db.commit()
        jid = db.execute("SELECT last_insert_rowid()").fetchone()[0]
        clrst()
        asyncio.create_task(run_broadcast(jid, mid))


async def bc_route(cid, mid, p):
    c, jid = p[1], int(p[2])
    if c == "pause" and jid in RUN:
        RUN[jid]["pause"] = True
        row = json.loads(db.execute("SELECT data FROM jobs WHERE id=?", (jid,)).fetchone()[0])
        return await show(cid, mid, bc_text(jid, row, "paused"), bc_kb(jid, "paused"))
    if c == "resume":
        if jid in RUN:
            RUN[jid]["pause"] = False
        else:
            asyncio.create_task(run_broadcast(jid, mid))
        return
    if c == "stop":
        if jid in RUN:
            RUN[jid]["stop"] = True
            RUN[jid]["pause"] = False
        return
    if c == "undo":
        return await show(cid, mid, "Sab bheje hue messages delete karne hain?", [[b("✅ Haan, delete", f"bc:undo_ok:{jid}", "danger"), b("❌ Nahi", "home")]])
    if c == "undo_ok":
        n = await undo_broadcast(jid)
        return await show(cid, mid, f"↩️ {n} messages delete ho gaye.", [BACK])


async def ar_route(cid, mid, p):
    c = p[1]
    rules = cget("rules")
    if c == "new":
        setst("pick_ar")
        return await show(cid, mid, esc(T("ar_ask")), [CANCEL])
    k = p[2]
    if c == "o":
        return await scr(cid, mid, scr_ar_item(k))
    if k in rules:
        if c == "t":
            rules[k]["on"] = not rules[k]["on"]
        elif c == "m":
            rules[k]["mention"] = not rules[k]["mention"]
        elif c == "d":
            del rules[k]
            cset("rules", rules)
            return await scr(cid, mid, scr_ar())
        elif c == "e":
            setst("ar_edit", key=k)
            return await show(cid, mid, "Nayi instruction likho.", [CANCEL])
        cset("rules", rules)
    return await scr(cid, mid, scr_ar_item(k))


async def se_route(cid, mid, key):
    meta = next(m for m in SMETA if m[0] == key)
    if meta[2] == "bool":
        sset(key, not sget(key))
        return await scr(cid, mid, scr_settings())
    if meta[2] == "choice":
        opts = meta[3]
        sset(key, opts[(opts.index(sget(key)) + 1) % len(opts)])
        return await scr(cid, mid, scr_settings())
    setst("set_val", key=key)
    return await show(cid, mid, f"<b>{esc(meta[1])}</b>\nAbhi: <code>{esc(fmt(sget(key)))}</code>\nNaya value likho.", [CANCEL])


async def cc_route(cid, mid, c):
    if c == "menu":
        return await scr(cid, mid, scr_menu_ed())
    if c == "txt":
        return await scr(cid, mid, scr_texts())
    if c == "feat":
        return await scr(cid, mid, scr_feats())
    if c == "hist":
        return await scr(cid, mid, scr_hist())
    if c == "prot":
        return await scr(cid, mid, scr_list("protected", "🛡 Protected"))
    if c == "bl":
        setst("pick_bl")
        t, kb = scr_list("blacklist", "🚫 Blacklist")
        return await show(cid, mid, t + "\n\nNaya add karne ke liye chat ka naam likho (search).", kb)
    if c == "bk":
        data = json.dumps({k: cget(k) for k in DEFAULTS}, ensure_ascii=False, indent=1).encode()
        await http.post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendDocument", data={"chat_id": cid, "caption": "💾 Backup"},
                        files={"document": ("control_backup.json", data)})
        return
    if c == "rs":
        setst("restore")
        return await show(cid, mid, "Backup .json file yahan bhejo.", [CANCEL])


async def mn_route(cid, mid, p):
    c = p[1]
    menu = cget("menu")
    if c == "reset":
        cset("menu", DEFAULTS["menu"])
        return await scr(cid, mid, scr_menu_ed())
    i = p[2]
    idx = next((n for n, m in enumerate(menu) if m["id"] == i), None)
    if idx is None:
        return await scr(cid, mid, scr_menu_ed())
    if c == "o":
        return await scr(cid, mid, scr_menu_item(i))
    if c in ("ren", "emo"):
        setst("mn_ren" if c == "ren" else "mn_emo", id=i)
        return await show(cid, mid, "Naya " + ("naam" if c == "ren" else "emoji") + " likho.", [CANCEL])
    if c == "col":
        menu[idx]["color"] = COLORS[(COLORS.index(menu[idx]["color"]) + 1) % len(COLORS)]
    elif c == "tg":
        if i == "cc":
            return await show(cid, mid, "Control Center band nahi kar sakte, warna panel lock ho jayega.", [[b("⬅️ Back", "cc:menu")]])
        menu[idx]["on"] = not menu[idx]["on"]
    elif c in ("up", "dn"):
        j = idx - 1 if c == "up" else idx + 1
        if 0 <= j < len(menu):
            menu[idx], menu[j] = menu[j], menu[idx]
    cset("menu", menu)
    return await scr(cid, mid, scr_menu_item(i))


async def tx_route(cid, mid, p):
    c, k = p[1], p[2]
    if k not in DEFAULTS["texts"]:
        return await scr(cid, mid, scr_texts())
    if c == "o":
        return await show(cid, mid, f"<b>{esc(k)}</b>\n<blockquote>{esc(T(k))}</blockquote>",
                          [[b("✏️ Edit", f"tx:ed:{k}", "primary"), b("♻️ Reset", f"tx:rs:{k}")], [b("⬅️ Back", "cc:txt")]])
    if c == "ed":
        setst("tx_edit", key=k)
        return await show(cid, mid, "Naya text likho.", [CANCEL])
    if c == "rs":
        tx = cget("texts")
        tx.pop(k, None)
        cset("texts", tx)
        return await scr(cid, mid, scr_texts())


# ============================================================ main loops
async def poll():
    off = 0
    while True:
        try:
            r = await api("getUpdates", offset=off, timeout=25, allowed_updates=["message", "callback_query"])
            for u in r:
                off = u["update_id"] + 1
                try:
                    if "message" in u:
                        await on_message(u["message"])
                    elif "callback_query" in u:
                        await on_callback(u["callback_query"])
                except Exception as e:
                    log(f"update error {type(e).__name__}: {e}")
        except Exception as e:
            log(f"poll error {type(e).__name__}")
            await asyncio.sleep(5)


async def main():
    global ME
    if len(sys.argv) > 1 and sys.argv[1] == "session":
        async with TelegramClient(StringSession(), API_ID, API_HASH) as c:
            print("\nSESSION_STRING =\n" + c.session.save())
        return
    for k, v in {"API_ID": API_ID, "API_HASH": API_HASH, "CONTROL_BOT_TOKEN": BOT_TOKEN, "OWNER_ID": OWNER_ID, "SESSION_STRING": SESSION}.items():
        if not v:
            raise SystemExit(f"ENV missing: {k}")
    if SESSION in [x.strip() for x in os.getenv("FORBIDDEN_SESSIONS", "").split(",") if x.strip()]:
        raise SystemExit("Ye session MST ka hai. Naye userbot ke liye alag session banao.")
    await client.connect()
    if not await client.is_user_authorized():
        raise SystemExit("Session valid nahi. 'python tg_ai_control.py session' se naya banao.")
    ME = await client.get_me()
    await client.get_dialogs()
    register_handlers()
    await api("deleteWebhook")
    for jid, status in db.execute("SELECT id,status FROM jobs WHERE kind='bc' AND status IN ('running','paused')").fetchall():
        row = json.loads(db.execute("SELECT data FROM jobs WHERE id=?", (jid,)).fetchone()[0])
        row["status"] = "interrupted"
        savejob(jid, row)
        await show(OWNER_ID, None, "⚠️ Restart ke baad broadcast ruka hua hai.\n" + bc_text(jid, row, "interrupted"), bc_kb(jid, "interrupted"))
    log(f"started as {ME.first_name}")
    await asyncio.gather(poll(), scheduler(), janitor(), client.run_until_disconnected())


if __name__ == "__main__":
    asyncio.run(main())