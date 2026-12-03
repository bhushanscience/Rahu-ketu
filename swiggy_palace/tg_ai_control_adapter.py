"""TG AI Control panel adapter.

Uses Doremon's already-running Bot API app, admin checks, PostgreSQL pool,
and mst_userbot's shared Telethon pool. Never starts its own poller/client/session.
"""
import asyncio
import json
import random
import io
import os
import time
from datetime import timedelta
from zoneinfo import ZoneInfo
from telegram import InlineKeyboardButton as B, InlineKeyboardMarkup as K

TZ = ZoneInfo("Asia/Kolkata")
class PendingStore(dict):
    def __setitem__(self, key, value):
        if isinstance(value, dict): value.setdefault("_created", time.monotonic())
        super().__setitem__(key, value)

    def setdefault(self, key, default=None):
        if key not in self: self[key] = {} if default is None else default
        return self[key]

    def touch(self, key):
        value = self.get(key)
        if isinstance(value, dict):
            value["_created"] = time.monotonic()

PENDING = PendingStore()
DEFAULTS = {
    "paused": False, "feat_broadcast": True, "feat_autoreply": True,
    "feat_schedule": True, "feat_ai": True, "gap_min": 5, "gap_max": 10,
    "daily_limit": 200, "protected": ["mstfoodagent", "Doramoon_swagbot"],
    "blacklist": [], "quiet_start": "22:00", "quiet_end": "07:00", "reply_delay": 2, "reply_hour_limit": 8, "takeover_min": 30, "loop_limit": 5, "retention_days": 30, "state_ttl_min": 30, "brain": "both_equal", "gemini_model": os.environ.get("GEMINI_MODEL", ""), "groq_model": os.environ.get("GROQ_MODEL", ""), "typing": True,
}

def btn(text, data):
    return B(text, callback_data="d:p:tgai:" + data)

async def init(db):
    await db.execute("ALTER TABLE dm_zoner_auto_replies ADD COLUMN IF NOT EXISTS target_username TEXT NOT NULL DEFAULT ''")
    await db.execute("ALTER TABLE dm_telegram_schedules ADD COLUMN IF NOT EXISTS target_username TEXT NOT NULL DEFAULT ''")
    await db.execute("""
      CREATE TABLE IF NOT EXISTS dm_tgai_config(
        key TEXT PRIMARY KEY, value JSONB NOT NULL, updated_by BIGINT,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT now());
      CREATE TABLE IF NOT EXISTS dm_tgai_logs(
        id BIGSERIAL PRIMARY KEY, admin_id BIGINT, action TEXT NOT NULL,
        details TEXT NOT NULL DEFAULT '', created_at TIMESTAMPTZ NOT NULL DEFAULT now());
      CREATE TABLE IF NOT EXISTS dm_tgai_broadcasts(
        id BIGSERIAL PRIMARY KEY, admin_id BIGINT NOT NULL, message TEXT NOT NULL,
        targets JSONB NOT NULL, status TEXT NOT NULL DEFAULT 'pending',
        sent_count INT NOT NULL DEFAULT 0, failed_count INT NOT NULL DEFAULT 0,
        created_at TIMESTAMPTZ NOT NULL DEFAULT now(), finished_at TIMESTAMPTZ);
      CREATE TABLE IF NOT EXISTS dm_tgai_broadcast_items(
        id BIGSERIAL PRIMARY KEY, broadcast_id BIGINT NOT NULL REFERENCES dm_tgai_broadcasts(id) ON DELETE CASCADE,
        peer_id BIGINT NOT NULL, target_name TEXT NOT NULL, target_username TEXT NOT NULL DEFAULT '', message_id BIGINT,
        status TEXT NOT NULL DEFAULT 'pending', error TEXT, sent_at TIMESTAMPTZ, UNIQUE(broadcast_id,peer_id));
      ALTER TABLE dm_tgai_broadcast_items ADD COLUMN IF NOT EXISTS target_username TEXT NOT NULL DEFAULT '';
      CREATE TABLE IF NOT EXISTS dm_tgai_texts(
        key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_by BIGINT, updated_at TIMESTAMPTZ NOT NULL DEFAULT now());
      CREATE TABLE IF NOT EXISTS dm_tgai_backups(
        id BIGSERIAL PRIMARY KEY, admin_id BIGINT NOT NULL, payload JSONB NOT NULL,
        created_at TIMESTAMPTZ NOT NULL DEFAULT now());
      CREATE TABLE IF NOT EXISTS dm_tgai_config_history(
        id BIGSERIAL PRIMARY KEY, key TEXT NOT NULL, old_value JSONB, new_value JSONB NOT NULL,
        updated_by BIGINT, created_at TIMESTAMPTZ NOT NULL DEFAULT now());
      ALTER TABLE dm_zoner_auto_replies ADD COLUMN IF NOT EXISTS last_reply_at TIMESTAMPTZ;
      ALTER TABLE dm_zoner_auto_replies ADD COLUMN IF NOT EXISTS takeover_until TIMESTAMPTZ;
      ALTER TABLE dm_zoner_auto_replies ADD COLUMN IF NOT EXISTS last_bot_message_id BIGINT NOT NULL DEFAULT 0;
      CREATE TABLE IF NOT EXISTS dm_zoner_reply_log(peer_id BIGINT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now());
      CREATE INDEX IF NOT EXISTS dm_zoner_reply_log_peer_time_idx ON dm_zoner_reply_log(peer_id,created_at);
    """)
    # Interrupted jobs are recovered as paused. A send interrupted between Telegram
    # acceptance and DB acknowledgement is marked uncertain, never blindly retried.
    await db.execute("UPDATE dm_tgai_broadcast_items SET status='uncertain',error='Restart during send; review before retry' WHERE status='sending'")
    await db.execute("UPDATE dm_tgai_broadcasts SET status='paused',finished_at=NULL WHERE status='running'")
    for key, value in DEFAULTS.items():
        await db.execute("INSERT INTO dm_tgai_config(key,value) VALUES($1,$2::jsonb) ON CONFLICT(key) DO NOTHING",
                         key, json.dumps(value))
    os.environ["AI_PROVIDER_STRATEGY"] = str(await get(db, "brain"))
    gemini_model = str(await get(db, "gemini_model") or "").strip()
    groq_model = str(await get(db, "groq_model") or "").strip()
    if gemini_model: os.environ["GEMINI_MODEL"] = gemini_model
    if groq_model: os.environ["GROQ_MODEL"] = groq_model

async def get(db, key):
    v = await db.fetchval("SELECT value FROM dm_tgai_config WHERE key=$1", key)
    if v is None:
        return DEFAULTS[key]
    return json.loads(v) if isinstance(v, str) else v

async def put(db, key, value, aid):
    old_value=await db.fetchval("SELECT value FROM dm_tgai_config WHERE key=$1",key)
    old_json=json.dumps(old_value) if old_value is not None and not isinstance(old_value,str) else old_value
    await db.execute("INSERT INTO dm_tgai_config_history(key,old_value,new_value,updated_by) VALUES($1,$2::jsonb,$3::jsonb,$4)",key,old_json,json.dumps(value),aid)
    await db.execute("""INSERT INTO dm_tgai_config(key,value,updated_by,updated_at)
      VALUES($1,$2::jsonb,$3,now()) ON CONFLICT(key) DO UPDATE SET
      value=EXCLUDED.value,updated_by=EXCLUDED.updated_by,updated_at=now()""",
      key, json.dumps(value), aid)
    await log(db, aid, "setting", f"{key}={value!r}")
    if key == "brain": os.environ["AI_PROVIDER_STRATEGY"] = str(value)
    elif key == "gemini_model" and str(value).strip(): os.environ["GEMINI_MODEL"] = str(value)
    elif key == "groq_model" and str(value).strip(): os.environ["GROQ_MODEL"] = str(value)

async def log(db, aid, action, details=""):
    await db.execute("INSERT INTO dm_tgai_logs(admin_id,action,details) VALUES($1,$2,$3)",
                     aid, action[:80], str(details)[:1000])

async def is_paused(db):
    return bool(await get(db, "paused"))

async def blocked(db, peer_id, name="", username=""):
    deny = {str(x).lower().lstrip("@") for x in (await get(db,"protected")) + (await get(db,"blacklist"))}
    return (str(peer_id) in deny or str(name).lower().lstrip("@") in deny
            or str(username).lower().lstrip("@") in deny)

def home_kb(paused):
    return K([
      [btn("📢 Broadcast","broadcast"),btn("🤖 Auto-Reply","autoreply")],
      [btn("💬 Chats & Lists","chats"),btn("⏰ Scheduled","schedules")],
      [btn("📦 Orders","orders"),btn("🔧 MST Workflow","workflow")],
      [btn("🧠 AI Command","ai"),btn("📊 Status & Logs","status")],
      [btn("⚙️ Settings","settings"),btn("🎛 Control Center","control")],
      [btn("❓ Help","help"),btn("🧾 Backup","backup")],
      [btn("▶️ Resume all" if paused else "⏸ Pause all","pause")],
      [B("⬅️ Main Admin Panel",callback_data="p:back")]
    ])

async def home(q, db):
    paused=await is_paused(db)
    return await q.message.reply_text(
      "🎛 TG AI CONTROL\n━━━━━━━━━━━━━━━━\n"
      f"Status: {'🔴 PAUSED' if paused else '🟢 ACTIVE'}\n"
      "Existing Doremon bot token · shared MST session · PostgreSQL",
      reply_markup=home_kb(paused))

async def dialogs(mst):
    # Broad paginated scan; the MST cache now guarantees requested coverage.
    d=await mst.central_snapshot(limit=5000)
    return d if isinstance(d,dict) else {}

async def run_broadcast(q,db,mst,aid,bid):
    row=await db.fetchrow("SELECT * FROM dm_tgai_broadcasts WHERE id=$1",bid)
    if not row: return await q.message.reply_text("Broadcast record missing.")
    await db.execute("UPDATE dm_tgai_broadcasts SET status='running',finished_at=NULL WHERE id=$1",bid)
    lo=max(3,min(30,int(await get(db,"gap_min")))); hi=max(lo,min(60,int(await get(db,"gap_max"))))
    items=await db.fetch("SELECT * FROM dm_tgai_broadcast_items WHERE broadcast_id=$1 AND status='pending' ORDER BY id",bid)
    for item in items:
        state=await db.fetchval("SELECT status FROM dm_tgai_broadcasts WHERE id=$1",bid)
        if state!='running' or await is_paused(db): break
        try:
            if await blocked(db,item["peer_id"],item["target_name"],item.get("target_username","")):
                raise PermissionError("protected/blacklisted")
            await db.execute("UPDATE dm_tgai_broadcast_items SET status='sending',error=NULL WHERE broadcast_id=$1 AND peer_id=$2",bid,item["peer_id"])
            mid=await mst.send_dialog_message(item["peer_id"],row["message"].replace("{name}",item["target_name"]))
            await db.execute("UPDATE dm_tgai_broadcast_items SET status='sent',message_id=$3,sent_at=now() WHERE broadcast_id=$1 AND peer_id=$2",bid,item["peer_id"],int(mid))
        except Exception as exc:
            # A network timeout can happen after Telegram accepted the send.
            # Permission blocks are definite failures; ambiguous network errors are not retried.
            status = "failed" if isinstance(exc, PermissionError) else "uncertain"
            await db.execute("UPDATE dm_tgai_broadcast_items SET status=$3,error=$4 WHERE broadcast_id=$1 AND peer_id=$2",bid,item["peer_id"],status,str(exc)[:300])
        counts=await db.fetchrow("SELECT COUNT(*) FILTER(WHERE status='sent') sent,COUNT(*) FILTER(WHERE status='failed') failed FROM dm_tgai_broadcast_items WHERE broadcast_id=$1",bid)
        await db.execute("UPDATE dm_tgai_broadcasts SET sent_count=$2,failed_count=$3 WHERE id=$1",bid,int(counts["sent"]),int(counts["failed"]))
        await asyncio.sleep(random.uniform(lo,hi))
    state=await db.fetchval("SELECT status FROM dm_tgai_broadcasts WHERE id=$1",bid)
    pending=await db.fetchval("SELECT COUNT(*) FROM dm_tgai_broadcast_items WHERE broadcast_id=$1 AND status='pending'",bid)
    uncertain=await db.fetchval("SELECT COUNT(*) FROM dm_tgai_broadcast_items WHERE broadcast_id=$1 AND status='uncertain'",bid)
    if state=='running':
        # Uncertain sends require review and keep the job paused; never report a
        # partially acknowledged broadcast as fully completed.
        state='paused' if pending or uncertain else 'done'
        await db.execute("UPDATE dm_tgai_broadcasts SET status=$2,finished_at=CASE WHEN $2='done' THEN now() ELSE NULL END WHERE id=$1",bid,state)
    counts=await db.fetchrow("SELECT sent_count,failed_count FROM dm_tgai_broadcasts WHERE id=$1",bid)
    kb=K([[btn("▶️ Resume",f"bc_resume:{bid}") if state=='paused' else btn("📊 Status","status"),btn("⏸ Pause",f"bc_pause:{bid}")],
          [btn("⏹ Stop",f"bc_stop:{bid}"),btn("↩️ Undo sent",f"bc_undo:{bid}")],[btn("⬅️ Back","home")]])
    return await q.message.reply_text(f"Broadcast #{bid}: {state} | sent {counts['sent_count']} | failed {counts['failed_count']} | pending {pending}",reply_markup=kb)
async def broadcast_picker(q,mst,aid,category="users",page=0):
    data=await dialogs(mst); items=data.get(category,[])
    page=max(0,min(int(page),max(0,(len(items)-1)//8)))
    PENDING.touch(aid)
    selected=PENDING.setdefault(aid,{"step":"bc_pick","selected":[]})["selected"]
    selected_ids={int(x["id"]) for x in selected}
    start=page*8; shown=items[start:start+8]
    kb=[]
    for item in shown:
        pid=int(item["id"]); mark="☑️" if pid in selected_ids else "⬜"
        kb.append([btn(mark+" "+str(item.get("name","?"))[:20],f"bc_toggle:{pid}:{category}:{page}")])
    cats=[("users","Users"),("groups","Groups"),("channels","Channels"),("bots","Bots")]
    kb.append([btn(label, "bc_cat:"+key) for key,label in cats])
    kb.append([btn("☑️ Select page","bc_all:"+category+":"+str(page)),btn("🚫 None","bc_none")])
    nav=[]
    if page>0: nav.append(btn("⬅️ Prev",f"bc_page:{category}:{page-1}"))
    if start+8<len(items): nav.append(btn("Next ➡️",f"bc_page:{category}:{page+1}"))
    if nav: kb.append(nav)
    kb.append([btn("✍️ Enter manually","bc_manual"),btn("Continue ("+str(len(selected))+")","bc_done")])
    kb.append([btn("⬅️ Back","home")])
    return await q.message.reply_text(f"📢 Pick targets · {category} · page {page+1}/{max(1,(len(items)+7)//8)} · selected {len(selected)}/20",reply_markup=K(kb))

async def callback(q, ctx, p, db, mst, admin_pending):
    aid=q.from_user.id
    act=p[0] if p else "home"
    if act in ("home","back"):
        PENDING.pop(aid,None); admin_pending.pop(aid,None)
        return await home(q,db)
    if act=="pause":
        await put(db,"paused",not await is_paused(db),aid)
        return await home(q,db)
    if act=="help":
        body=await db.fetchval("SELECT value FROM dm_tgai_texts WHERE key=$1","help")
        body=body or "TG AI Control: Broadcast, Auto-Reply, Chats & Lists, Scheduled, Orders, MST Workflow, AI Command, Status & Logs, Settings, Control Center, Backup/Restore and Pause All. Sending actions require preview and confirmation."
        return await q.message.reply_text("❓ TG AI CONTROL HELP\n━━━━━━━━━━━━━━━━\n"+body,reply_markup=K([[btn("✏️ Edit Help","text_edit:help")],[btn("⬅️ Back","home")]]))
    if act=="backup":
        if len(p)>1 and p[1]=="restore":
            PENDING[aid]={"step":"restore_json"}; admin_pending[aid]=("tgai",)
            return await q.message.reply_text("Backup JSON text bhejo. Sirf TG AI Control settings/texts restore honge; orders, payments, sessions aur customer records touch nahi honge.")
        cfg=await db.fetch("SELECT key,value FROM dm_tgai_config ORDER BY key")
        texts=await db.fetch("SELECT key,value FROM dm_tgai_texts ORDER BY key")
        payload={"version":1,"config":{x["key"]:(json.loads(x["value"]) if isinstance(x["value"],str) else x["value"]) for x in cfg},"texts":{x["key"]:x["value"] for x in texts}}
        raw=json.dumps(payload,ensure_ascii=False,indent=2)
        await db.execute("INSERT INTO dm_tgai_backups(admin_id,payload) VALUES($1,$2::jsonb)",aid,raw)
        file=io.BytesIO(raw.encode("utf-8")); file.name="tg-ai-control-backup.json"
        return await q.message.reply_document(file,caption="TG AI Control settings backup.",reply_markup=K([[btn("♻️ Restore Backup","backup:restore")],[btn("⬅️ Back","home")]]))
    if act=="broadcast":
        if not await get(db,"feat_broadcast"): return await q.message.reply_text("Broadcast OFF hai.")
        PENDING[aid]={"step":"bc_pick","selected":[]}; admin_pending[aid]=("tgai",)
        return await broadcast_picker(q,mst,aid,"users",0)
    if act=="bc_cat":
        return await broadcast_picker(q,mst,aid,p[1],0)
    if act=="bc_page":
        return await broadcast_picker(q,mst,aid,p[1],int(p[2]))
    if act=="bc_toggle":
        st=PENDING.setdefault(aid,{"step":"bc_pick","selected":[]}); pid=int(p[1]); category=p[2]; page=int(p[3])
        data=await dialogs(mst); item=next((x for x in data.get(category,[]) if int(x["id"])==pid),None)
        if not item: return await q.message.reply_text("Chat list refresh karo; target ab available nahi hai.")
        selected=st.setdefault("selected",[]); existing=next((x for x in selected if int(x["id"])==pid),None)
        if existing: selected.remove(existing)
        elif len(selected)>=20: return await q.message.reply_text("Ek broadcast mein maximum 20 targets select kar sakte ho.")
        elif not await blocked(db,pid,item.get("name",""),item.get("username","")): selected.append({"id":pid,"name":item.get("name",""),"username":item.get("username") or "","kind":category})
        else: return await q.message.reply_text("Protected/blacklisted target select nahi ho sakta.")
        st["step"]="bc_pick"; admin_pending[aid]=("tgai",)
        return await broadcast_picker(q,mst,aid,category,page)
    if act=="bc_all":
        st=PENDING.setdefault(aid,{"step":"bc_pick","selected":[]}); category=p[1]; page=int(p[2]); data=await dialogs(mst)
        selected=st.setdefault("selected",[]); ids={int(x["id"]) for x in selected}
        for item in data.get(category,[])[page*8:page*8+8]:
            pid=int(item["id"])
            if pid not in ids and len(selected)<20 and not await blocked(db,pid,item.get("name",""),item.get("username","")):
                selected.append({"id":pid,"name":item.get("name",""),"username":item.get("username") or "","kind":category}); ids.add(pid)
        st["step"]="bc_pick"; admin_pending[aid]=("tgai",)
        return await broadcast_picker(q,mst,aid,category,page)
    if act=="bc_none":
        PENDING[aid]={"step":"bc_pick","selected":[]}; admin_pending[aid]=("tgai",)
        return await broadcast_picker(q,mst,aid,"users",0)
    if act=="bc_manual":
        PENDING[aid]={"step":"bc_targets"}; admin_pending[aid]=("tgai",)
        return await q.message.reply_text("Comma-separated exact chat names, @usernames ya IDs bhejo (maximum 20).")
    if act=="bc_done":
        st=PENDING.get(aid,{})
        if not st.get("selected"): return await q.message.reply_text("Kam se kam ek target select karo.")
        PENDING[aid]={"step":"bc_message","targets":st["selected"]}; admin_pending[aid]=("tgai",)
        return await q.message.reply_text("Broadcast message bhejo. {name} placeholder optional hai.")
    if act=="autoreply":
        rows=await db.fetch("SELECT peer_id,target_name,enabled FROM dm_zoner_auto_replies ORDER BY target_name LIMIT 30")
        kb=[[btn(("🟢 " if r["enabled"] else "🔴 ")+r["target_name"][:18],f"ar_toggle:{r['peer_id']}"),
             btn("⚙️",f"ar_edit:{r['peer_id']}"),btn("🗑",f"ar_del:{r['peer_id']}")] for r in rows]
        kb.insert(0,[btn("➕ Add private chat rule","ar_add")]); kb.append([btn("⬅️ Back","home")])
        text="🤖 AUTO-REPLY\nSirf explicitly selected private user/bot chats.\n"
        text+="\n".join(f"{'ON' if r['enabled'] else 'OFF'} · {r['target_name']}" for r in rows) or "No rules yet."
        return await q.message.reply_text(text,reply_markup=K(kb))
    if act=="ar_add":
        PENDING[aid]={"step":"ar_target"}; admin_pending[aid]=("tgai",)
        return await q.message.reply_text("Private user/bot chat ka exact name, username ya ID bhejo.")
    if act=="ar_edit":
        pid=int(p[1]); PENDING[aid]={"step":"ar_instruction_edit","peer_id":pid}; admin_pending[aid]=("tgai",)
        return await q.message.reply_text("Is private chat ke liye updated AI instruction bhejo (max 500 chars).")
    if act in ("ar_toggle","ar_del"):
        pid=int(p[1])
        if act=="ar_toggle":
            await db.execute("UPDATE dm_zoner_auto_replies SET enabled=NOT enabled,updated_at=now() WHERE peer_id=$1",pid)
        else:
            await db.execute("DELETE FROM dm_zoner_auto_replies WHERE peer_id=$1",pid)
        await log(db,aid,act,str(pid))
        return await q.message.reply_text("✅ Updated.",reply_markup=K([[btn("⬅️ Auto-Reply","autoreply")]]))
    if act=="chats":
        d=await dialogs(mst); lines=["💬 CHATS & LISTS"]
        for key,label in (("users","Private users"),("bots","Bots"),("groups","Groups"),("channels","Channels")):
            items=d.get(key,[]); lines.append(f"\n{label}: {len(items)}")
            lines.extend(f"• {x.get('name','?')} · {x.get('id')}" for x in items[:8])
        return await q.message.reply_text("\n".join(lines)[:3900],reply_markup=K([[btn("🛡 Lists","control"),btn("🔄 Refresh","chats")],[btn("⬅️ Back","home")]]))
    if act=="schedules":
        rows=await db.fetch("SELECT id,target_name,send_at,status FROM dm_telegram_schedules ORDER BY id DESC LIMIT 15")
        lines=["⏰ SCHEDULED"]
        for r in rows: lines.append(f"#{r['id']} · {r['target_name']} · {r['status']} · {r['send_at'].astimezone(TZ):%d-%b %H:%M}")
        kb=[[btn("➕ New schedule","sc_add")]]
        kb += [[btn(f"❌ Cancel #{r['id']}",f"sc_cancel:{r['id']}")] for r in rows if r["status"]=="pending"]
        kb.append([btn("⬅️ Back","home")])
        return await q.message.reply_text("\n".join(lines),reply_markup=K(kb))
    if act=="sc_add":
        if not await get(db,"feat_schedule"): return await q.message.reply_text("Schedule OFF hai.")
        PENDING[aid]={"step":"sc_target"}; admin_pending[aid]=("tgai",)
        return await q.message.reply_text("Exact target chat name/username/ID bhejo.")
    if act=="sc_cancel":
        sid=int(p[1]); await db.execute("UPDATE dm_telegram_schedules SET status='cancelled' WHERE id=$1 AND status='pending'",sid)
        await log(db,aid,"schedule_cancel",str(sid))
        return await q.message.reply_text("Schedule cancelled.",reply_markup=K([[btn("⬅️ Schedules","schedules")]]))
    if act=="orders":
        rows=await db.fetch("""SELECT id,user_id,status,price,charge,created_at
          FROM dm_orders ORDER BY id DESC LIMIT 15""")
        lines=["📦 RECENT DOREMON ORDERS","━━━━━━━━━━━━━━━━"]
        if not rows:
            lines.append("Abhi koi order nahi hai.")
        else:
            for r in rows:
                lines.append(
                    f"#{r['id']} · {r['status']} · User {r['user_id']} · "
                    f"Swiggy ₹{r['price'] if r['price'] is not None else '-'} · "
                    f"Charge ₹{r['charge'] or 0:g} · {r['created_at'].astimezone(TZ):%d-%b %H:%M}"
                )
        kb=[[B("Open order #"+str(r["id"]),callback_data="p:open:"+str(r["id"]))] for r in rows]
        kb.append([btn("🔄 Refresh","orders"),btn("⬅️ Back","home")])
        return await q.message.reply_text("\n".join(lines)[:3900],reply_markup=K(kb))
    if act=="workflow":
        rows=await db.fetch("""SELECT t.order_id,t.status,t.attempts,t.last_error,t.updated_at,
          o.user_id,o.status AS order_status
          FROM dm_mst_tasks t LEFT JOIN dm_orders o ON o.id=t.order_id
          ORDER BY t.updated_at DESC LIMIT 15""")
        counts=await db.fetch("SELECT status,COUNT(*) AS n FROM dm_mst_tasks GROUP BY status")
        summary={r["status"]:int(r["n"]) for r in counts}
        lines=[
            "🔧 MST WORKFLOW",
            "━━━━━━━━━━━━━━━━",
            f"Queued: {summary.get('queued',0)} · Running: {summary.get('running',0)}",
            f"Waiting payment: {summary.get('waiting_payment',0)} · Completed: {summary.get('completed',0)}",
            f"Failed: {summary.get('failed',0)}",
            ""
        ]
        if not rows:
            lines.append("Abhi koi MST task record nahi hai.")
        else:
            for r in rows:
                lines.append(
                    f"#{r['order_id']} · {r['status']} · attempts {r['attempts']} · "
                    f"order {r['order_status'] or 'missing'}"
                )
                if r["last_error"]:
                    lines.append("  Error: "+str(r["last_error"])[:180])
        kb=[[B("Open MST task #"+str(r["order_id"]),callback_data="p:mstopen:"+str(r["order_id"]))] for r in rows]
        kb += [[btn("🔄 Refresh","workflow"),btn("📦 Orders","orders")],[B("MST Manager",callback_data="p:mst")],[btn("⬅️ Back","home")]]
        return await q.message.reply_text("\n".join(lines)[:3900],reply_markup=K(kb))
    if act=="ai":
        if not await get(db,"feat_ai"): return await q.message.reply_text("AI Command OFF hai.")
        admin_pending[aid]=("mst_ai",)
        return await q.message.reply_text("🧠 ZoNer AI Command ready. Natural language mein command bhejo; existing confirmation rules apply hongi.")
    if act=="status":
        try:
            st=await mst.userbot_status()
        except Exception as exc:
            st={"configured_sessions":0,"idle_sessions":0,"active_orders":0,"error":str(exc)[:180]}
        logs=await db.fetch("SELECT action,details,created_at FROM dm_tgai_logs ORDER BY id DESC LIMIT 8")
        recovery=await db.fetchrow("SELECT COUNT(DISTINCT b.id) FILTER(WHERE b.status='paused') AS paused FROM dm_tgai_broadcasts b")
        uncertain=await db.fetchval("SELECT COUNT(*) FROM dm_tgai_broadcast_items WHERE status='uncertain'")
        lines=["📊 STATUS",f"Paused: {await is_paused(db)}",f"Broadcast recovery: paused jobs {int(recovery['paused'] or 0)} · uncertain targets {int(uncertain or 0)}",
               f"AI providers: Gemini {'ON' if os.environ.get('GEMINI_API_KEY') else 'OFF'} · Groq {'ON' if os.environ.get('GROQ_API_KEY') else 'OFF'}",
               f"AI brain: {await get(db,'brain')} · Gemini model: {os.environ.get('GEMINI_MODEL','default')} · Groq model: {os.environ.get('GROQ_MODEL','default')}",
               f"MST sessions: {st.get('configured_sessions',0)}",
               f"Idle sessions: {st.get('idle_sessions',0)} · Active orders: {st.get('active_orders',0)}"]
        if st.get("error"):
            lines.append("MST status error: "+st["error"])
        jobs=await db.fetch("SELECT id,status,sent_count,failed_count FROM dm_tgai_broadcasts WHERE status IN ('paused','running') ORDER BY id DESC LIMIT 5")
        if jobs:
            lines.append("Recoverable broadcasts:")
            lines += [f"• #{j['id']} · {j['status']} · sent {j['sent_count']} · failed {j['failed_count']}" for j in jobs]
        lines.append("Recent logs:")
        lines += [f"• {r['created_at'].astimezone(TZ):%H:%M} {r['action']} {r['details'][:80]}" for r in logs]
        kb=[[btn(f"▶️ Resume #{j['id']}",f"bc_resume:{j['id']}")] for j in jobs if j["status"]=="paused"]
        kb += [[btn("🔄 Refresh","status"),btn("⬅️ Back","home")]]
        return await q.message.reply_text("\n".join(lines),reply_markup=K(kb))
    if act=="settings":
        keys=("feat_broadcast","feat_autoreply","feat_schedule","feat_ai","typing","gap_min","gap_max","daily_limit","quiet_start","quiet_end","reply_delay","reply_hour_limit","takeover_min","loop_limit","retention_days","state_ttl_min","brain","gemini_model","groq_model")
        vals={k:await get(db,k) for k in keys}
        kb=[[btn(("🟢 " if vals[k] else "🔴 ")+k,"toggle:"+k)] for k in ("feat_broadcast","feat_autoreply","feat_schedule","feat_ai","typing")]
        kb += [[btn("✏️ "+k+": "+str(vals[k]),"setval:"+k)] for k in keys if k not in ("feat_broadcast","feat_autoreply","feat_schedule","feat_ai","typing")]
        kb.append([btn("⬅️ Back","home")])
        return await q.message.reply_text("⚙️ SETTINGS\n"+"\n".join(k+": "+str(v) for k,v in vals.items()),reply_markup=K(kb))
    if act=="setval":
        key=p[1]
        allowed=("gap_min","gap_max","daily_limit","quiet_start","quiet_end","reply_delay","reply_hour_limit","takeover_min","loop_limit","retention_days","state_ttl_min","brain","gemini_model","groq_model")
        if key not in allowed: return
        PENDING[aid]={"step":"setting_value","key":key}; admin_pending[aid]=("tgai",)
        return await q.message.reply_text(key+" ka naya value bhejo.")
    if act=="toggle":
        key=p[1]
        if key not in ("feat_broadcast","feat_autoreply","feat_schedule","feat_ai","typing"): return
        await put(db,key,not bool(await get(db,key)),aid)
        return await callback(q,ctx,["settings"],db,mst,admin_pending)
    if act=="text_edit":
        key=p[1]
        if key not in ("help","welcome","broadcast_footer"): return
        PENDING[aid]={"step":"text_edit","key":key}; admin_pending[aid]=("tgai",)
        return await q.message.reply_text("Naya "+key+" text bhejo (max 3000 chars).")
    if act=="control":
        prot=await get(db,"protected"); bl=await get(db,"blacklist")
        rows=await db.fetch("SELECT key,label,enabled,row_no,position FROM dm_menu_items ORDER BY row_no,position")
        kb=[[btn(("🟢 " if r["enabled"] else "⚫ ")+r["label"][:16],"menu_toggle:"+r["key"]),btn("✏️ Emoji/label","menu_rename:"+r["key"]),btn("↑","menu_up:"+r["key"]),btn("↓","menu_down:"+r["key"])] for r in rows]
        kb += [[btn("➕ Protected","list_protected"),btn("➕ Blacklist","list_blacklist")],[btn("➖ Remove list entry","list_remove")],[btn("↩️ Roll back last setting","rollback")],[btn("✏️ Help","text_edit:help"),btn("✏️ Welcome","text_edit:welcome")],[btn("✏️ Broadcast footer","text_edit:broadcast_footer")],[btn("⬅️ Back","home")]]
        return await q.message.reply_text("🎛 CONTROL CENTER\nProtected: "+(", ".join(map(str,prot)) or "-")+"\nBlacklist: "+(", ".join(map(str,bl)) or "-"),reply_markup=K(kb))
    if act in ("menu_toggle","menu_rename","menu_up","menu_down"):
        key=p[1]
        if key=="admin": return await q.message.reply_text("Admin Panel hide nahi ho sakta.")
        if act=="menu_toggle":
            await db.execute("UPDATE dm_menu_items SET enabled=NOT enabled WHERE key=$1",key); await log(db,aid,"menu_toggle",key)
            return await callback(q,ctx,["control"],db,mst,admin_pending)
        if act in ("menu_up","menu_down"):
            current=await db.fetchrow("SELECT row_no,position FROM dm_menu_items WHERE key=$1",key)
            if current:
                op="<" if act=="menu_up" else ">"
                order="DESC" if act=="menu_up" else "ASC"
                neighbor=await db.fetchrow("SELECT key,position FROM dm_menu_items WHERE row_no=$1 AND position "+op+" $2 ORDER BY position "+order+" LIMIT 1",current["row_no"],current["position"])
                if neighbor:
                    await db.execute("UPDATE dm_menu_items SET position=$2 WHERE key=$1",key,neighbor["position"])
                    await db.execute("UPDATE dm_menu_items SET position=$2 WHERE key=$1",neighbor["key"],current["position"])
            await log(db,aid,"menu_reorder",key+":"+act)
            return await callback(q,ctx,["control"],db,mst,admin_pending)
        PENDING[aid]={"step":"menu_rename","key":key}; admin_pending[aid]=("tgai",)
        return await q.message.reply_text("New menu label (1–40 chars) bhejo.")
    if act=="rollback":
        row=await db.fetchrow("SELECT key,old_value FROM dm_tgai_config_history ORDER BY id DESC LIMIT 1")
        if not row: return await q.message.reply_text("Rollback history empty.")
        value=row["old_value"]
        if isinstance(value,str):
            try: value=json.loads(value)
            except Exception: pass
        if value is None: value=DEFAULTS.get(row["key"])
        await put(db,row["key"],value,aid)
        await log(db,aid,"rollback",row["key"])
        return await q.message.reply_text("Last setting rolled back: "+row["key"],reply_markup=K([[btn("⬅️ Control Center","control")]]))
    if act=="list_remove":
        PENDING[aid]={"step":"list_remove"}; admin_pending[aid]=("tgai",)
        return await q.message.reply_text("Protected/Blacklist se exact username ya ID remove karne ke liye bhejo.")
    if act in ("list_protected","list_blacklist"):
        PENDING[aid]={"step":"list_add","key":"protected" if act.endswith("protected") else "blacklist"}
        admin_pending[aid]=("tgai",)
        return await q.message.reply_text("Username ya numeric ID bhejo.")
    if act=="bc_send":
        st=PENDING.get(aid,{})
        if st.get("step")!="bc_confirm": return await q.message.reply_text("Preview expire. Dobara start karo.")
        if await is_paused(db): return await q.message.reply_text("Global pause enabled.")
        targets=st["targets"]; msg=st["message"]
        today_sent=await db.fetchval("SELECT COALESCE(SUM(sent_count),0) FROM dm_tgai_broadcasts WHERE (created_at AT TIME ZONE 'Asia/Kolkata')::date=(now() AT TIME ZONE 'Asia/Kolkata')::date")
        if int(today_sent or 0)+len(targets)>int(await get(db,"daily_limit")): return await q.message.reply_text("Daily broadcast limit reached.")
        bid=await db.fetchval("INSERT INTO dm_tgai_broadcasts(admin_id,message,targets,status) VALUES($1,$2,$3::jsonb,'running') RETURNING id",aid,msg,json.dumps(targets))
        for x in targets:
            await db.execute("INSERT INTO dm_tgai_broadcast_items(broadcast_id,peer_id,target_name,target_username) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING",bid,x["id"],x["name"],x.get("username",""))
        PENDING.pop(aid,None); admin_pending.pop(aid,None)
        return await run_broadcast(q,db,mst,aid,bid)
    if act in ("bc_pause","bc_resume","bc_stop","bc_undo","bc_undo_confirm"):
        bid=int(p[1])
        if act=="bc_undo":
            count=await db.fetchval("SELECT COUNT(*) FROM dm_tgai_broadcast_items WHERE broadcast_id=$1 AND status='sent' AND message_id IS NOT NULL",bid)
            return await q.message.reply_text(
                f"Broadcast #{bid}: {int(count or 0)} sent messages can be deleted. Continue?",
                reply_markup=K([[btn("⚠️ Confirm deletion",f"bc_undo_confirm:{bid}")],[btn("Cancel","status")]]))
        if act=="bc_pause":
            await db.execute("UPDATE dm_tgai_broadcasts SET status='paused' WHERE id=$1 AND status='running'",bid)
            return await q.message.reply_text("Broadcast paused.")
        if act=="bc_stop":
            await db.execute("UPDATE dm_tgai_broadcasts SET status='stopped',finished_at=now() WHERE id=$1 AND status IN ('running','paused')",bid)
            return await q.message.reply_text("Broadcast stopped.")
        if act=="bc_resume":
            await db.execute("UPDATE dm_tgai_broadcast_items SET status='pending',error=NULL WHERE broadcast_id=$1 AND status='failed'",bid)
            await db.execute("UPDATE dm_tgai_broadcasts SET status='running',finished_at=NULL WHERE id=$1 AND status='paused'",bid)
            return await run_broadcast(q,db,mst,aid,bid)
        rows=await db.fetch("SELECT peer_id,message_id FROM dm_tgai_broadcast_items WHERE broadcast_id=$1 AND status='sent' AND message_id IS NOT NULL",bid)
        deleted=0
        for row in rows:
            try:
                deleted+=await mst.delete_dialog_message_ids(row["peer_id"],[row["message_id"]])
                await db.execute("UPDATE dm_tgai_broadcast_items SET status='undone' WHERE broadcast_id=$1 AND peer_id=$2",bid,row["peer_id"])
            except Exception as exc: await log(db,aid,"broadcast_undo_error",str(exc)[:200])
        await log(db,aid,"broadcast_undo",str(bid)+": "+str(deleted))
        return await q.message.reply_text("Undo: "+str(deleted)+" sent messages deleted.")
    return await q.message.reply_text("Unknown TG AI Control action.",reply_markup=K([[btn("⬅️ Back","home")]]))

async def input_text(update, text, db, mst, admin_pending):
    aid=update.effective_user.id; st=PENDING.get(aid,{})
    step=st.get("step"); t=(text or "").strip()
    if step and time.monotonic()-float(st.get("_created",time.monotonic())) > max(1,int(await get(db,"state_ttl_min")))*60:
        PENDING.pop(aid,None); admin_pending.pop(aid,None)
        return await update.message.reply_text("TG AI Control input expired. Panel se dobara shuru karo.")
    if step:
        admin_pending[aid]=("tgai",)
    if t.lower() in ("cancel","/cancel"):
        PENDING.pop(aid,None); admin_pending.pop(aid,None)
        return await update.message.reply_text("Cancelled.")
    if step in ("bc_targets","ar_target","sc_target"):
        names=[x.strip() for x in t.split(",") if x.strip()] if step=="bc_targets" else [t]
        d=await dialogs(mst); pool=[]
        for k in ("users","bots","groups","channels"): pool.extend(d.get(k,[]))
        found=[]
        for name in names:
            matches=[x for x in pool if str(x.get("id"))==name or str(x.get("name","")).lower()==name.lower()
                     or (x.get("username") and "@"+str(x["username"]).lower()==name.lower())]
            if len(matches)!=1: return await update.message.reply_text(f"{name}: exact unique match nahi mila.")
            x=matches[0]
            if await blocked(db,x.get("id"),x.get("name",""),x.get("username","")): return await update.message.reply_text("Protected/blacklisted target.")
            found.append({"id":int(x["id"]),"name":str(x.get("name","")),"username":str(x.get("username") or ""),"kind":next((k for k in ("users","bots","groups","channels") if x in d.get(k,[])),"users")})
        if step=="bc_targets":
            if not 1<=len(found)<=20: return await update.message.reply_text("1–20 exact targets select karo.")
            PENDING[aid]={"step":"bc_message","targets":found}
            return await update.message.reply_text("Broadcast message bhejo. {name} placeholder optional hai.")
        if step=="ar_target":
            if found[0]["kind"] not in ("users","bots"): return await update.message.reply_text("Auto-reply sirf private user/bot chats ke liye hai.")
            PENDING[aid]={"step":"ar_instruction","target":found[0]}
            return await update.message.reply_text("Auto-reply instruction bhejo.")
        PENDING[aid]={"step":"sc_message","target":found[0]}
        return await update.message.reply_text("Scheduled message text bhejo.")
    if step=="bc_message":
        footer=await db.fetchval("SELECT value FROM dm_tgai_texts WHERE key=$1","broadcast_footer")
        message=(t+"\n\n"+footer) if footer else t
        if not message or len(message)>3500: return await update.message.reply_text("Message plus footer 1–3500 characters.")
        PENDING[aid]={"step":"bc_confirm","targets":st["targets"],"message":message}
        names="\n".join("• "+x["name"] for x in st["targets"])
        admin_pending.pop(aid,None)
        return await update.message.reply_text(f"⚠️ PREVIEW ({len(st['targets'])} targets)\n{names}\n\n{message[:1000]}",
          reply_markup=K([[btn("✅ Confirm Send","bc_send"),btn("❌ Cancel","home")]]))
    if step=="ar_instruction_edit":
        await db.execute("UPDATE dm_zoner_auto_replies SET instruction=$2,updated_at=now() WHERE peer_id=$1",st["peer_id"],t[:500])
        PENDING.pop(aid,None); admin_pending.pop(aid,None); await log(db,aid,"autoreply_instruction",str(st["peer_id"]))
        return await update.message.reply_text("Auto-reply instruction updated.",reply_markup=K([[btn("⬅️ Auto-Reply","autoreply")]]))
    if step=="ar_instruction":
        x=st["target"]
        await db.execute("""INSERT INTO dm_zoner_auto_replies(peer_id,target_name,peer_type,style,instruction,enabled,last_message_id,enabled_by,target_username)
          VALUES($1,$2,$3,'natural Hinglish',$4,TRUE,0,$5,$6) ON CONFLICT(peer_id) DO UPDATE SET
          target_name=EXCLUDED.target_name,peer_type=EXCLUDED.peer_type,instruction=EXCLUDED.instruction,
          target_username=EXCLUDED.target_username,enabled=TRUE,updated_at=now()""",
          x["id"],x["name"],x["kind"],t[:500],aid,x.get("username",""))
        PENDING.pop(aid,None); admin_pending.pop(aid,None); await log(db,aid,"autoreply_add",x["name"])
        return await update.message.reply_text("✅ Auto-reply saved.",reply_markup=K([[btn("⬅️ Auto-Reply","autoreply")]]))
    if step=="sc_message":
        if not t or len(t)>3500: return await update.message.reply_text("Message 1–3500 characters.")
        PENDING[aid]={"step":"sc_delay","target":st["target"],"message":t}
        return await update.message.reply_text("Delay minutes (1–10080) bhejo.")
    if step=="sc_delay":
        if not t.isdigit() or not 1<=int(t)<=10080: return await update.message.reply_text("1–10080 minutes.")
        x=st["target"]
        await db.execute("INSERT INTO dm_telegram_schedules(peer_id,target_name,message,send_at,created_by,target_username) VALUES($1,$2,$3,now()+($4*interval '1 minute'),$5,$6)",
                         x["id"],x["name"],st["message"],int(t),aid,x.get("username",""))
        PENDING.pop(aid,None); admin_pending.pop(aid,None); await log(db,aid,"schedule_add",x["name"])
        return await update.message.reply_text("✅ Schedule saved.",reply_markup=K([[btn("⬅️ Schedules","schedules")]]))
    if step=="setting_value":
        key=st["key"]
        limits={"gap_min":(3,30),"gap_max":(3,60),"daily_limit":(1,5000),"reply_delay":(0,30),"reply_hour_limit":(1,60),"takeover_min":(0,1440),"loop_limit":(1,20),"retention_days":(1,365),"state_ttl_min":(1,1440)}
        if key in limits:
            lo,hi=limits[key]
            if not t.isdigit() or not lo<=int(t)<=hi: return await update.message.reply_text(f"{lo}–{hi} ke beech integer bhejo.")
            value=int(t)
        elif key in ("quiet_start","quiet_end"):
            import re
            if not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d",t): return await update.message.reply_text("HH:MM format bhejo, jaise 22:00.")
            value=t
        elif key=="brain":
            value=t.lower()
            if value not in ("both_equal","gemini_first","groq_first"): return await update.message.reply_text("both_equal, gemini_first ya groq_first bhejo.")
        elif key in ("gemini_model","groq_model"):
            if not 3<=len(t)<=100: return await update.message.reply_text("Model name 3–100 chars.")
            value=t
        else: return await update.message.reply_text("Unknown setting.")
        if key=="gap_min" and value>int(await get(db,"gap_max")): return await update.message.reply_text("Min gap max gap se bada nahi ho sakta.")
        if key=="gap_max" and value<int(await get(db,"gap_min")): return await update.message.reply_text("Max gap min gap se chhota nahi ho sakta.")
        await put(db,key,value,aid); PENDING.pop(aid,None); admin_pending.pop(aid,None)
        return await update.message.reply_text("✅ Setting saved.",reply_markup=K([[btn("⬅️ Settings","settings")]]))
    if step=="text_edit":
        if not 1<=len(t)<=3000: return await update.message.reply_text("Text 1–3000 characters.")
        await db.execute("INSERT INTO dm_tgai_texts(key,value,updated_by) VALUES($1,$2,$3) ON CONFLICT(key) DO UPDATE SET value=$2,updated_by=$3,updated_at=now()",st["key"],t,aid)
        PENDING.pop(aid,None); admin_pending.pop(aid,None); await log(db,aid,"text_edit",st["key"])
        return await update.message.reply_text("Text updated.",reply_markup=K([[btn("⬅️ Control Center","control")]]))
    if step=="menu_rename":
        if not 1<=len(t)<=40: return await update.message.reply_text("Label 1–40 chars.")
        if await db.fetchval("SELECT EXISTS(SELECT 1 FROM dm_menu_items WHERE label=$1 AND key<>$2)",t,st["key"]): return await update.message.reply_text("Label already exists.")
        await db.execute("UPDATE dm_menu_items SET label=$2 WHERE key=$1",st["key"],t)
        PENDING.pop(aid,None); admin_pending.pop(aid,None); await log(db,aid,"menu_rename",st["key"])
        return await update.message.reply_text("Menu label updated.",reply_markup=K([[btn("⬅️ Control Center","control")]]))
    if step=="restore_json":
        try:
            payload=json.loads(t)
            if not isinstance(payload,dict) or payload.get("version")!=1 or not isinstance(payload.get("config"),dict):
                raise ValueError("Invalid backup structure")
            if not isinstance(payload.get("texts",{}),dict): raise ValueError("Invalid backup texts")
            limits={"gap_min":(3,30),"gap_max":(3,60),"daily_limit":(1,5000),"reply_delay":(0,30),"reply_hour_limit":(1,60),"takeover_min":(0,1440),"loop_limit":(1,20),"retention_days":(1,365),"state_ttl_min":(1,1440)}
            validated={}
            for key,value in payload["config"].items():
                if key not in DEFAULTS: continue
                if key in ("paused","feat_broadcast","feat_autoreply","feat_schedule","feat_ai","typing"):
                    if not isinstance(value,bool): raise ValueError(f"{key} must be boolean")
                elif key in limits:
                    lo,hi=limits[key]
                    if isinstance(value,bool) or not isinstance(value,int) or not lo<=value<=hi: raise ValueError(f"{key} out of range")
                elif key in ("quiet_start","quiet_end"):
                    import re
                    if not isinstance(value,str) or not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d",value): raise ValueError(f"{key} must be HH:MM")
                elif key=="brain":
                    if value not in ("both_equal","gemini_first","groq_first"): raise ValueError("Invalid AI strategy")
                elif key in ("gemini_model","groq_model"):
                    if not isinstance(value,str) or len(value)>100: raise ValueError(f"Invalid {key}")
                elif key in ("protected","blacklist"):
                    if not isinstance(value,list) or len(value)>500 or any(not isinstance(x,(str,int)) or len(str(x))>100 for x in value): raise ValueError(f"Invalid {key} list")
                validated[key]=value
            if validated.get("gap_min",await get(db,"gap_min"))>validated.get("gap_max",await get(db,"gap_max")):
                raise ValueError("gap_min cannot exceed gap_max")
            valid_texts={}
            for key,value in payload.get("texts",{}).items():
                if key in ("help","welcome","broadcast_footer"):
                    if not isinstance(value,str) or len(value)>3000: raise ValueError(f"Invalid text: {key}")
                    valid_texts[key]=value
            async with db.transaction():
                for key,value in validated.items(): await put(db,key,value,aid)
                for key,value in valid_texts.items():
                    await db.execute("INSERT INTO dm_tgai_texts(key,value,updated_by) VALUES($1,$2,$3) ON CONFLICT(key) DO UPDATE SET value=$2,updated_by=$3,updated_at=now()",key,value,aid)
            PENDING.pop(aid,None); admin_pending.pop(aid,None); await log(db,aid,"restore","settings/texts")
            return await update.message.reply_text("Backup restored. Orders, payment records and sessions untouched.")
        except Exception as exc: return await update.message.reply_text("Invalid backup: "+str(exc)[:150])
    if step=="list_remove":
        needle=t.lstrip("@").casefold(); changed=False
        for key in ("protected","blacklist"):
            vals=await get(db,key); new=[v for v in vals if str(v).lstrip("@").casefold()!=needle]
            if len(vals)!=len(new): await put(db,key,new,aid); changed=True
        PENDING.pop(aid,None); admin_pending.pop(aid,None)
        return await update.message.reply_text("List entry removed." if changed else "Entry not found.")
    if step=="list_add":
        key=st["key"]; vals=await get(db,key); val=t.lstrip("@").strip()
        if not val or len(val)>100: return await update.message.reply_text("Valid username ya numeric ID bhejo.")
        if not any(str(v).casefold()==val.casefold() for v in vals):
            if len(vals)>=500: return await update.message.reply_text("List limit 500 entries.")
            vals.append(val); await put(db,key,vals,aid)
        PENDING.pop(aid,None); admin_pending.pop(aid,None)
        return await update.message.reply_text("✅ List updated.",reply_markup=K([[btn("⬅️ Control Center","control")]]))
    return await update.message.reply_text("TG AI Control input expired. Panel se dobara shuru karo.")
