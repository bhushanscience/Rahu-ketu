import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Optional
import asyncpg
from fastapi import APIRouter, Header, HTTPException, Request
from pydantic import BaseModel, Field, HttpUrl

router = APIRouter(prefix="/api/workflows", tags=["workflows"])
ADMIN_TOKEN = os.environ.get("ADMIN_API_TOKEN", "")
CUSTOMER_SECRET = os.environ.get("CUSTOMER_API_SECRET", "")
QR_EXPIRY = int(os.environ.get("QR_EXPIRY_MINUTES", "15"))
REMINDER_MIN = int(os.environ.get("DELIVERY_REMINDER_MINUTES", "45"))
AUTOCOMPLETE_MIN = int(os.environ.get("DELIVERY_AUTO_COMPLETE_MINUTES", "60"))

def admin(token: Optional[str]):
    if not ADMIN_TOKEN or token != ADMIN_TOKEN:
        raise HTTPException(401, "Admin authentication required")

def customer(secret: Optional[str]):
    if not CUSTOMER_SECRET or secret != CUSTOMER_SECRET:
        raise HTTPException(401, "Customer API access is internal-only; use the Telegram bot")

def pool(request: Request):
    return request.app.state.pool

async def audit(c, actor, role, action, kind, entity, payload=None):
    await c.execute("INSERT INTO app_audit_events(actor_id,actor_role,action,entity_type,entity_id,payload) VALUES($1,$2,$3,$4,$5,$6::jsonb)",
                    actor, role, action, kind, entity, __import__("json").dumps(payload or {}))

class QuoteIn(BaseModel):
    food_amount: Decimal = Field(ge=0)
    service_charge: Decimal = Field(default=Decimal("0"), ge=0)
    message: str = ""

class QuoteDecision(BaseModel):
    decision: str
    proposed_total: Optional[Decimal] = Field(default=None, ge=0)
    message: str = ""

class QRIn(BaseModel):
    kind: str
    amount: Decimal = Field(gt=0)
    template_id: Optional[int] = None
    custom_file_id: Optional[str] = None
    expiry_minutes: int = Field(default=QR_EXPIRY, ge=1, le=180)

class ProofIn(BaseModel):
    utr: Optional[str] = Field(default=None, min_length=6, max_length=80)
    screenshot_file_id: Optional[str] = None

class VerifyIn(BaseModel):
    approved: bool
    note: str = ""

class TrackIn(BaseModel):
    url: HttpUrl

class TicketIn(BaseModel):
    subject: str = Field(min_length=3, max_length=180)
    order_id: Optional[int] = None

class TicketUpdate(BaseModel):
    status: str
    escalate: bool = False

class ReviewIn(BaseModel):
    rating: int = Field(ge=1, le=5)
    text: str = Field(default="", max_length=2000)

class OfferIn(BaseModel):
    title: str = Field(min_length=2, max_length=120)
    description: str = Field(min_length=2, max_length=2000)
    published: bool = False

@router.post("/orders/{order_id}/quote")
async def create_quote(order_id: int, body: QuoteIn, request: Request, x_admin_token: Optional[str] = Header(default=None)):
    admin(x_admin_token); p=pool(request)
    async with p.acquire() as c:
        async with c.transaction():
            o=await c.fetchrow("SELECT id,status,user_id,order_code FROM orders WHERE id=$1 FOR UPDATE",order_id)
            if not o: raise HTTPException(404,"Order not found")
            version=await c.fetchval("SELECT COALESCE(MAX(version),0)+1 FROM quotations WHERE order_id=$1",order_id)
            total=body.food_amount+body.service_charge
            q=await c.fetchrow("""INSERT INTO quotations(order_id,version,food_amount,service_charge,total,status,created_by)
                VALUES($1,$2,$3,$4,$5,'PENDING',$6) RETURNING *""",order_id,version,body.food_amount,body.service_charge,total,0)
            await c.execute("UPDATE orders SET status='QUOTED',service_charge_required=$2,updated_at=now() WHERE id=$1",order_id,body.service_charge>0)
            await c.execute("INSERT INTO notifications(user_id,order_id,message) VALUES($1,$2,$3)",o["user_id"],order_id,f"Quotation for {o['order_code']}: food ₹{body.food_amount}, service charge ₹{body.service_charge}, total ₹{total}. Reply /quoteaccept {order_id} to accept or /quotenegotiate {order_id} AMOUNT to counter.")
            await audit(c,0,"ADMIN","QUOTE_CREATED","ORDER",order_id,{"quotation_id":q["id"],"version":version,"message":body.message})
    return {"quotation_id":q["id"],"version":version,"food_amount":str(body.food_amount),"service_charge":str(body.service_charge),"total":str(total),"status":"PENDING"}

@router.post("/orders/{order_id}/quote-decision")
async def quote_decision(order_id:int,body:QuoteDecision,request:Request,telegram_user_id:int,x_customer_secret:Optional[str]=Header(default=None)):
    customer(x_customer_secret); p=pool(request)
    if body.decision not in {"ACCEPT","REJECT","COUNTER"}: raise HTTPException(400,"Invalid decision")
    async with p.acquire() as c:
        async with c.transaction():
            owner=await c.fetchval("SELECT u.telegram_id FROM orders o JOIN users u ON u.id=o.user_id WHERE o.id=$1",order_id)
            if owner != telegram_user_id: raise HTTPException(403,"Not your order")
            q=await c.fetchrow("SELECT * FROM quotations WHERE order_id=$1 ORDER BY version DESC LIMIT 1 FOR UPDATE",order_id)
            if not q: raise HTTPException(404,"Quotation not found")
            if body.decision=="COUNTER":
                if body.proposed_total is None: raise HTTPException(400,"proposed_total required")
                await c.execute("INSERT INTO order_negotiations(order_id,quotation_id,sender_id,proposed_total,message) VALUES($1,$2,$3,$4,$5)",order_id,q["id"],0,body.proposed_total,body.message)
                await c.execute("UPDATE quotations SET status='COUNTERED' WHERE id=$1",q["id"])
                return {"ok":True,"status":"COUNTERED"}
            if body.decision=="REJECT":
                await c.execute("UPDATE quotations SET status='REJECTED' WHERE id=$1",q["id"])
                return {"ok":True,"status":"REJECTED"}
            await c.execute("UPDATE quotations SET status='ACCEPTED' WHERE id=$1",q["id"])
            await c.execute("UPDATE orders SET status='PAYMENT_PENDING',updated_at=now() WHERE id=$1",order_id)
            return {"ok":True,"status":"ACCEPTED","payable_total":str(q["total"])}

@router.post("/orders/{order_id}/qr")
async def issue_qr(order_id:int,body:QRIn,request:Request,x_admin_token:Optional[str]=Header(default=None)):
    admin(x_admin_token); p=pool(request)
    if body.kind not in {"SWIGGY_ORDER","SERVICE_CHARGE"}: raise HTTPException(400,"Invalid payment kind")
    async with p.acquire() as c:
        async with c.transaction():
            o=await c.fetchrow("SELECT id,status,service_charge_required FROM orders WHERE id=$1 FOR UPDATE",order_id)
            if not o: raise HTTPException(404,"Order not found")
            accepted=await c.fetchrow("SELECT food_amount,service_charge FROM quotations WHERE order_id=$1 AND status='ACCEPTED' ORDER BY version DESC LIMIT 1",order_id)
            if not accepted: raise HTTPException(409,"Customer has not accepted a quotation")
            expected=accepted["food_amount"] if body.kind=="SWIGGY_ORDER" else accepted["service_charge"]
            if body.amount != expected: raise HTTPException(400,"QR amount must exactly match the accepted quotation component")
            if body.kind=="SERVICE_CHARGE" and not o["service_charge_required"]: raise HTTPException(400,"No service charge is required")
            if body.template_id:
                t=await c.fetchrow("SELECT * FROM qr_templates WHERE id=$1 AND enabled=TRUE AND kind=$2",body.template_id,body.kind)
                if not t: raise HTTPException(404,"Enabled QR template not found")
                file_id=t["file_id"]
            elif body.custom_file_id: file_id=body.custom_file_id
            else: raise HTTPException(400,"Choose a QR template or upload a custom QR first")
            expiry=datetime.now(timezone.utc)+timedelta(minutes=body.expiry_minutes)
            pay=await c.fetchrow("""INSERT INTO payments(order_id,kind,amount,status,qr_file_id,qr_template_id,qr_custom,qr_expires_at,expires_at)
                VALUES($1,$2,$3,'PENDING',$4,$5,$6,$7,$7) RETURNING id,amount,expires_at""",order_id,body.kind,body.amount,file_id,body.template_id,not bool(body.template_id),expiry)
            await c.execute("UPDATE payments SET status='EXPIRED' WHERE order_id=$1 AND kind=$2 AND id<>$3 AND status='PENDING'",order_id,body.kind,pay["id"])
            await audit(c,0,"ADMIN","QR_ISSUED","PAYMENT",pay["id"],{"order_id":order_id,"kind":body.kind,"expires_at":expiry.isoformat()})
    return {"payment_id":pay["id"],"amount":str(pay["amount"]),"qr_file_id":file_id,"expires_at":pay["expires_at"].isoformat()}

@router.post("/payments/{payment_id}/proof")
async def submit_proof(payment_id:int,body:ProofIn,request:Request,telegram_user_id:int,x_customer_secret:Optional[str]=Header(default=None)):
    customer(x_customer_secret)
    if not body.utr and not body.screenshot_file_id: raise HTTPException(400,"UTR or screenshot is required")
    p=pool(request)
    async with p.acquire() as c:
        pay=await c.fetchrow("SELECT p.*,o.user_id,u.telegram_id FROM payments p JOIN orders o ON o.id=p.order_id JOIN users u ON u.id=o.user_id WHERE p.id=$1",payment_id)
        if not pay: raise HTTPException(404,"Payment not found")
        if pay["telegram_id"]!=telegram_user_id: raise HTTPException(403,"Payment does not belong to this customer")
        if pay["status"]!="PENDING" or (pay["expires_at"] and pay["expires_at"]<datetime.now(timezone.utc)): raise HTTPException(409,"QR/payment request expired; ask admin for a new QR")
        try:
            proof=await c.fetchrow("INSERT INTO payment_proofs(payment_id,telegram_user_id,utr,screenshot_file_id) VALUES($1,$2,$3,$4) RETURNING id,status",payment_id,telegram_user_id,body.utr,body.screenshot_file_id)
        except asyncpg.UniqueViolationError: raise HTTPException(409,"This UTR has already been submitted")
    return {"proof_id":proof["id"],"status":proof["status"],"message":"Proof submitted for manual admin verification"}

@router.post("/proofs/{proof_id}/verify")
async def verify_proof(proof_id:int,body:VerifyIn,request:Request,x_admin_token:Optional[str]=Header(default=None)):
    admin(x_admin_token); p=pool(request)
    async with p.acquire() as c:
        async with c.transaction():
            proof=await c.fetchrow("""SELECT pp.*,p.order_id,p.id payment_id,p.kind,p.status payment_status
                FROM payment_proofs pp JOIN payments p ON p.id=pp.payment_id WHERE pp.id=$1 FOR UPDATE OF pp,p""",proof_id)
            if not proof: raise HTTPException(404,"Proof not found")
            if proof["status"]!="SUBMITTED" or proof["payment_status"]!="PENDING": raise HTTPException(409,"Proof/payment already reviewed or expired")
            status="VERIFIED" if body.approved else "REJECTED"
            await c.execute("UPDATE payment_proofs SET status=$1,review_note=$2 WHERE id=$3",status,body.note,proof_id)
            if body.approved:
                await c.execute("UPDATE payments SET status='VERIFIED',verified_by=0,verified_at=now() WHERE id=$1",proof["payment_id"])
                pending=await c.fetchval("SELECT count(*) FROM payments WHERE order_id=$1 AND required=TRUE AND status<>'VERIFIED'",proof["order_id"])
                if pending==0: await c.execute("UPDATE orders SET status='PAID',updated_at=now() WHERE id=$1",proof["order_id"])
            await audit(c,0,"ADMIN","PAYMENT_"+status,"PAYMENT",proof["payment_id"],{"proof_id":proof_id,"note":body.note})
    return {"ok":True,"status":status}

@router.post("/orders/{order_id}/tracking")
async def add_tracking(order_id:int,body:TrackIn,request:Request,x_admin_token:Optional[str]=Header(default=None)):
    admin(x_admin_token);p=pool(request)
    async with p.acquire() as c:
        async with c.transaction():
            o=await c.fetchrow("SELECT o.*,u.id AS customer_id FROM orders o JOIN users u ON u.id=o.user_id WHERE o.id=$1 FOR UPDATE OF o",order_id)
            if not o: raise HTTPException(404,"Order not found")
            pay_count=await c.fetchval("SELECT count(*) FROM payments WHERE order_id=$1 AND required=TRUE",order_id)
            unpaid=await c.fetchval("SELECT count(*) FROM payments WHERE order_id=$1 AND required=TRUE AND status<>'VERIFIED'",order_id)
            if pay_count == 0 or unpaid: raise HTTPException(409,"Cannot share tracking until required payment records exist and are verified")
            now=datetime.now(timezone.utc)
            await c.execute("UPDATE orders SET tracking_url=$2,tracking_shared_at=$3,auto_complete_due_at=$3+($4 * interval '1 minute'),status='IN_PROGRESS',updated_at=now() WHERE id=$1",order_id,str(body.url),now,AUTOCOMPLETE_MIN)
            await c.execute("INSERT INTO delivery_reminders(order_id,reminder_type,scheduled_at) VALUES($1,'45_MIN',$2) ON CONFLICT(order_id,reminder_type) DO UPDATE SET scheduled_at=EXCLUDED.scheduled_at,sent_at=NULL",order_id,now+timedelta(minutes=REMINDER_MIN))
            await c.execute("INSERT INTO notifications(user_id,order_id,message) VALUES($1,$2,$3)",o["user_id"],order_id,"Your order is being processed. Tracking link: "+str(body.url))
    return {"ok":True,"tracking_url":str(body.url),"reminder_minutes":REMINDER_MIN,"auto_complete_minutes":AUTOCOMPLETE_MIN}

@router.post("/orders/{order_id}/delivery-confirmation")
async def delivery_confirmation(order_id:int,result:str,request:Request,telegram_user_id:int,x_customer_secret:Optional[str]=Header(default=None)):
    customer(x_customer_secret)
    if result not in {"DELIVERED","PROBLEM"}: raise HTTPException(400,"Invalid result")
    p=pool(request)
    async with p.acquire() as c:
        async with c.transaction():
            o=await c.fetchrow("SELECT o.*,u.telegram_id FROM orders o JOIN users u ON u.id=o.user_id WHERE o.id=$1 FOR UPDATE",order_id)
            if not o: raise HTTPException(404,"Order not found")
            if o["telegram_id"]!=telegram_user_id: raise HTTPException(403,"Not your order")
            await c.execute("INSERT INTO delivery_confirmations(order_id,user_id,result) VALUES($1,$2,$3) ON CONFLICT(order_id) DO UPDATE SET result=EXCLUDED.result,created_at=now()",order_id,o["user_id"],result)
            if result=="DELIVERED":
                await c.execute("UPDATE orders SET status='DELIVERED',customer_confirmed_delivery=TRUE,delivered_at=now(),auto_complete_due_at=NULL WHERE id=$1",order_id)
            else:
                await c.execute("UPDATE orders SET status='DISPUTED',dispute_open=TRUE,auto_complete_due_at=NULL,paused_at=now() WHERE id=$1",order_id)
                await c.execute("INSERT INTO support_tickets(user_id,order_id,subject) VALUES($1,$2,'Delivery issue') ON CONFLICT DO NOTHING",o["user_id"],order_id)
    return {"ok":True,"status":result}

@router.post("/tickets")
async def create_ticket(body:TicketIn,request:Request,telegram_user_id:int,x_customer_secret:Optional[str]=Header(default=None)):
    customer(x_customer_secret); p=pool(request)
    async with p.acquire() as c:
        user=await c.fetchrow("SELECT id FROM users WHERE telegram_id=$1",telegram_user_id)
        if not user: raise HTTPException(404,"Customer not registered")
        try:
            t=await c.fetchrow("INSERT INTO support_tickets(user_id,order_id,subject) VALUES($1,$2,$3) RETURNING id,status",user["id"],body.order_id,body.subject)
        except asyncpg.UniqueViolationError: raise HTTPException(409,"You already have an open support ticket")
    return dict(t)

@router.patch("/tickets/{ticket_id}")
async def update_ticket(ticket_id:int,body:TicketUpdate,request:Request,x_admin_token:Optional[str]=Header(default=None)):
    admin(x_admin_token);p=pool(request)
    if body.status not in {"OPEN","IN_PROGRESS","CLOSED"}: raise HTTPException(400,"Invalid status")
    async with p.acquire() as c:
        row=await c.fetchrow("UPDATE support_tickets SET status=$1,escalated=$2,closed_at=CASE WHEN $1='CLOSED' THEN now() ELSE NULL END WHERE id=$3 RETURNING id,status,escalated",body.status,body.escalate,ticket_id)
    if not row: raise HTTPException(404,"Ticket not found")
    return dict(row)

@router.post("/orders/{order_id}/review")
async def add_review(order_id:int,body:ReviewIn,request:Request,telegram_user_id:int,x_customer_secret:Optional[str]=Header(default=None)):
    customer(x_customer_secret); p=pool(request)
    async with p.acquire() as c:
        o=await c.fetchrow("SELECT o.id,o.status,u.id user_id,u.telegram_id FROM orders o JOIN users u ON u.id=o.user_id WHERE o.id=$1",order_id)
        if not o or o["telegram_id"]!=telegram_user_id: raise HTTPException(404,"Order not found")
        if o["status"] not in {"DELIVERED","AUTO_COMPLETED"}: raise HTTPException(409,"Reviews are available after delivery")
        try:
            r=await c.fetchrow("INSERT INTO reviews(order_id,user_id,rating,review_text) VALUES($1,$2,$3,$4) RETURNING id",order_id,o["user_id"],body.rating,body.text)
        except asyncpg.UniqueViolationError: raise HTTPException(409,"A review already exists for this order")
    return {"review_id":r["id"],"status":"PENDING_MODERATION"}

@router.post("/offers")
async def create_offer(body:OfferIn,request:Request,x_admin_token:Optional[str]=Header(default=None)):
    admin(x_admin_token);p=pool(request)
    async with p.acquire() as c:
        row=await c.fetchrow("INSERT INTO offers(title,description,published) VALUES($1,$2,$3) RETURNING *",body.title,body.description,body.published)
        await c.execute("INSERT INTO offer_versions(offer_id,snapshot) VALUES($1,$2::jsonb)",row["id"],__import__("json").dumps({"title":body.title,"description":body.description,"published":body.published}))
    return {"id":row["id"],"title":row["title"],"published":row["published"]}

@router.post("/settings/pause-orders")
async def pause_orders(paused:bool,request:Request,x_admin_token:Optional[str]=Header(default=None)):
    admin(x_admin_token);p=pool(request)
    async with p.acquire() as c:
        await c.execute("INSERT INTO app_settings(key,value) VALUES('pause_new_orders',to_jsonb($1::boolean)) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=now()",paused)
    return {"pause_new_orders":paused}
