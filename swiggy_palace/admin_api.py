import os
import json
from decimal import Decimal
from typing import Optional
from fastapi import APIRouter, Header, HTTPException, Request
from pydantic import BaseModel, Field

router = APIRouter(prefix="/api/admin", tags=["admin"])
ADMIN_TOKEN = os.environ.get("ADMIN_API_TOKEN", "")

def authorize(token: Optional[str]):
    if not ADMIN_TOKEN or token != ADMIN_TOKEN:
        raise HTTPException(status_code=401, detail="Admin authentication required")

def dbpool(request: Request):
    return request.app.state.pool

class StatusIn(BaseModel):
    status: str = Field(min_length=2, max_length=40)
    note: str = Field(default="", max_length=2000)

class BlockIn(BaseModel):
    blocked: bool
    reason: str = Field(default="", max_length=500)

class TicketIn(BaseModel):
    status: str
    priority: str = "NORMAL"
    note: str = ""

class ChatMessageIn(BaseModel):
    body: str = Field(min_length=1, max_length=4000)

class BroadcastIn(BaseModel):
    message: str = Field(min_length=1, max_length=3000)
    audience: str = "ALL"

class OfferCreate(BaseModel):
    title: str = Field(min_length=2, max_length=120)
    description: str = Field(min_length=2, max_length=2000)
    published: bool = False

class OfferUpdate(BaseModel):
    title: Optional[str] = Field(default=None, min_length=2, max_length=120)
    description: Optional[str] = Field(default=None, min_length=2, max_length=2000)
    published: Optional[bool] = None

class QRTemplateIn(BaseModel):
    label: str = Field(min_length=2, max_length=100)
    kind: str
    file_id: str = Field(min_length=5, max_length=500)
    enabled: bool = True

class RefundUpdate(BaseModel):
    status: str
    amount: Optional[Decimal] = Field(default=None, ge=0)
    admin_note: str = Field(default="", max_length=2000)

@router.get("/overview")
async def overview(request: Request, x_admin_token: Optional[str] = Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    async with p.acquire() as c:
        orders=await c.fetchrow("""SELECT count(*) total,
          count(*) FILTER(WHERE created_at::date=now()::date) today,
          count(*) FILTER(WHERE status NOT IN ('DELIVERED','AUTO_COMPLETED','CANCELLED','REJECTED')) active,
          count(*) FILTER(WHERE status IN ('DELIVERED','AUTO_COMPLETED')) completed,
          count(*) FILTER(WHERE status IN ('CANCELLED','REJECTED')) cancelled FROM orders""")
        payments=await c.fetchrow("""SELECT count(*) FILTER(WHERE status='PENDING') pending,
          count(*) FILTER(WHERE status='VERIFIED') verified FROM payments""")
        customers=await c.fetchval("SELECT count(*) FROM users")
        tickets=await c.fetchval("SELECT count(*) FROM support_tickets WHERE status<>'CLOSED'")
        refunds=await c.fetchval("SELECT count(*) FROM refund_requests WHERE status IN ('OPEN','IN_REVIEW')")
    return {"orders":dict(orders),"payments":dict(payments),"customers":customers,"open_tickets":tickets,"open_refunds":refunds}

@router.get("/orders")
async def list_orders(request: Request, status: Optional[str]=None, q: Optional[str]=None,
                      x_admin_token: Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    async with p.acquire() as c:
        rows=await c.fetch("""SELECT o.id,o.order_code,o.status,o.quantity,o.cart_url,o.address_url,o.tracking_url,
          o.instructions,o.created_at,o.updated_at,u.id user_id,u.telegram_id,u.full_name,u.username,
          (SELECT total FROM quotations q WHERE q.order_id=o.id ORDER BY version DESC LIMIT 1) quoted_total,
          (SELECT count(*) FROM payments pm WHERE pm.order_id=o.id AND pm.status='PENDING') pending_payments
          FROM orders o JOIN users u ON u.id=o.user_id
          WHERE ($1::text IS NULL OR o.status=$1)
          AND ($2::text IS NULL OR o.order_code ILIKE '%'||$2||'%' OR u.full_name ILIKE '%'||$2||'%' OR u.username ILIKE '%'||$2||'%')
          ORDER BY o.created_at DESC LIMIT 200""",status,q)
    return [dict(r) for r in rows]

@router.get("/orders/{order_id}")
async def order_detail(order_id:int,request:Request,x_admin_token:Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    async with p.acquire() as c:
        o=await c.fetchrow("""SELECT o.*,u.telegram_id,u.full_name,u.username FROM orders o
          JOIN users u ON u.id=o.user_id WHERE o.id=$1""",order_id)
        if not o: raise HTTPException(404,"Order not found")
        quotes=await c.fetch("SELECT * FROM quotations WHERE order_id=$1 ORDER BY version DESC",order_id)
        payments=await c.fetch("SELECT * FROM payments WHERE order_id=$1 ORDER BY id",order_id)
        notes=await c.fetch("SELECT * FROM order_notes WHERE order_id=$1 ORDER BY id DESC",order_id)
        refunds=await c.fetch("SELECT * FROM refund_requests WHERE order_id=$1 ORDER BY id DESC",order_id)
    return {"order":dict(o),"quotations":[dict(x) for x in quotes],"payments":[dict(x) for x in payments],
            "notes":[dict(x) for x in notes],"refunds":[dict(x) for x in refunds]}

@router.patch("/orders/{order_id}")
async def change_order(order_id:int,body:StatusIn,request:Request,x_admin_token:Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    allowed={"SUBMITTED","ACCEPTED","AWAITING_DETAILS","QUOTED","PAYMENT_PENDING","PAID","IN_PROGRESS","DELIVERED","AUTO_COMPLETED","CANCELLED","REJECTED","DISPUTED"}
    if body.status not in allowed: raise HTTPException(400,"Unsupported order status")
    async with p.acquire() as c:
        async with c.transaction():
            row=await c.fetchrow("UPDATE orders SET status=$1,admin_notes=CASE WHEN $2='' THEN admin_notes ELSE $2 END,updated_at=now() WHERE id=$3 RETURNING id,order_code,user_id",body.status,body.note,order_id)
            if not row: raise HTTPException(404,"Order not found")
            if body.note: await c.execute("INSERT INTO order_notes(order_id,admin_id,note) VALUES($1,0,$2)",order_id,body.note)
            await c.execute("INSERT INTO notifications(user_id,order_id,message) VALUES($1,$2,$3)",row["user_id"],order_id,"Your order status is now "+body.status.replace("_"," ").title()+(". "+body.note if body.note else ""))
    return {"ok":True,"order_code":row["order_code"],"status":body.status}

@router.get("/proofs")
async def list_proofs(request:Request,status:str="SUBMITTED",x_admin_token:Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    async with p.acquire() as c:
        rows=await c.fetch("""SELECT pp.id proof_id,pp.utr,pp.screenshot_file_id,pp.status proof_status,pp.submitted_at,
          pay.id payment_id,pay.kind,pay.amount,pay.status payment_status,pay.order_id,o.order_code,
          u.full_name,u.telegram_id FROM payment_proofs pp JOIN payments pay ON pay.id=pp.payment_id
          JOIN orders o ON o.id=pay.order_id JOIN users u ON u.id=o.user_id
          WHERE ($1='ALL' OR pp.status=$1) ORDER BY pp.submitted_at DESC LIMIT 200""",status)
    return [dict(r) for r in rows]

@router.post("/proofs/{proof_id}/verify")
async def verify_proof(proof_id:int,approved:bool,request:Request,note:str="",x_admin_token:Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    async with p.acquire() as c:
        async with c.transaction():
            proof=await c.fetchrow("""SELECT pp.*,pay.id payment_id,pay.order_id,pay.status payment_status,o.user_id,o.order_code
              FROM payment_proofs pp JOIN payments pay ON pay.id=pp.payment_id JOIN orders o ON o.id=pay.order_id
              WHERE pp.id=$1 FOR UPDATE OF pp,pay""",proof_id)
            if not proof: raise HTTPException(404,"Proof not found")
            if proof["status"]!="SUBMITTED" or proof["payment_status"]!="PENDING": raise HTTPException(409,"Proof already reviewed or payment is no longer pending")
            new_status="VERIFIED" if approved else "REJECTED"
            await c.execute("UPDATE payment_proofs SET status=$1,review_note=$2 WHERE id=$3",new_status,note,proof_id)
            await c.execute("UPDATE payments SET status=$1,verified_by=0,verified_at=CASE WHEN $1='VERIFIED' THEN now() ELSE NULL END WHERE id=$2",new_status,proof["payment_id"])
            if approved:
                pending=await c.fetchval("SELECT count(*) FROM payments WHERE order_id=$1 AND required=TRUE AND status<>'VERIFIED'",proof["order_id"])
                if pending==0: await c.execute("UPDATE orders SET status='PAID',updated_at=now() WHERE id=$1",proof["order_id"])
            await c.execute("INSERT INTO notifications(user_id,order_id,message) VALUES($1,$2,$3)",proof["user_id"],proof["order_id"],"Your payment proof was "+new_status.lower()+(". "+note if note else ""))
    return {"ok":True,"status":new_status}

@router.get("/customers")
async def customers(request:Request,q:Optional[str]=None,x_admin_token:Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    async with p.acquire() as c:
        rows=await c.fetch("""SELECT u.id,u.telegram_id,u.full_name,u.username,u.is_blocked,u.block_reason,u.created_at,
          count(o.id) order_count FROM users u LEFT JOIN orders o ON o.user_id=u.id
          WHERE ($1::text IS NULL OR u.full_name ILIKE '%'||$1||'%' OR u.username ILIKE '%'||$1||'%' OR u.telegram_id::text LIKE '%'||$1||'%')
          GROUP BY u.id ORDER BY u.created_at DESC LIMIT 200""",q)
    return [dict(r) for r in rows]

@router.patch("/customers/{user_id}/block")
async def block_customer(user_id:int,body:BlockIn,request:Request,x_admin_token:Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    async with p.acquire() as c:
        row=await c.fetchrow("UPDATE users SET is_blocked=$1,block_reason=$2 WHERE id=$3 RETURNING id,telegram_id,is_blocked",body.blocked,body.reason if body.blocked else None,user_id)
        if not row: raise HTTPException(404,"Customer not found")
        if body.blocked:
            await c.execute("INSERT INTO customer_blocks(user_id,reason,blocked_by) VALUES($1,$2,0) ON CONFLICT(user_id) DO UPDATE SET reason=EXCLUDED.reason,blocked_by=0,created_at=now()",user_id,body.reason)
        else: await c.execute("DELETE FROM customer_blocks WHERE user_id=$1",user_id)
    return dict(row)

@router.get("/tickets")
async def tickets(request:Request,status:Optional[str]=None,x_admin_token:Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    async with p.acquire() as c:
        rows=await c.fetch("""SELECT t.*,u.full_name,u.telegram_id,o.order_code FROM support_tickets t
          JOIN users u ON u.id=t.user_id LEFT JOIN orders o ON o.id=t.order_id
          WHERE ($1::text IS NULL OR t.status=$1) ORDER BY t.created_at DESC LIMIT 200""",status)
    return [dict(r) for r in rows]

@router.patch("/tickets/{ticket_id}")
async def update_ticket(ticket_id:int,body:TicketIn,request:Request,x_admin_token:Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    if body.status not in {"OPEN","IN_PROGRESS","CLOSED"}: raise HTTPException(400,"Invalid ticket status")
    if body.priority not in {"LOW","NORMAL","HIGH","URGENT"}: raise HTTPException(400,"Invalid priority")
    async with p.acquire() as c:
        row=await c.fetchrow("""UPDATE support_tickets SET status=$1,priority=$2,admin_note=$3,
          closed_at=CASE WHEN $1='CLOSED' THEN now() ELSE NULL END WHERE id=$4
          RETURNING id,user_id,order_id,status,priority""",body.status,body.priority,body.note,ticket_id)
        if not row: raise HTTPException(404,"Ticket not found")
        await c.execute("INSERT INTO notifications(user_id,order_id,message) VALUES($1,$2,$3)",row["user_id"],row["order_id"],"Support ticket #"+str(ticket_id)+" updated: "+body.status)
    return dict(row)

@router.get("/conversations")
async def conversations(request:Request,status:str="OPEN",x_admin_token:Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    async with p.acquire() as c:
        rows=await c.fetch("""SELECT cv.id,cv.status,cv.created_at,cv.last_message_at,u.id user_id,u.full_name,u.telegram_id,
          (SELECT body FROM messages m WHERE m.conversation_id=cv.id ORDER BY m.id DESC LIMIT 1) last_message
          FROM conversations cv JOIN users u ON u.id=cv.user_id WHERE ($1='ALL' OR cv.status=$1)
          ORDER BY COALESCE(cv.last_message_at,cv.created_at) DESC LIMIT 200""",status)
    return [dict(r) for r in rows]

@router.get("/conversations/{conversation_id}/messages")
async def conversation_messages(conversation_id:int,request:Request,x_admin_token:Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    async with p.acquire() as c:
        rows=await c.fetch("SELECT * FROM messages WHERE conversation_id=$1 ORDER BY id LIMIT 500",conversation_id)
        await c.execute("UPDATE messages SET read_at=now() WHERE conversation_id=$1 AND sender_role='CUSTOMER' AND read_at IS NULL",conversation_id)
    return [dict(r) for r in rows]

@router.post("/conversations/{conversation_id}/messages")
async def send_chat_message(conversation_id:int,body:ChatMessageIn,request:Request,x_admin_token:Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    async with p.acquire() as c:
        async with c.transaction():
            cv=await c.fetchrow("SELECT cv.user_id,u.telegram_id FROM conversations cv JOIN users u ON u.id=cv.user_id WHERE cv.id=$1 AND cv.status='OPEN' FOR UPDATE",conversation_id)
            if not cv: raise HTTPException(404,"Open conversation not found")
            await c.execute("INSERT INTO messages(conversation_id,sender_id,sender_role,body) VALUES($1,0,'ADMIN',$2)",conversation_id,body.body)
            await c.execute("UPDATE conversations SET last_message_at=now() WHERE id=$1",conversation_id)
            await c.execute("INSERT INTO notifications(user_id,message) VALUES($1,$2)",cv["user_id"],"Support reply: "+body.body[:500])
    return {"ok":True}

@router.post("/broadcast")
async def broadcast(body:BroadcastIn,request:Request,x_admin_token:Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    if body.audience not in {"ALL","ACTIVE"}: raise HTTPException(400,"Audience must be ALL or ACTIVE")
    async with p.acquire() as c:
        async with c.transaction():
            batch=await c.fetchrow("INSERT INTO broadcast_batches(admin_id,message,audience) VALUES(0,$1,$2) RETURNING id",body.message,body.audience)
            where="WHERE is_blocked=FALSE" if body.audience=="ALL" else "WHERE is_blocked=FALSE AND id IN (SELECT user_id FROM orders WHERE created_at>now()-interval '90 days')"
            count=await c.fetchval("SELECT count(*) FROM users "+where)
            await c.execute("INSERT INTO notifications(user_id,message) SELECT id,$1 FROM users "+where,body.message)
            await c.execute("UPDATE broadcast_batches SET recipient_count=$1 WHERE id=$2",count,batch["id"])
    return {"ok":True,"batch_id":batch["id"],"recipients":count}

@router.get("/offers")
async def list_offers(request:Request,x_admin_token:Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    async with p.acquire() as c:
        rows=await c.fetch("SELECT id,title,description,published,starts_at,ends_at,created_at FROM offers ORDER BY id DESC")
    return [dict(r) for r in rows]

@router.post("/offers")
async def create_offer(body:OfferCreate,request:Request,x_admin_token:Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    async with p.acquire() as c:
        row=await c.fetchrow("INSERT INTO offers(title,description,published) VALUES($1,$2,$3) RETURNING id,title,description,published",body.title,body.description,body.published)
        await c.execute("INSERT INTO offer_versions(offer_id,snapshot) VALUES($1,$2::jsonb)",row["id"],json.dumps(body.model_dump()))
    return dict(row)

@router.patch("/offers/{offer_id}")
async def update_offer(offer_id:int,body:OfferUpdate,request:Request,x_admin_token:Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    data=body.model_dump(exclude_unset=True)
    if not data: raise HTTPException(400,"No offer changes supplied")
    async with p.acquire() as c:
        current=await c.fetchrow("SELECT * FROM offers WHERE id=$1",offer_id)
        if not current: raise HTTPException(404,"Offer not found")
        title=data.get("title",current["title"]); desc=data.get("description",current["description"]); published=data.get("published",current["published"])
        row=await c.fetchrow("UPDATE offers SET title=$1,description=$2,published=$3 WHERE id=$4 RETURNING id,title,description,published",title,desc,published,offer_id)
        await c.execute("INSERT INTO offer_versions(offer_id,snapshot) VALUES($1,$2::jsonb)",offer_id,json.dumps({"title":title,"description":desc,"published":published}))
    return dict(row)

@router.get("/qr-templates")
async def qr_templates(request:Request,x_admin_token:Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    async with p.acquire() as c:
        rows=await c.fetch("SELECT id,label,kind,file_id,enabled,updated_at FROM qr_templates ORDER BY id DESC")
    return [dict(r) for r in rows]

@router.post("/qr-templates")
async def add_qr_template(body:QRTemplateIn,request:Request,x_admin_token:Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    if body.kind not in {"SWIGGY_ORDER","SERVICE_CHARGE"}: raise HTTPException(400,"Invalid QR kind")
    async with p.acquire() as c:
        row=await c.fetchrow("INSERT INTO qr_templates(label,kind,file_id,enabled) VALUES($1,$2,$3,$4) RETURNING id,label,kind,enabled",body.label,body.kind,body.file_id,body.enabled)
    return dict(row)

@router.get("/refunds")
async def refunds(request:Request,status:Optional[str]=None,x_admin_token:Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    async with p.acquire() as c:
        rows=await c.fetch("""SELECT r.*,o.order_code,u.full_name FROM refund_requests r JOIN orders o ON o.id=r.order_id
          JOIN users u ON u.id=r.user_id WHERE ($1::text IS NULL OR r.status=$1) ORDER BY r.created_at DESC LIMIT 200""",status)
    return [dict(r) for r in rows]

@router.patch("/refunds/{refund_id}")
async def update_refund(refund_id:int,body:RefundUpdate,request:Request,x_admin_token:Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    if body.status not in {"IN_REVIEW","APPROVED","REJECTED","PAID"}: raise HTTPException(400,"Invalid refund status")
    async with p.acquire() as c:
        row=await c.fetchrow("UPDATE refund_requests SET status=$1,amount=COALESCE($2,amount),admin_note=$3,updated_at=now() WHERE id=$4 RETURNING id,user_id,order_id,status",body.status,body.amount,body.admin_note,refund_id)
        if not row: raise HTTPException(404,"Refund request not found")
        await c.execute("INSERT INTO notifications(user_id,order_id,message) VALUES($1,$2,$3)",row["user_id"],row["order_id"],"Refund request #"+str(refund_id)+" status: "+body.status)
    return dict(row)

@router.get("/reports")
async def reports(request:Request,days:int=30,x_admin_token:Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    days=max(1,min(days,365))
    async with p.acquire() as c:
        rows=await c.fetch("""SELECT created_at::date day,count(*) orders,
          count(*) FILTER(WHERE status IN ('DELIVERED','AUTO_COMPLETED')) completed,
          count(*) FILTER(WHERE status IN ('CANCELLED','REJECTED')) cancelled
          FROM orders WHERE created_at>=now()-($1 * interval '1 day') GROUP BY 1 ORDER BY 1""",days)
        totals=await c.fetchrow("""SELECT COALESCE(sum(amount) FILTER(WHERE status='VERIFIED'),0) verified_payments,
          count(*) FILTER(WHERE status='VERIFIED') verified_count FROM payments WHERE issued_at>=now()-($1 * interval '1 day')""",days)
    return {"days":days,"daily":[dict(r) for r in rows],"totals":dict(totals)}


class QRIssueIn(BaseModel):
    order_id: int = Field(gt=0)
    kind: str
    amount: Decimal = Field(gt=0)
    expiry_minutes: int = Field(default=15, ge=1, le=180)

@router.post("/qr-templates/{template_id}/issue")
async def issue_template_qr(template_id:int,body:QRIssueIn,request:Request,x_admin_token:Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    if body.kind not in {"SWIGGY_ORDER","SERVICE_CHARGE"}:
        raise HTTPException(400,"Invalid QR payment type")
    async with p.acquire() as c:
        async with c.transaction():
            order=await c.fetchrow("SELECT o.id,o.order_code,o.user_id,o.service_charge_required FROM orders o WHERE o.id=$1 FOR UPDATE",body.order_id)
            if not order: raise HTTPException(404,"Order not found")
            quote=await c.fetchrow("SELECT food_amount,service_charge FROM quotations WHERE order_id=$1 AND status='ACCEPTED' ORDER BY version DESC LIMIT 1",body.order_id)
            if not quote: raise HTTPException(409,"Customer must accept the quotation first")
            expected=quote["food_amount"] if body.kind=="SWIGGY_ORDER" else quote["service_charge"]
            if body.amount != expected: raise HTTPException(400,"Amount must match the accepted quotation")
            if body.kind=="SERVICE_CHARGE" and not order["service_charge_required"]:
                raise HTTPException(409,"No service charge is due")
            template=await c.fetchrow("SELECT id,file_id,label FROM qr_templates WHERE id=$1 AND kind=$2 AND enabled=TRUE",template_id,body.kind)
            if not template: raise HTTPException(404,"Enabled QR template not found")
            await c.execute("UPDATE payments SET status='EXPIRED' WHERE order_id=$1 AND kind=$2 AND status='PENDING'",body.order_id,body.kind)
            payment=await c.fetchrow("""INSERT INTO payments(order_id,kind,amount,status,qr_file_id,qr_template_id,qr_custom,expires_at,qr_expires_at)
              VALUES($1,$2,$3,'PENDING',$4,$5,FALSE,now()+($6*interval '1 minute'),now()+($6*interval '1 minute')) RETURNING id""",
              body.order_id,body.kind,body.amount,template["file_id"],template_id,body.expiry_minutes)
            await c.execute("""INSERT INTO notifications(user_id,order_id,message,file_id,message_type)
              VALUES($1,$2,$3,$4,'PHOTO')""",order["user_id"],body.order_id,
              f"Payment QR for {order['order_code']} · {body.kind} · ₹{body.amount}. QR expires in {body.expiry_minutes} minutes. Submit payment proof with caption: PROOF {payment['id']} UTR (or NONE).",
              template["file_id"])
    return {"ok":True,"payment_id":payment["id"],"order_code":order["order_code"],"expires_in_minutes":body.expiry_minutes}


class ReviewModerationIn(BaseModel):
    approved: bool
    note: str = Field(default="", max_length=1000)

class TipUpdateIn(BaseModel):
    status: str
    note: str = Field(default="", max_length=1000)

@router.get("/reviews")
async def list_reviews(request:Request,approved:Optional[bool]=None,x_admin_token:Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    async with p.acquire() as c:
        rows=await c.fetch("""SELECT r.*,o.order_code,u.full_name FROM reviews r JOIN orders o ON o.id=r.order_id
          JOIN users u ON u.id=r.user_id WHERE ($1::boolean IS NULL OR r.approved=$1) ORDER BY r.created_at DESC LIMIT 200""",approved)
    return [dict(r) for r in rows]

@router.patch("/reviews/{review_id}")
async def moderate_review(review_id:int,body:ReviewModerationIn,request:Request,x_admin_token:Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    async with p.acquire() as c:
        row=await c.fetchrow("UPDATE reviews SET approved=$1,moderation_note=$2 WHERE id=$3 RETURNING id,order_id,user_id,approved",body.approved,body.note,review_id)
        if not row: raise HTTPException(404,"Review not found")
        await c.execute("INSERT INTO notifications(user_id,order_id,message) VALUES($1,$2,$3)",row["user_id"],row["order_id"],"Thank you. Your review has been "+("approved." if body.approved else "rejected."))
    return dict(row)

@router.get("/tips")
async def list_tips(request:Request,status:Optional[str]=None,x_admin_token:Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    async with p.acquire() as c:
        rows=await c.fetch("""SELECT t.*,u.full_name,o.order_code FROM tips t JOIN users u ON u.id=t.user_id
          LEFT JOIN orders o ON o.id=t.order_id WHERE ($1::text IS NULL OR t.status=$1) ORDER BY t.created_at DESC LIMIT 200""",status)
    return [dict(r) for r in rows]

@router.patch("/tips/{tip_id}")
async def update_tip(tip_id:int,body:TipUpdateIn,request:Request,x_admin_token:Optional[str]=Header(default=None)):
    authorize(x_admin_token); p=dbpool(request)
    if body.status not in {"PENDING","VERIFIED","REJECTED","PAID"}: raise HTTPException(400,"Invalid tip status")
    async with p.acquire() as c:
        row=await c.fetchrow("UPDATE tips SET status=$1 WHERE id=$2 RETURNING id,user_id,order_id,amount,status",body.status,tip_id)
        if not row: raise HTTPException(404,"Tip request not found")
        await c.execute("INSERT INTO notifications(user_id,order_id,message) VALUES($1,$2,$3)",row["user_id"],row["order_id"],"Tip request #"+str(tip_id)+" status: "+body.status+". "+body.note)
    return dict(row)
