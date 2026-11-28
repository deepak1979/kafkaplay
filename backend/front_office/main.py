"""Layer 1 - Front Office.

Broker/customer intake: new quotes and claims against existing policies. This
service never writes business tables itself - it only publishes governed Kafka
events (front-office is the system of engagement, not the system of record) and
exposes read APIs over what the pricing/policy engines have persisted, for the
Angular dashboard.
"""
from typing import Optional

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from sqlalchemy import text

from common.db import engine
from common.domain import LOBS, LOB_DETAIL_FIELDS
from common.kafka_io import EventProducer
from common.intake import submit_quote, submit_claim
from front_office.batch import router as batch_router
from front_office.schema_registry import router as schema_router
from front_office.mart import router as mart_router
from front_office.catalog import router as catalog_router
from front_office.entity_dashboards import router as entity_dashboards_router

app = FastAPI(title="Kafkaplay Insurance - Front Office")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:4200"],
    allow_methods=["*"],
    allow_headers=["*"],
)

producer = EventProducer()
app.include_router(batch_router)
app.include_router(schema_router)
app.include_router(mart_router)
app.include_router(catalog_router)
app.include_router(entity_dashboards_router)


class Customer(BaseModel):
    full_name: str
    email: Optional[str] = None
    phone: Optional[str] = None
    date_of_birth: Optional[str] = None


class Broker(BaseModel):
    full_name: str
    email: Optional[str] = None


class QuoteRequest(BaseModel):
    lob: str
    customer: Customer
    broker: Optional[Broker] = None
    lob_detail: dict


class ClaimRequest(BaseModel):
    policy_id: str
    claim_amount: float
    description: Optional[str] = None
    incident_date: Optional[str] = None


@app.get("/api/health")
def health():
    return {"status": "ok"}


@app.get("/api/lob-schema/{lob}")
def lob_schema(lob: str):
    if lob not in LOBS:
        raise HTTPException(404, f"Unknown LOB: {lob}")
    return {"lob": lob, "fields": LOB_DETAIL_FIELDS[lob]}


@app.get("/api/lobs")
def lobs():
    return {"lobs": LOBS}


@app.post("/api/quotes")
def create_quote(req: QuoteRequest):
    try:
        quote_id = submit_quote(
            producer,
            req.lob,
            req.customer.model_dump(exclude_none=True),
            req.broker.model_dump(exclude_none=True) if req.broker else None,
            req.lob_detail,
        )
    except ValueError as e:
        raise HTTPException(400, str(e))
    producer.flush()
    return {"quote_id": quote_id, "correlation_id": quote_id, "status": "requested"}


@app.post("/api/claims")
def create_claim(req: ClaimRequest):
    try:
        claim_id, lob = submit_claim(producer, req.policy_id, req.claim_amount, req.description, req.incident_date)
    except ValueError as e:
        raise HTTPException(404, str(e))
    producer.flush()
    return {"claim_id": claim_id, "correlation_id": claim_id, "status": "submitted", "lob": lob}


@app.get("/api/quotes")
def list_quotes(limit: int = 50):
    limit = max(1, min(limit, 500))
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                f"""
                SELECT TOP {limit} q.quote_id, q.lob, q.status, q.premium_amount, q.currency,
                       q.requested_at, q.priced_at, p.full_name AS customer_name
                FROM quote q
                LEFT JOIN party p ON p.party_id = q.customer_id
                ORDER BY q.created_at DESC
                """
            )
        ).mappings().all()
    return list(rows)


@app.get("/api/policies")
def list_policies(limit: int = 50):
    limit = max(1, min(limit, 500))
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                f"""
                SELECT TOP {limit} pol.policy_id, pol.policy_number, pol.lob, pol.status,
                       pol.premium_amount, pol.currency, pol.effective_date, pol.expiry_date,
                       pol.bound_at, pol.correlation_id, party.full_name AS customer_name
                FROM policy pol
                LEFT JOIN party party ON party.party_id = pol.customer_id
                ORDER BY pol.created_at DESC
                """
            )
        ).mappings().all()
    return list(rows)


@app.get("/api/claims")
def list_claims(limit: int = 50):
    limit = max(1, min(limit, 500))
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                f"""
                SELECT TOP {limit} c.claim_id, c.claim_number, c.policy_id, c.lob, c.status,
                       c.claim_amount, c.approved_amount, c.description, c.incident_date,
                       c.submitted_at, c.processed_at, c.correlation_id, pol.policy_number
                FROM claim c
                LEFT JOIN policy pol ON pol.policy_id = c.policy_id
                ORDER BY c.created_at DESC
                """
            )
        ).mappings().all()
    return list(rows)


@app.get("/api/payments")
def list_payments(limit: int = 50):
    limit = max(1, min(limit, 500))
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                f"""
                SELECT TOP {limit} p.payment_id, p.claim_id, p.policy_id, p.lob, p.amount,
                       p.payment_method, p.status, p.paid_at, p.correlation_id, c.claim_number
                FROM payment p
                LEFT JOIN claim c ON c.claim_id = p.claim_id
                ORDER BY p.created_at DESC
                """
            )
        ).mappings().all()
    return list(rows)


@app.get("/api/events")
def list_events(limit: int = 100, correlation_id: Optional[str] = None):
    limit = max(1, min(limit, 1000))
    with engine.connect() as conn:
        if correlation_id:
            rows = conn.execute(
                text(
                    f"""
                    SELECT TOP {limit} * FROM kafka_event_log
                    WHERE correlation_id = :cid
                    ORDER BY id ASC
                    """
                ),
                {"cid": correlation_id},
            ).mappings().all()
        else:
            rows = conn.execute(
                text(f"SELECT TOP {limit} * FROM kafka_event_log ORDER BY id DESC")
            ).mappings().all()
    return list(rows)
