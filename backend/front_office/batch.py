"""Batch data generator - fabricates interconnected quotes/policies/claims through
the SAME governed Kafka pipeline as a real user submission (never writes SQL Server
directly), so analysts get a realistic, connected dataset instead of disjoint random
rows. Every run is logged to batch_run/batch_item for traceability.

The "existing %" dial controls, per entity type, how much of the batch attaches to
data that's already in SQL Server rather than being entirely fresh:
  - quotes:   % go to EXISTING customers (any customer already on file)
  - policies: % go to EXISTING POLICYHOLDERS (customers who already hold >=1 bound
              policy) - models cross-sell / repeat-buyer behaviour
  - claims:   % go to policies that ALREADY have >=1 claim - models repeat
              claimants, vs policies with their first claim
"""
import random
import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from sqlalchemy import text

from common.db import engine
from common.domain import LOBS
from common.intake import submit_claim, submit_quote
from common.kafka_io import EventProducer
from common.synthetic import (
    fresh_customer,
    maybe_broker,
    random_claim_amount,
    random_claim_description,
    random_incident_date,
    random_lob_detail,
)

router = APIRouter(prefix="/api/batch", tags=["batch"])
producer = EventProducer()

MAX_BATCH_SIZE = 500
LOB_CHOICES = LOBS + ["mixed"]


class BatchRequest(BaseModel):
    count: int
    existing_pct: int
    lob: str = "mixed"


def _validate(req: BatchRequest):
    if not (1 <= req.count <= MAX_BATCH_SIZE):
        raise HTTPException(400, f"count must be between 1 and {MAX_BATCH_SIZE}")
    if req.existing_pct not in (0, 25, 50, 75, 100):
        raise HTTPException(400, "existing_pct must be one of 0, 25, 50, 75, 100")
    if req.lob not in LOB_CHOICES:
        raise HTTPException(400, f"lob must be one of {LOB_CHOICES}")


def _existing_target_split(count: int, existing_pct: int) -> list[bool]:
    existing_n = round(count * existing_pct / 100)
    flags = [True] * existing_n + [False] * (count - existing_n)
    random.shuffle(flags)
    return flags


def _insert_batch_run(conn, batch_id, entity_type, req: BatchRequest, existing_n, fresh_n):
    conn.execute(
        text(
            """
            INSERT INTO batch_run (batch_id, entity_type, lob_filter, requested_count, existing_pct,
                                    existing_target_count, fresh_target_count, status, started_at)
            VALUES (:batch_id, :entity_type, :lob_filter, :requested_count, :existing_pct,
                    :existing_target_count, :fresh_target_count, 'running', :started_at)
            """
        ),
        {
            "batch_id": batch_id,
            "entity_type": entity_type,
            "lob_filter": req.lob,
            "requested_count": req.count,
            "existing_pct": req.existing_pct,
            "existing_target_count": existing_n,
            "fresh_target_count": fresh_n,
            "started_at": datetime.now(timezone.utc),
        },
    )


def _finish_batch_run(conn, batch_id, submitted, failed, notes):
    status = "submitted" if submitted > 0 else "failed"
    conn.execute(
        text(
            """
            UPDATE batch_run
            SET submitted_count = :submitted, failed_count = :failed, status = :status,
                notes = :notes, completed_at = :completed_at
            WHERE batch_id = :batch_id
            """
        ),
        {
            "submitted": submitted,
            "failed": failed,
            "status": status,
            "notes": " | ".join(notes)[:1000] if notes else None,
            "completed_at": datetime.now(timezone.utc),
            "batch_id": batch_id,
        },
    )


def _insert_batch_item(conn, batch_id, entity_id, lob, used_existing):
    conn.execute(
        text(
            "INSERT INTO batch_item (batch_id, entity_id, lob, used_existing) VALUES (:batch_id, :entity_id, :lob, :used_existing)"
        ),
        {"batch_id": batch_id, "entity_id": entity_id, "lob": lob, "used_existing": used_existing},
    )


def _fetch_customer_pool(conn, policyholders_only: bool) -> list[dict]:
    if policyholders_only:
        sql = """
            SELECT DISTINCT pa.party_id AS id, pa.full_name, pa.email, pa.phone, pa.date_of_birth
            FROM policy pol JOIN party pa ON pa.party_id = pol.customer_id
        """
    else:
        sql = "SELECT party_id AS id, full_name, email, phone, date_of_birth FROM party WHERE party_type = 'customer'"
    return [dict(r) for r in conn.execute(text(sql)).mappings().all()]


def _generate_quote_like_batch(entity_type: str, req: BatchRequest) -> dict:
    """entity_type: 'quote' (any existing customer) or 'policy' (existing policyholders only)."""
    _validate(req)
    batch_id = str(uuid.uuid4())
    flags = _existing_target_split(req.count, req.existing_pct)
    existing_n = sum(flags)

    with engine.begin() as conn:
        _insert_batch_run(conn, batch_id, entity_type, req, existing_n, req.count - existing_n)
        pool = _fetch_customer_pool(conn, policyholders_only=(entity_type == "policy"))

    pool_was_empty = len(pool) == 0
    submitted = 0
    failed = 0
    notes: list[str] = []
    items: list[tuple[str, str, bool]] = []  # (entity_id, lob, used_existing)
    empty_pool_noted = False

    for wants_existing in flags:
        lob = req.lob if req.lob != "mixed" else random.choice(LOBS)
        used_existing = wants_existing and not pool_was_empty
        if wants_existing and pool_was_empty and not empty_pool_noted:
            notes.append("existing-customer pool was empty; used fresh customers instead")
            empty_pool_noted = True
        if used_existing:
            row = random.choice(pool)
            customer = {}
            for k in ("full_name", "email", "phone", "date_of_birth"):
                v = row.get(k)
                if v is None:
                    continue
                customer[k] = v.isoformat() if hasattr(v, "isoformat") else v
        else:
            customer = fresh_customer(lob)
        broker = maybe_broker()
        lob_detail = random_lob_detail(lob)
        try:
            quote_id = submit_quote(producer, lob, customer, broker, lob_detail)
            items.append((quote_id, lob, used_existing))
            submitted += 1
        except Exception as e:  # noqa: BLE001 - keep generating the rest of the batch
            failed += 1
            notes.append(str(e))

    producer.flush()

    with engine.begin() as conn:
        for entity_id, lob, used_existing in items:
            _insert_batch_item(conn, batch_id, entity_id, lob, used_existing)
        _finish_batch_run(conn, batch_id, submitted, failed, notes)

    return {
        "batch_id": batch_id,
        "entity_type": entity_type,
        "requested_count": req.count,
        "existing_target_count": existing_n,
        "fresh_target_count": req.count - existing_n,
        "submitted_count": submitted,
        "failed_count": failed,
    }


def _fetch_policy_pool(conn, lob: str, claimed_only: bool) -> list[dict]:
    params: dict = {}
    if claimed_only:
        base = """
            SELECT DISTINCT c.policy_id AS id, p.lob
            FROM claim c JOIN policy p ON p.policy_id = c.policy_id
            WHERE 1 = 1
        """
    else:
        base = """
            SELECT p.policy_id AS id, p.lob
            FROM policy p
            WHERE p.status = 'bound' AND p.policy_id NOT IN (SELECT policy_id FROM claim)
        """
    if lob != "mixed":
        params["lob"] = lob
        base += " AND p.lob = :lob"
    return [dict(r) for r in conn.execute(text(base), params).mappings().all()]


def _generate_claims_batch(req: BatchRequest) -> dict:
    _validate(req)
    batch_id = str(uuid.uuid4())
    flags = _existing_target_split(req.count, req.existing_pct)
    existing_n = sum(flags)

    with engine.begin() as conn:
        _insert_batch_run(conn, batch_id, "claim", req, existing_n, req.count - existing_n)
        claimed_pool = _fetch_policy_pool(conn, req.lob, claimed_only=True)
        fresh_pool = _fetch_policy_pool(conn, req.lob, claimed_only=False)

    submitted = 0
    failed = 0
    notes: list[str] = []
    items: list[tuple[str, str, bool]] = []
    fallback_noted = False

    for wants_existing in flags:
        primary_pool, fallback_pool = (claimed_pool, fresh_pool) if wants_existing else (fresh_pool, claimed_pool)
        pool = primary_pool or fallback_pool
        if not pool:
            failed += 1
            notes.append("no bound policies available at all for this LOB filter")
            continue
        if primary_pool is not pool and not fallback_noted:
            notes.append("preferred pool (claimed or unclaimed policies) was empty; used the other pool instead")
            fallback_noted = True

        policy = random.choice(pool)
        used_existing = pool is claimed_pool
        try:
            claim_id, lob = submit_claim(
                producer,
                policy["id"],
                random_claim_amount(),
                random_claim_description(),
                random_incident_date(),
            )
            items.append((claim_id, lob, used_existing))
            submitted += 1
        except Exception as e:  # noqa: BLE001
            failed += 1
            notes.append(str(e))

    producer.flush()

    with engine.begin() as conn:
        for entity_id, lob, used_existing in items:
            _insert_batch_item(conn, batch_id, entity_id, lob, used_existing)
        _finish_batch_run(conn, batch_id, submitted, failed, notes)

    return {
        "batch_id": batch_id,
        "entity_type": "claim",
        "requested_count": req.count,
        "existing_target_count": existing_n,
        "fresh_target_count": req.count - existing_n,
        "submitted_count": submitted,
        "failed_count": failed,
    }


@router.post("/quotes")
def batch_quotes(req: BatchRequest):
    return _generate_quote_like_batch("quote", req)


@router.post("/policies")
def batch_policies(req: BatchRequest):
    return _generate_quote_like_batch("policy", req)


@router.post("/claims")
def batch_claims(req: BatchRequest):
    return _generate_claims_batch(req)


_COMPLETION_QUERY = {
    "quote": """
        SELECT COUNT(*) FROM batch_item bi JOIN quote q ON q.quote_id = bi.entity_id
        WHERE bi.batch_id = :batch_id AND q.status IN ('priced', 'bound')
    """,
    "policy": """
        SELECT COUNT(*) FROM batch_item bi JOIN quote q ON q.quote_id = bi.entity_id
        WHERE bi.batch_id = :batch_id AND q.status = 'bound'
    """,
    "claim": """
        SELECT COUNT(*) FROM batch_item bi JOIN claim c ON c.claim_id = bi.entity_id
        WHERE bi.batch_id = :batch_id AND c.status IN ('approved', 'rejected')
    """,
}


@router.get("/runs")
def list_batch_runs(limit: int = 50):
    limit = max(1, min(limit, 200))
    with engine.connect() as conn:
        runs = conn.execute(
            text(f"SELECT TOP {limit} * FROM batch_run ORDER BY started_at DESC")
        ).mappings().all()
        result = []
        for run in runs:
            run = dict(run)
            completed = conn.execute(
                text(_COMPLETION_QUERY[run["entity_type"]]), {"batch_id": run["batch_id"]}
            ).scalar()
            run["completed_count"] = completed
            result.append(run)
    return result
