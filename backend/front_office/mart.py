"""Read API over the dimensional data mart - the RT Operations DB cockpit reads
pre-aggregated rows from dm_agg_summary (kept fresh in real time by
datamart_loader), never the raw fact or OLTP tables, so every KPI number here is
literally the stored, reused aggregate the mart was built to provide.
"""
from fastapi import APIRouter
from sqlalchemy import text

from common.db import engine
from common.domain import LOBS

router = APIRouter(prefix="/api/mart", tags=["mart"])

DIM_DATE_YEARS = list(range(2024, 2029))


@router.get("/filters")
def filters():
    return {"lobs": ["mixed"] + LOBS, "years": ["all"] + DIM_DATE_YEARS, "quarters": ["all", 1, 2, 3, 4]}


def _rows(lob: str, year, quarter):
    where = ["1 = 1"]
    params: dict = {}
    if lob != "mixed":
        where.append("l.lob_name = :lob")
        params["lob"] = lob
    if year != "all":
        where.append("d.year = :year")
        params["year"] = int(year)
    if quarter != "all":
        where.append("d.quarter = :quarter")
        params["quarter"] = int(quarter)

    sql = f"""
        SELECT a.entity_type, a.status, SUM(a.record_count) AS cnt, SUM(a.amount_sum) AS amt
        FROM dm_agg_summary a
        JOIN dim_date d ON d.date_key = a.date_key
        JOIN dim_lob l ON l.lob_key = a.lob_key
        WHERE {' AND '.join(where)}
        GROUP BY a.entity_type, a.status
    """
    with engine.connect() as conn:
        return conn.execute(text(sql), params).mappings().all()


@router.get("/kpis")
def kpis(lob: str = "mixed", year: str = "all", quarter: str = "all"):
    rows = _rows(lob, year, quarter)

    by_key: dict[tuple[str, str], dict] = {(r["entity_type"], r["status"]): r for r in rows}

    def count(entity: str, status: str) -> int:
        r = by_key.get((entity, status))
        return int(r["cnt"]) if r else 0

    def amount(entity: str, status: str) -> float:
        r = by_key.get((entity, status))
        return float(r["amt"]) if r else 0.0

    quote_total = count("quote", "requested") + count("quote", "priced") + count("quote", "bound")
    quote_bound = count("quote", "bound")

    policy_bound = count("policy", "bound")
    gwp = amount("policy", "bound")

    claim_pending = count("claim", "submitted")
    claim_approved = count("claim", "approved")  # approved but not yet paid (usually ~0, processing is near-instant)
    claim_rejected = count("claim", "rejected")
    claim_paid = count("claim", "paid")
    claim_decided = claim_approved + claim_paid + claim_rejected
    claim_total = claim_pending + claim_decided
    incurred = amount("claim", "incurred")

    payments_count = count("payment", "paid")
    payments_total = amount("payment", "paid")

    return {
        "filters": {"lob": lob, "year": year, "quarter": quarter},
        "quotes": {
            "total": quote_total,
            "bound": quote_bound,
            "pending": quote_total - quote_bound,
            "conversion_rate_pct": round(quote_bound / quote_total * 100, 1) if quote_total else None,
        },
        "policies": {
            "bound": policy_bound,
            "gwp": round(gwp, 2),
            "avg_premium": round(gwp / policy_bound, 2) if policy_bound else None,
        },
        "claims": {
            "submitted_total": claim_total,
            "pending": claim_pending,
            "approved": claim_approved,
            "rejected": claim_rejected,
            "rejection_rate_pct": round(claim_rejected / claim_decided * 100, 1) if claim_decided else None,
            "incurred": round(incurred, 2),
        },
        "payments": {
            "paid_count": payments_count,
            "pending_payment": claim_approved,
            "total_paid": round(payments_total, 2),
        },
        "loss_ratio_pct": round(incurred / gwp * 100, 1) if gwp else None,
    }


@router.get("/gwp-by-lob")
def gwp_by_lob(year: str = "all", quarter: str = "all"):
    result = []
    for lob in LOBS:
        rows = _rows(lob, year, quarter)
        gwp = sum(float(r["amt"]) for r in rows if r["entity_type"] == "policy" and r["status"] == "bound")
        result.append({"lob": lob, "gwp": round(gwp, 2)})
    return result
