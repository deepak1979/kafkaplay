"""Per-entity analytics dashboards - each entity (UK/liability, Germany/life,
Belgium/property) reads ONLY from its own database's confirmed + gold layers
(stg_* and gold_daily_summary), never from the main Kafkaplay database or another
entity's data. Core KPIs (quotes/policies/claims/GWP/loss ratio) are the same
shape across all three for comparability; the "specific" block is genuinely
tailored per LOB, built from the LOB-specific confirmed columns only that
entity's database has.
"""
from fastapi import APIRouter, HTTPException
from sqlalchemy import text

from common.db import entity_engine
from common.domain import ENTITY_LOB, ENTITY_NAMES

router = APIRouter(prefix="/api/entities", tags=["entities"])

DIM_DATE_YEARS = list(range(2024, 2029))


def _require_entity(code: str):
    if code not in ENTITY_LOB:
        raise HTTPException(404, f"Unknown entity '{code}'. Must be one of {list(ENTITY_LOB.keys())}")


@router.get("/{code}/filters")
def entity_filters(code: str):
    _require_entity(code)
    return {"years": ["all"] + DIM_DATE_YEARS, "quarters": ["all", 1, 2, 3, 4]}


def _date_where(year: str, quarter: str, alias: str) -> tuple[str, dict]:
    clauses = []
    params: dict = {}
    if year != "all":
        clauses.append(f"{alias}.year = :year")
        params["year"] = int(year)
    if quarter != "all":
        clauses.append(f"{alias}.quarter = :quarter")
        params["quarter"] = int(quarter)
    return (" AND " + " AND ".join(clauses)) if clauses else "", params


@router.get("/{code}/kpis")
def entity_kpis(code: str, year: str = "all", quarter: str = "all"):
    _require_entity(code)
    lob = ENTITY_LOB[code]
    engine = entity_engine(code)

    gold_where, gold_params = _date_where(year, quarter, "d")
    policy_where, policy_params = _date_where(year, quarter, "d2")

    with engine.connect() as conn:
        core = conn.execute(
            text(
                f"""
                SELECT
                    ISNULL(SUM(g.quotes_requested), 0) AS quotes_requested,
                    ISNULL(SUM(g.quotes_bound), 0) AS quotes_bound,
                    ISNULL(SUM(g.policies_bound), 0) AS policies_bound,
                    ISNULL(SUM(g.gwp), 0) AS gwp,
                    ISNULL(SUM(g.claims_submitted), 0) AS claims_total,
                    ISNULL(SUM(g.claims_approved), 0) AS claims_approved,
                    ISNULL(SUM(g.claims_rejected), 0) AS claims_rejected,
                    ISNULL(SUM(g.incurred_amount), 0) AS incurred_amount,
                    ISNULL(SUM(g.claims_paid), 0) AS claims_paid,
                    ISNULL(SUM(g.payments_total), 0) AS payments_total
                FROM gold_daily_summary g
                JOIN dim_date d ON d.date_key = g.date_key
                WHERE 1 = 1{gold_where}
                """
            ),
            gold_params,
        ).mappings().first()

        specific: dict = {}
        if lob == "liability":
            row = conn.execute(
                text(
                    f"""
                    SELECT AVG(p.coverage_limit) AS avg_coverage_limit
                    FROM stg_policy p JOIN dim_date d2 ON d2.date_key = p.date_key
                    WHERE 1 = 1{policy_where}
                    """
                ),
                policy_params,
            ).mappings().first()
            occurrence_mix = conn.execute(
                text(
                    f"""
                    SELECT p.occurrence_type AS label, COUNT(*) AS cnt
                    FROM stg_policy p JOIN dim_date d2 ON d2.date_key = p.date_key
                    WHERE 1 = 1{policy_where} GROUP BY p.occurrence_type
                    """
                ),
                policy_params,
            ).mappings().all()
            industry_mix = conn.execute(
                text(
                    f"""
                    SELECT TOP 5 p.industry_class AS label, COUNT(*) AS cnt
                    FROM stg_policy p JOIN dim_date d2 ON d2.date_key = p.date_key
                    WHERE 1 = 1{policy_where} GROUP BY p.industry_class ORDER BY COUNT(*) DESC
                    """
                ),
                policy_params,
            ).mappings().all()
            specific = {
                "avg_coverage_limit": float(row["avg_coverage_limit"]) if row["avg_coverage_limit"] else None,
                "occurrence_mix": [dict(r) for r in occurrence_mix],
                "industry_mix": [dict(r) for r in industry_mix],
            }
        elif lob == "life":
            row = conn.execute(
                text(
                    f"""
                    SELECT
                        ISNULL(SUM(p.sum_assured), 0) AS total_sum_assured,
                        AVG(p.term_years) AS avg_term_years,
                        100.0 * SUM(CASE WHEN p.smoker = 1 THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0) AS smoker_pct
                    FROM stg_policy p JOIN dim_date d2 ON d2.date_key = p.date_key
                    WHERE 1 = 1{policy_where}
                    """
                ),
                policy_params,
            ).mappings().first()
            specific = {
                "total_sum_assured": float(row["total_sum_assured"]),
                "avg_term_years": float(row["avg_term_years"]) if row["avg_term_years"] is not None else None,
                "smoker_pct": round(float(row["smoker_pct"]), 1) if row["smoker_pct"] is not None else None,
            }
        elif lob == "property":
            row = conn.execute(
                text(
                    f"""
                    SELECT
                        ISNULL(SUM(p.property_value), 0) AS total_insured_value,
                        100.0 * SUM(CASE WHEN p.flood_zone = 1 THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0) AS flood_zone_pct
                    FROM stg_policy p JOIN dim_date d2 ON d2.date_key = p.date_key
                    WHERE 1 = 1{policy_where}
                    """
                ),
                policy_params,
            ).mappings().first()
            construction_mix = conn.execute(
                text(
                    f"""
                    SELECT p.construction_type AS label, COUNT(*) AS cnt
                    FROM stg_policy p JOIN dim_date d2 ON d2.date_key = p.date_key
                    WHERE 1 = 1{policy_where} GROUP BY p.construction_type ORDER BY COUNT(*) DESC
                    """
                ),
                policy_params,
            ).mappings().all()
            specific = {
                "total_insured_value": float(row["total_insured_value"]),
                "flood_zone_pct": round(float(row["flood_zone_pct"]), 1) if row["flood_zone_pct"] is not None else None,
                "construction_mix": [dict(r) for r in construction_mix],
            }

    quotes_requested = int(core["quotes_requested"])
    quotes_bound = int(core["quotes_bound"])
    policies_bound = int(core["policies_bound"])
    gwp = float(core["gwp"])
    claims_total = int(core["claims_total"])
    claims_approved = int(core["claims_approved"])
    claims_rejected = int(core["claims_rejected"])
    claims_paid = int(core["claims_paid"])
    claims_decided = claims_approved + claims_rejected + claims_paid
    incurred = float(core["incurred_amount"])
    payments_total = float(core["payments_total"])

    return {
        "entity_code": code,
        "entity_name": ENTITY_NAMES[code],
        "lob": lob,
        "filters": {"year": year, "quarter": quarter},
        "quotes": {
            "total": quotes_requested,
            "bound": quotes_bound,
            "pending": quotes_requested - quotes_bound,
            "conversion_rate_pct": round(quotes_bound / quotes_requested * 100, 1) if quotes_requested else None,
        },
        "policies": {
            "bound": policies_bound,
            "gwp": round(gwp, 2),
            "avg_premium": round(gwp / policies_bound, 2) if policies_bound else None,
        },
        "claims": {
            "pending": claims_total - claims_decided,
            "approved": claims_approved,
            "rejected": claims_rejected,
            "rejection_rate_pct": round(claims_rejected / claims_decided * 100, 1) if claims_decided else None,
            "incurred": round(incurred, 2),
        },
        "payments": {
            "paid_count": claims_paid,
            "pending_payment": claims_approved,
            "total_paid": round(payments_total, 2),
        },
        "loss_ratio_pct": round(incurred / gwp * 100, 1) if gwp else None,
        "specific": specific,
    }
