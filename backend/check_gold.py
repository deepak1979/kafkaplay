from sqlalchemy import text
from common.db import entity_engine
from common.domain import ENTITY_LOB, ENTITY_NAMES

for code, lob in ENTITY_LOB.items():
    engine = entity_engine(code)
    with engine.connect() as conn:
        gold = conn.execute(text("SELECT * FROM gold_daily_summary")).mappings().all()
        stg_quotes = conn.execute(text("SELECT COUNT(*) FROM stg_quote")).scalar()
        stg_bound_quotes = conn.execute(text("SELECT COUNT(*) FROM stg_quote WHERE status='bound'")).scalar()
        stg_policies = conn.execute(text("SELECT COUNT(*) FROM stg_policy")).scalar()
        stg_gwp = conn.execute(text("SELECT ISNULL(SUM(premium_amount),0) FROM stg_policy")).scalar()
        stg_claims_approved = conn.execute(text("SELECT COUNT(*) FROM stg_claim WHERE status='approved'")).scalar()
        stg_claims_rejected = conn.execute(text("SELECT COUNT(*) FROM stg_claim WHERE status='rejected'")).scalar()

    gold_quotes = sum(r["quotes_requested"] for r in gold)
    gold_bound = sum(r["quotes_bound"] for r in gold)
    gold_policies = sum(r["policies_bound"] for r in gold)
    gold_gwp = sum(float(r["gwp"]) for r in gold)
    gold_approved = sum(r["claims_approved"] for r in gold)
    gold_rejected = sum(r["claims_rejected"] for r in gold)

    print(f"{ENTITY_NAMES[code]} ({code}): {len(gold)} day-row(s) in gold_daily_summary")
    print(f"  quotes_requested: gold={gold_quotes} stg={stg_quotes} {'OK' if gold_quotes==stg_quotes else 'MISMATCH'}")
    print(f"  quotes_bound:     gold={gold_bound} stg={stg_bound_quotes} {'OK' if gold_bound==stg_bound_quotes else 'MISMATCH'}")
    print(f"  policies_bound:   gold={gold_policies} stg={stg_policies} {'OK' if gold_policies==stg_policies else 'MISMATCH'}")
    print(f"  gwp:              gold={gold_gwp} stg={float(stg_gwp)} {'OK' if abs(gold_gwp-float(stg_gwp))<0.01 else 'MISMATCH'}")
    print(f"  claims_approved:  gold={gold_approved} stg={stg_claims_approved} {'OK' if gold_approved==stg_claims_approved else 'MISMATCH'}")
    print(f"  claims_rejected:  gold={gold_rejected} stg={stg_claims_rejected} {'OK' if gold_rejected==stg_claims_rejected else 'MISMATCH'}")
