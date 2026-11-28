from sqlalchemy import text
from common.db import entity_engine
from common.domain import ENTITY_LOB, ENTITY_NAMES

for code, lob in ENTITY_LOB.items():
    engine = entity_engine(code)
    with engine.connect() as conn:
        quotes = conn.execute(text("SELECT COUNT(*) FROM stg_quote")).scalar()
        policies = conn.execute(text("SELECT COUNT(*) FROM stg_policy")).scalar()
        claims = conn.execute(text("SELECT COUNT(*) FROM stg_claim")).scalar()
        rejects = conn.execute(text("SELECT COUNT(*) FROM dq_rejects")).scalar()
        reject_rules = conn.execute(
            text("SELECT rule_failed, COUNT(*) cnt FROM dq_rejects GROUP BY rule_failed ORDER BY cnt DESC")
        ).mappings().all()
    print(f"{ENTITY_NAMES[code]} ({code}): stg_quote={quotes} stg_policy={policies} stg_claim={claims} dq_rejects={rejects}")
    for r in reject_rules:
        print(f"   reject rule '{r['rule_failed']}': {r['cnt']}")
