import json
from sqlalchemy import text
from common.db import entity_engine

engine = entity_engine("de")
with engine.connect() as conn:
    rows = conn.execute(
        text(
            """
            SELECT TOP 5 rule_failed, rule_detail, event_type, raw_payload
            FROM dq_rejects
            WHERE rule_failed IN ('sum_assured_positive', 'term_years_in_range')
            """
        )
    ).mappings().all()
    for r in rows:
        payload = json.loads(r["raw_payload"])
        print(r["rule_failed"], "|", r["rule_detail"])
        print("  source_system:", payload["source_system"], "| event_id:", payload["event_id"])
        print("  lob_detail:", payload["payload"].get("lob_detail"))
        print()
