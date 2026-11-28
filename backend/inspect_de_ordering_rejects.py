import json
from sqlalchemy import text
from common.db import entity_engine

engine = entity_engine("de")
with engine.connect() as conn:
    rows = conn.execute(
        text("SELECT TOP 5 rule_detail, raw_payload FROM dq_rejects WHERE rule_failed = 'policy_must_exist'")
    ).mappings().all()
    for r in rows:
        payload = json.loads(r["raw_payload"])
        policy_id = payload["payload"]["policy_id"]
        exists_now = conn.execute(text("SELECT 1 FROM stg_policy WHERE policy_id = :id"), {"id": policy_id}).first()
        print(f"policy_id {policy_id} -> exists in stg_policy NOW: {bool(exists_now)}")
