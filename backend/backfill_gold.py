"""One-off: refreshes gold_daily_summary for every date_key already present in each
entity's confirmed (stg_*) tables. Needed because entity_confirmation's Kafka
consumer groups have already committed past this history, so they won't replay it
themselves - this does for the gold layer what their initial backfill did for stg_*.
"""
from sqlalchemy import text

from common.db import entity_engine
from common.domain import ENTITY_LOB
from entity_confirmation.worker import refresh_gold

for code, lob in ENTITY_LOB.items():
    engine = entity_engine(code)
    with engine.begin() as conn:
        date_keys = conn.execute(
            text(
                """
                SELECT date_key FROM stg_quote
                UNION SELECT date_key FROM stg_policy
                UNION SELECT date_key FROM stg_claim
                """
            )
        ).scalars().all()
        for dk in date_keys:
            refresh_gold(conn, dk, code, lob)
    print(f"Backfilled gold_daily_summary for entity '{code}': {len(date_keys)} date(s)")
