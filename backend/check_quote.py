import sys
from sqlalchemy import text
from common.db import engine

qid = sys.argv[1]
with engine.connect() as conn:
    row = conn.execute(text("SELECT * FROM quote WHERE quote_id = :qid"), {"qid": qid}).mappings().first()
    print("quote row:", dict(row) if row else None)
    rows = conn.execute(
        text("SELECT * FROM kafka_event_log WHERE correlation_id = :qid ORDER BY id"), {"qid": qid}
    ).mappings().all()
    for r in rows:
        print("event:", dict(r))
