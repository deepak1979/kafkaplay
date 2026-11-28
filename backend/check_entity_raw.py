from sqlalchemy import text
from common.db import entity_engine
from common.domain import ENTITY_LOB, ENTITY_NAMES

for code, lob in ENTITY_LOB.items():
    engine = entity_engine(code)
    with engine.connect() as conn:
        total = conn.execute(text("SELECT COUNT(*) FROM raw_events")).scalar()
        by_type = conn.execute(
            text("SELECT event_type, COUNT(*) AS cnt FROM raw_events GROUP BY event_type ORDER BY event_type")
        ).mappings().all()
        distinct_lob = conn.execute(text("SELECT DISTINCT lob FROM raw_events")).scalars().all()
    print(f"{ENTITY_NAMES[code]} ({code}, LOB={lob}): total={total}, lobs_seen={distinct_lob}")
    for row in by_type:
        print(f"   {row['event_type']}: {row['cnt']}")
