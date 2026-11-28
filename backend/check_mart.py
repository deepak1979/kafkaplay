from sqlalchemy import text
from common.db import engine

with engine.connect() as conn:
    print("dim_date rows:", conn.execute(text("SELECT COUNT(*) FROM dim_date")).scalar())
    print("dim_lob rows:", conn.execute(text("SELECT * FROM dim_lob")).mappings().all())
    print("sample dim_date:", dict(conn.execute(text("SELECT TOP 1 * FROM dim_date WHERE full_date = CAST(GETUTCDATE() AS DATE)")).mappings().first() or {}))
