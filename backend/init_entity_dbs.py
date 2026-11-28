"""One-off setup: creates the 3 entity databases (one per legal entity: UK/DE/BE)
and applies the raw landing layer schema to each.
"""
import os
import re

from dotenv import load_dotenv
from sqlalchemy import create_engine, text

from common.domain import ENTITY_LOB, ENTITY_NAMES

load_dotenv()

DB_NAMES = {"uk": "Kafkaplay_Entity_UK", "de": "Kafkaplay_Entity_DE", "be": "Kafkaplay_Entity_BE"}

master_engine = create_engine(os.environ["MASTER_DATABASE_URL"], pool_pre_ping=True, isolation_level="AUTOCOMMIT")
with master_engine.connect() as conn:
    for code, db_name in DB_NAMES.items():
        exists = conn.execute(text("SELECT 1 FROM sys.databases WHERE name = :name"), {"name": db_name}).fetchone()
        if not exists:
            conn.execute(text(f"CREATE DATABASE {db_name}"))
            print(f"Created database {db_name} ({ENTITY_NAMES[code]}, LOB={ENTITY_LOB[code]})")
        else:
            print(f"Database {db_name} already exists")

with open("schema_entity_raw.sql", "r", encoding="utf-8") as f:
    sql = f.read()


def is_comment_only(block: str) -> bool:
    lines = [ln.strip() for ln in block.splitlines() if ln.strip()]
    return all(ln.startswith("--") for ln in lines)


statements = [s.strip() for s in re.split(r"\n\s*\n", sql) if s.strip() and not is_comment_only(s)]

for code in DB_NAMES:
    env_key = f"ENTITY_{code.upper()}_DATABASE_URL"
    engine = create_engine(os.environ[env_key], pool_pre_ping=True)
    with engine.begin() as conn:
        for stmt in statements:
            conn.execute(text(stmt))
    print(f"Applied raw-layer schema to {DB_NAMES[code]}")

print("Entity databases ready.")
