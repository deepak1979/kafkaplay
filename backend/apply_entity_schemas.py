"""Applies the shared dq_rejects schema and each entity's own LOB-specific confirmed
(stg_*) schema to its database.
"""
import re

from dotenv import load_dotenv
from sqlalchemy import text

from common.db import entity_engine

load_dotenv()

LOB_SCHEMA_FILE = {"uk": "schema_confirmed_uk.sql", "de": "schema_confirmed_de.sql", "be": "schema_confirmed_be.sql"}


def is_comment_only(block: str) -> bool:
    lines = [ln.strip() for ln in block.splitlines() if ln.strip()]
    return all(ln.startswith("--") for ln in lines)


def statements_from(path: str) -> list[str]:
    with open(path, "r", encoding="utf-8") as f:
        sql = f.read()
    return [s.strip() for s in re.split(r"\n\s*\n", sql) if s.strip() and not is_comment_only(s)]


shared_statements = statements_from("schema_dq_rejects.sql")

for code, fname in LOB_SCHEMA_FILE.items():
    engine = entity_engine(code)
    own_statements = statements_from(fname)
    with engine.begin() as conn:
        for stmt in shared_statements + own_statements:
            conn.execute(text(stmt))
    print(f"Applied dq_rejects + {fname} to entity '{code}'")

print("Confirmed layer schemas applied to all 3 entity databases.")
