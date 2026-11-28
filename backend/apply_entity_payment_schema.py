"""Applies the stg_payment + gold_daily_summary payment-column additions to all 3
entity databases. Identical across all three (payment shape isn't LOB-specific).
"""
import re

from dotenv import load_dotenv
from sqlalchemy import text

from common.db import entity_engine
from common.domain import ENTITY_LOB

load_dotenv()


def is_comment_only(block: str) -> bool:
    lines = [ln.strip() for ln in block.splitlines() if ln.strip()]
    return all(ln.startswith("--") for ln in lines)


with open("schema_entity_payment.sql", "r", encoding="utf-8") as f:
    sql = f.read()

statements = [s.strip() for s in re.split(r"\n\s*\n", sql) if s.strip() and not is_comment_only(s)]

for code in ENTITY_LOB:
    engine = entity_engine(code)
    with engine.begin() as conn:
        for stmt in statements:
            conn.execute(text(stmt))
    print(f"Applied payment-domain schema to entity '{code}'")

print("Payment-domain schema applied to all 3 entity databases.")
