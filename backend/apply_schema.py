"""Applies schema_insurance.sql against the Kafkaplay database."""
import os
import re
import sys

from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()

path = sys.argv[1] if len(sys.argv) > 1 else "schema_insurance.sql"
with open(path, "r", encoding="utf-8") as f:
    sql = f.read()

# Split on statement boundaries: each IF NOT EXISTS / CREATE TABLE block is self-contained,
# split on blank lines between top-level statements.
def is_comment_only(block: str) -> bool:
    lines = [ln.strip() for ln in block.splitlines() if ln.strip()]
    return all(ln.startswith("--") for ln in lines)

statements = [s.strip() for s in re.split(r"\n\s*\n", sql) if s.strip() and not is_comment_only(s)]

engine = create_engine(os.environ["DATABASE_URL"], pool_pre_ping=True)
with engine.begin() as conn:
    for stmt in statements:
        conn.execute(text(stmt))
        first_line = stmt.splitlines()[0][:80]
        print("OK:", first_line)
print(f"Applied {len(statements)} statements from {path}")
