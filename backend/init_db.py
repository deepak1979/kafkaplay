"""One-off setup: create the Kafkaplay database and the events table."""
import os
import pyodbc
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()

master_url = os.environ["MASTER_DATABASE_URL"]
db_url = os.environ["DATABASE_URL"]

master_engine = create_engine(master_url, pool_pre_ping=True, isolation_level="AUTOCOMMIT")
with master_engine.connect() as conn:
    exists = conn.execute(
        text("SELECT 1 FROM sys.databases WHERE name = :name"), {"name": "Kafkaplay"}
    ).fetchone()
    if not exists:
        conn.execute(text("CREATE DATABASE Kafkaplay"))
        print("Created database Kafkaplay")
    else:
        print("Database Kafkaplay already exists")

engine = create_engine(db_url, pool_pre_ping=True)
with engine.begin() as conn:
    conn.execute(
        text(
            """
            IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'kafka_events')
            CREATE TABLE kafka_events (
                id BIGINT IDENTITY(1,1) PRIMARY KEY,
                event_id UNIQUEIDENTIFIER NOT NULL,
                device_id VARCHAR(50) NOT NULL,
                event_type VARCHAR(50) NOT NULL,
                value FLOAT NOT NULL,
                event_time DATETIME2 NOT NULL,
                kafka_partition INT NOT NULL,
                kafka_offset BIGINT NOT NULL,
                ingested_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
            )
            """
        )
    )
    conn.execute(
        text(
            """
            IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_kafka_events_event_time')
            CREATE INDEX IX_kafka_events_event_time ON kafka_events(event_time DESC)
            """
        )
    )
print("Schema ready: kafka_events")
