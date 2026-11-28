# Kafkaplay — Insurance Event Streaming Demo

Demonstrates a 3-layer, Kafka-driven insurance value chain with governed, schema-registered
events landing in SQL Server, viewed through an Angular dashboard.

```
Angular (4200) -> Front Office API (8050) -> Kafka (9092) -> Pricing Engine -> Kafka -> Policy Engine  -> SQL Server
                                                                                     -> Claims Engine  -> SQL Server
                        ^                                         |
                        |________________ read-only APIs __________|
Apicurio Schema Registry (8080) is used by every producer/consumer for schema validation
and embeds a schema ID in every message (Confluent wire format).
```

Layer 3 is split into two independent consumers: **Policy Engine** (consumes `quote-priced`,
binds policies) and **Claims Engine** (consumes `claim-submitted`, processes claims) - they used
to be one process but are now separate services with their own consumer groups, so the Kafka
Event Lineage trace shows `claims-engine` as the consumer for claim events instead of
`policy-engine`.

Lines of business: **liability**, **life**, **property**. Single source of truth for their
fields, event types, and topic names is `backend/common/domain.py`.

## Components and ports

| Component | How it runs | Port |
|---|---|---|
| SQL Server (`MSSQLSERVER` instance on `DESKTOP-F764FVS`) | Windows service, starts automatically | 1433 (default) |
| Kafka broker (KRaft, single node) | `kafka\start-kafka.ps1` | 9092 |
| Apicurio Registry (schema registry) | `java -jar apicurio\quarkus-run.jar` | 8080 |
| Front Office API (FastAPI) | `python -u -m uvicorn front_office.main:app --port 8050` | 8050 |
| Pricing Engine (Kafka consumer/producer) | `python -u -m pricing_engine.worker` | — (no HTTP) |
| Policy Engine (Kafka consumer/producer) | `python -u -m policy_engine.worker` | — (no HTTP) |
| Claims Engine (Kafka consumer/producer) | `python -u -m claims_engine.worker` | — (no HTTP) |
| Payment Engine (Kafka consumer/producer) | `python -u -m payment_engine.worker` | — (no HTTP) |
| Data Mart Loader (Kafka consumer, feeds the RT Operations DB tab) | `python -u -m datamart_loader.worker` | — (no HTTP) |
| Angular frontend | `npm start` in `frontend/` | 4200 |

## Day-to-day restart (everything already set up once)

Run these from `C:\Users\deepa\projects\Kafkaplay`, in order. Each one should be started as its
own background process (e.g. `Start-Process ... -NoNewWindow -RedirectStandardOutput ... -RedirectStandardError ...`
in PowerShell, or a separate terminal tab) — they're long-running.

```powershell
# 1. SQL Server - confirm the Windows service is running (it auto-starts, this is just a check)
Get-Service MSSQLSERVER

# 2. Kafka broker
cd kafka
.\start-kafka.ps1

# 3. Apicurio Registry - MUST use the Java 21 JDK, not the Java 17 that Kafka uses
cd ..\apicurio
& "C:\Program Files\Eclipse Adoptium\jdk-21.0.13.10002-hotspot\bin\java.exe" -jar quarkus-run.jar

# 3a. Apicurio's registry is in-memory (H2) - it forgets every schema on restart.
#     Re-register them any time you've restarted Apicurio:
cd ..\backend
.\.venv\Scripts\python.exe register_schemas.py

# 4. The five Python services (each in its own window/background process, from backend\)
.\.venv\Scripts\python.exe -u -m pricing_engine.worker
.\.venv\Scripts\python.exe -u -m policy_engine.worker
.\.venv\Scripts\python.exe -u -m claims_engine.worker
.\.venv\Scripts\python.exe -u -m payment_engine.worker
.\.venv\Scripts\python.exe -u -m datamart_loader.worker
.\.venv\Scripts\python.exe -u -m uvicorn front_office.main:app --port 8050

# 5. Angular frontend
cd ..\frontend
npm start
```

Then open **http://localhost:4200**.

Kafka's topics and SQL Server's data persist across restarts of their own processes (Kafka logs
to `kafka-logs\`, SQL Server is a normal database) — you don't need to recreate topics or re-run
the SQL schema unless you've wiped those directories/the database.

### Important: always use `python -u`

All three Python services buffer stdout when their output is redirected to a file. Without `-u`
you'll see an empty log for a long time even though the service is working fine. Always launch
them with `-u` (as shown above) when backgrounding them.

### Checking what's already running

```powershell
Get-CimInstance Win32_Process -Filter "Name='python.exe'" | Where-Object { $_.CommandLine -match "pricing_engine|policy_engine|claims_engine|front_office" } | Select-Object ProcessId, CommandLine
Get-Process java   # Kafka broker + Apicurio, if both are up you'll see two
```

If you ever see **two processes with the identical command line** for the same service, that's
a known quirk of `Start-Process` in this environment occasionally double-launching — kill the
extra one, it's not meaningful (both are harmless duplicates of the same correct code, but
having two consumers in one Kafka consumer group just splits partitions unnecessarily).

### A freshly (re)started consumer can look stuck for ~20-30 seconds

That's normal Kafka consumer-group-join/rebalance settling time, not a bug. If a quote/claim you
just submitted doesn't show up immediately after restarting `pricing_engine`/`policy_engine`,
wait a bit longer before assuming something's wrong — check `GET /api/events` or query
`kafka_event_log` directly if you want to confirm it actually processed.

## First-time setup from scratch (only if you're rebuilding this on a new machine)

```powershell
# Backend Python environment
cd backend
py -3 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt

# SQL Server: create the Kafkaplay database + tables
.\.venv\Scripts\python.exe init_db.py
.\.venv\Scripts\python.exe apply_schema.py schema_insurance.sql

# Kafka: create the 15 governed topics + their 15 DLQ topics (see kafka\run-tool.ps1 usage
# in the project history for the exact topic list, pattern insurance.<lob>.<event>.v1[.dlq])

# Schemas: generate the 15 JSON Schema files from backend/common/domain.py, then register
# them with Apicurio (Apicurio must already be running - see "Day-to-day restart" above)
.\.venv\Scripts\python.exe generate_schemas.py
.\.venv\Scripts\python.exe register_schemas.py

# Frontend
cd ..\frontend
npm install
```

## Project layout

```
Kafkaplay/
  kafka/                  Local Apache Kafka 4.4.0 (KRaft mode), custom PowerShell launchers
  apicurio/               Apicurio Registry 3.3.6 (schema registry), extracted tarball
  schemas/                15 generated JSON Schema files (one per LOB x event type)
  backend/
    common/
      domain.py           LOBs, event types, topic naming - single source of truth
      kafka_io.py          Schema-registry-aware producer/consumer helpers (+ DLQ routing)
      db.py                 SQLAlchemy engine + kafka_event_log audit writer
      rating.py              Per-LOB premium rating rules (illustrative, not actuarial)
    front_office/main.py    Layer 1 - FastAPI: quote/claim intake + read APIs for the UI
    pricing_engine/worker.py Layer 2 - rates quotes, persists them, publishes quote-priced
    policy_engine/worker.py  Layer 3 - binds policies, persists them, publishes policy-bound
    claims_engine/worker.py  Layer 3 - processes claims, persists them, publishes claim-processed
    datamart_loader/worker.py Feeds the dimensional data mart in real time (see below)
    front_office/mart.py     Read API over the data mart for the RT Operations DB tab
    schema_datamart.sql      Dimensional schema: dim_date, dim_lob, 3 fact tables, rollup
    schema_insurance.sql     SQL Server schema (spine tables + per-LOB detail + event log)
    generate_schemas.py      Generates the 15 JSON Schema files from common/domain.py
    register_schemas.py      Registers them with Apicurio via its Confluent-compatible API
  frontend/               Angular 18 dashboard (New Quote / New Claim forms, live tables,
                          Kafka event lineage trace)
```

## What "governed" means here

- Every event is validated against a registered JSON Schema before it's allowed on the wire.
- Every message carries its schema ID in its first 5 bytes (Confluent wire format) - visible in
  the UI's lineage trace and in the `kafka_event_log` table's `schema_id` column.
- Each of the 15 topics has its own DLQ (`<topic>.dlq`); both Python services route
  unparseable/invalid messages and processing failures there instead of crashing or silently
  dropping them.
- `kafka_event_log` is an independent audit trail: every consumer logs every event it handles
  (topic, partition, offset, schema ID, consuming service, full payload) regardless of what it
  also does to its own business tables - this is what lets you trace a quote all the way through
  pricing and binding, or a claim through submission and processing.

## RT Operations DB (real-time dimensional data mart)

A dedicated service, `datamart_loader`, consumes the same 15 governed topics everything
else does and feeds a small star schema kept separate from the OLTP tables:

- `dim_date` (a real calendar dimension, 2024-2028) and `dim_lob` (liability/life/property)
- `fact_quote`, `fact_policy`, `fact_claim` - one row per entity, upserted as its status
  changes (requested -> priced -> bound, submitted -> approved/rejected)
- `dm_agg_summary` - a pre-aggregated rollup (date x LOB x entity type x status -> count/sum),
  refreshed incrementally after every event. This is what the cockpit actually reads - every
  KPI on the RT Operations DB tab comes from this stored, reusable table, not from a
  recomputed-on-the-fly query over raw facts.

The Angular tab polls `GET /api/mart/kpis` and `GET /api/mart/gwp-by-lob` every 2 seconds
(only while that tab is open), filterable by LOB / year / quarter, so new activity shows up
within a couple of seconds without a page reload - this is the "real-time cockpit" for running
the demo live.

On first run, `datamart_loader` deliberately starts from the earliest offset on its own
consumer group (`datamart-loader`) rather than skipping to latest like claims-engine did -
every handler is an idempotent upsert, so replaying full history safely backfills the mart
from everything that happened before the service existed, then it stays live from there.

## Entity confirmation layer (step 2)

A second process per entity, `entity_confirmation/worker.py <uk|de|be>`, subscribes to the
same 5 topics `entity_landing` does (its own independent consumer group - it does not read
from the raw table, it's a second independent consumer of the same Kafka topics) and applies
DQ rules from `common/dq_rules.py`: business-sense checks the JSON Schema can't express
(`coverage_limit > 0`, `deductible < coverage_limit`, `sum_assured > 0`, `term_years` in
1-40, `property_value > 0`, `claim_amount > 0`, `incident_date` not in the future,
`approved_amount <= claim_amount`) plus referential checks against what's already confirmed
in that entity's own staging tables (a claim's `policy_id` must exist in `stg_policy`, a
policy's `quote_id` must exist in `stg_quote`). Passing events are upserted into entity-
specific, fully-typed `stg_quote` / `stg_policy` / `stg_claim` tables (`schema_confirmed_uk/
de/be.sql`); failing events go to `dq_rejects` (`schema_dq_rejects.sql`), one row per rule
violated, and are NOT applied to the confirmed tables.

**Real finding from first run**: UK and Belgium confirmed 100% clean. Germany had one
malformed quote reach Kafka with `sum_assured=0, term_years=0` (almost certainly a blank/
zero-filled form submission that passed JSON Schema validation, since schema only checks
type, not business sense) - correctly rejected by `sum_assured_positive`/`term_years_in_range`.
Because confirmation refuses to build on an unconfirmed parent, this ALSO correctly cascaded
to reject that quote's policy-bound event (`quote_must_exist`) and all 31 claims ever
submitted against that policy (`policy_must_exist`/`claim_must_exist`) - a genuine, working
demonstration of referential-integrity protection, not a bug. The bad quote still exists in
the OLTP `quote`/`policy` tables (that pipeline has no such DQ gate) - only the confirmed
layer correctly refused it.

## Data product governance (schemas + topics as governed assets)

Two real, verified facts corrected/established this step:
- **Topic retention**: `log.retention.hours=168` in `kafka/config/server.properties` -> 7 days,
  applies to all topics (no per-topic override).
- **Apicurio compatibility mode was `NONE`** (not enforced at all, despite an earlier
  assumption that it was `BACKWARD`) - fixed by `PUT /apis/ccompat/v7/config` with
  `{"compatibility": "BACKWARD"}`, confirmed now actually enforced globally.

`backend/common/data_product_catalog.py` is the single source of truth for governance
metadata, one entry per (lob, event_type) / topic: business owner (tied to the owning entity -
UK/liability, Germany/life, Belgium/property), technical owner (the producing service),
domain, classification (Confidential for `quote-requested`, which carries direct customer PII;
Internal for everything else, which only references parties by UUID), PII field list, which DQ
rules apply (cross-referencing `common/dq_rules.py`), compatibility mode, and retention.

Pushed two places from that one source, so they can't drift independently:
- **Apicurio** (`push_apicurio_metadata.py`) - via the native v3 API (`PUT /apis/registry/v3/
  groups/default/artifacts/{subject}`), which supports `name`/`description`/`labels` but isn't
  exposed through the Confluent-compat API we use for day-to-day schema registration.
- **`data_product_catalog` table** (`schema_data_product_catalog.sql` +
  `seed_data_product_catalog.py`) in the main `Kafkaplay` database - a lightweight, queryable
  data-product registry. A full catalog tool (DataHub/OpenMetadata/Atlas) would be the "real"
  answer for lineage/discovery at larger scale, but is unwarranted infrastructure here.

## Payment - the 4th interconnected domain (Claim -> Payment, mirroring Quote -> Policy)

Claim's lifecycle now mirrors Quote's exactly: `submitted -> approved/rejected -> paid` (approved
only), the same shape as `requested -> priced -> bound`. A new `claim-paid` event type was added
to `common/domain.py`'s `EVENT_TYPES`, which every layer in this codebase derives its topic
lists from - so this one change rippled out to 3 new topics per LOB (9 total incl. DLQs), 15
total governed topics, a new JSON Schema, and automatic subscription by every existing consumer
that iterates `EVENT_TYPES` (`entity_landing`, `entity_confirmation`, `datamart_loader`).

A new service, **`payment_engine`**, consumes `claim-processed` (all 3 LOBs) - every approved
claim gets paid (no payment-failure simulation; "all approved claims are paid" is the explicit
model), writes to a new `payment` table, and updates `claim.status = 'paid'`. Rejected claims are
still logged (filling a real gap - nothing previously consumed `claim-processed` in the main
pipeline, so this is also the first time that event appears in the Operations tab's lineage
trace at all) but get no payment. **Idempotency guard**: checks for an existing payment by
`claim_id` before inserting, since Kafka is at-least-once and a redelivered message must never
double-pay a claim - this is the one domain in the whole system where that correctness property
genuinely matters.

This rippled through every layer already built:
- **Main OLTP**: `payment` table, `GET /api/payments`, a Payments card in the Operations tab
  (with its own lineage trace link).
- **Entity confirmation (UK/DE/BE)**: `stg_payment` (identical shape across entities, like
  `dq_rejects`), `gold_daily_summary` gained `claims_paid`/`payments_total` columns, refreshed
  the same incremental way as every other metric there. A new DQ rule,
  `validate_claim_paid` (amount > 0, amount <= the claim's approved_amount, claim must be
  approved, claim must exist - referential, retried before quarantine).
- **Main data mart**: `fact_payment`, `datamart_loader` updates `fact_claim.status` to `'paid'`
  too, `dm_agg_summary`'s existing `claim` bucket naturally gains a `'paid'` status row (no
  schema change needed there - it already groups by whatever status a row currently holds).
- **RT Operations DB tab + all 3 entity dashboards**: a new Payments KPI card (paid count,
  pending payment, total paid).
- **Governance catalog**: a new entry per LOB (owner = `payment-engine`, DQ rules, description),
  pushed to both Apicurio and `data_product_catalog`.

**A real correctness bug caught and fixed before this ran at all**: the "incurred" amount
calculation in both `datamart_loader` and `entity_confirmation`'s `refresh_gold()` only summed
claims `WHERE status = 'approved'` - once a claim moves to `'paid'`, it would have silently
dropped out of the incurred-loss total entirely. Fixed to sum `WHERE status IN ('approved',
'paid')` in both places before the first payment was ever processed.

**Verified end-to-end**, including the full historical backfill (every already-approved claim
across all 3 LOBs correctly got paid retroactively) and a fresh live claim (submitted -> approved
-> paid in real time, with the Operations tab's lineage trace now showing `claims-engine`
consuming `claim-submitted` *and* `payment-engine` consuming `claim-processed` - genuine lineage
from topic to process, across all 4 domains). One real discrepancy surfaced and was traced, not
hand-waved: 23 of Germany's claim-paid events were correctly quarantined (`claim_must_exist`) -
every one traced back to the same single bad quote from the earlier confirmation-layer story,
whose entire downstream chain (including these payments) correctly never got confirmed.

## Entity dashboards (first UI for the entity data/analytics track)

Three new Angular tabs - **UK Entity (Liability)**, **Germany Entity (Life)**, **Belgium
Entity (Property)** - the first UI exposed for the whole raw -> confirmed -> gold track built
earlier. Each reads ONLY its own entity database (`front_office/entity_dashboards.py`,
`GET /api/entities/{code}/kpis`), polling every 2s like the main RT Operations DB tab.

Core KPIs (quotes/policies/GWP/claims/loss ratio) are the same shape across all three for
comparability - sourced from `gold_daily_summary`, same as the main mart. The "specific"
section per entity is genuinely tailored to its LOB, pulled from that entity's own LOB-specific
confirmed columns (`stg_policy`):
- **UK (liability)**: avg coverage limit, occurrence vs claims-made mix, top industry classes
- **Germany (life)**: total sum assured in-force, avg policy term, smoker %
- **Belgium (property)**: total insured value, flood zone exposure %, construction type mix

## Self-describing events + a standalone catalog API

Two follow-ups to the governance work above, so a consuming application or governance tool
doesn't need registry/catalog access just to get the basics:

- **Every envelope now carries `data_classification`** directly (`common/domain.py`
  `CLASSIFICATION`, embedded by `common/kafka_io.py new_envelope()`) - `Confidential` for
  `quote-requested` (direct customer PII), `Internal` for everything else. Zero extra lookups:
  any consumer reading a message already knows whether it's sensitive. Added as an **optional**
  envelope field (not in `required`) specifically to stay compatible with older messages that
  don't have it.
- **`GET /api/catalog/topics` and `/api/catalog/topics/{topic}`** (`front_office/catalog.py`) -
  a standalone, documented contract for third-party consumers: full governance info (owner,
  classification, PII fields, DQ rules, retention) in one self-contained call, served straight
  from our own `data_product_catalog` table. Deliberately separate from `/api/schemas` (which
  proxies Apicurio for our own Angular UI) and has no dependency on Apicurio being up.

**A real bug surfaced correcting this**: Apicurio 3.3.6's BACKWARD compatibility check for JSON
Schema is broken in this build - verified it rejects a schema compared against an *identical*
copy of itself with `"could not determine version"` (HTTP 422) via the `/compatibility` endpoint
directly, so it wasn't our new field. Reverted compatibility to `NONE` (with the user's explicit
approval, since the harness correctly flagged weakening a control we'd deliberately set earlier)
to restore schema registration; `data_product_catalog.COMPATIBILITY_MODE` now honestly says
`NONE` rather than the `BACKWARD` claimed briefly in this doc and in Apicurio's own labels for a
short window - both re-pushed with the correction.

## Entity gold/transform layer (step 3)

Each entity database also has a `dim_date` (same calendar as the main mart, replicated per
entity) and a `gold_daily_summary` table - one row per day, with quotes requested/bound,
policies bound, GWP, claims submitted/approved/rejected, and incurred amount. Built FROM the
confirmed (`stg_*`) tables, never from Kafka directly - this is the layer where "transform"
in the classical sense happens, on top of data that's already DQ-clean.

There's no Kafka stream of "a SQL row changed," so refreshing this is done incrementally
inside `entity_confirmation/worker.py` itself: right after a successful `stg_*` upsert, it
recomputes `gold_daily_summary` scoped to just the affected date (cheap, always-correct full
recompute for that one day, same pattern as the main mart's `dm_agg_summary`). A one-off
`backfill_gold.py` seeded it from history that the confirmation consumer group had already
moved past.

**A real bug surfaced and got fixed while building this**: a quote submitted right after
restarting the confirmation workers got permanently stuck at `status='requested'` - its
`quote-priced`/`policy-bound` events were processed ~14 seconds before the `quote-requested`
event had been confirmed (consumer-group rebalance settling + no cross-topic ordering
guarantee in Kafka), got rejected with `quote_must_exist`, and - since nothing retried -
stayed wrong forever. Fixed by adding a short retry (0.3s/0.8s/2.0s) in
`entity_confirmation/worker.py` specifically for the 3 referential rules in
`common/dq_rules.RETRYABLE_RULES` (business-rule failures are never retried - they'll never
resolve themselves). Verified the fix on a fresh quote (confirmed straight through, zero
rejects) and manually remediated the one quote that got stuck before the fix, via
`remediate_stuck_quote.py` - replayed its events from the raw layer and marked the original
`dq_rejects` rows `resolved` rather than deleting them.

## Multi-entity raw landing layer (step 1 of a separate data/analytics track)

Three legal entities - **UK**, **Germany**, **Belgium** - each own exactly one LOB
(`common/domain.py`'s `ENTITY_LOB`: UK=liability, Germany=life, Belgium=property) and each
get their own SQL Server database (`Kafkaplay_Entity_UK` / `_DE` / `_BE`), set up via
`init_entity_dbs.py` + `schema_entity_raw.sql`. A dedicated consumer process per entity
(`entity_landing/worker.py <uk|de|be>`) subscribes ONLY to its own LOB's 5 topics and lands
every event, untouched, into that database's `raw_events` table (append-only, `event_id` as a
unique natural key so re-landing on restart is a no-op). This is deliberately just the raw/
bronze layer - no transformation, modeling, or UI yet; later steps (silver/gold, cross-entity
reporting) build on top once this is proven out. Start with:
```powershell
.\.venv\Scripts\python.exe -u -m entity_landing.worker uk
.\.venv\Scripts\python.exe -u -m entity_landing.worker de
.\.venv\Scripts\python.exe -u -m entity_landing.worker be
.\.venv\Scripts\python.exe -u -m entity_confirmation.worker uk
.\.venv\Scripts\python.exe -u -m entity_confirmation.worker de
.\.venv\Scripts\python.exe -u -m entity_confirmation.worker be
```

## Known leftovers (harmless, not part of this demo)

- `kafkaplay-events` Kafka topic and `kafka_events` SQL table - from an earlier generic
  telemetry smoke test, before the insurance domain was built. Unused by anything above.
- Various `bore`/`ngrok`/`serveo`/`cloudflared` files and logs at the project root - from an
  earlier, abandoned attempt to tunnel this Kafka broker to a cloud Databricks workspace. Not
  used by this demo; safe to delete if you want to tidy the folder.
