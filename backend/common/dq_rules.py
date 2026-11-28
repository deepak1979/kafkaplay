"""Data-quality rules for the confirmation layer: business-sense checks the JSON
Schema validation at the Kafka layer cannot express (type-correct isn't the same as
sensible), plus referential-integrity checks against what's already confirmed in
this entity's own staging tables. Each rule function returns a list of
(rule_name, detail) failures - empty means the event passes.
"""
from datetime import date

from sqlalchemy import text


def validate_lob_detail(lob: str, detail: dict) -> list[tuple[str, str]]:
    failures = []
    if lob == "liability":
        if detail["coverage_limit"] <= 0:
            failures.append(("coverage_limit_positive", f"coverage_limit {detail['coverage_limit']} must be > 0"))
        if detail["deductible"] < 0:
            failures.append(("deductible_non_negative", f"deductible {detail['deductible']} must be >= 0"))
        if detail["deductible"] >= detail["coverage_limit"]:
            failures.append(
                (
                    "deductible_below_limit",
                    f"deductible {detail['deductible']} must be less than coverage_limit {detail['coverage_limit']}",
                )
            )
    elif lob == "life":
        if detail["sum_assured"] <= 0:
            failures.append(("sum_assured_positive", f"sum_assured {detail['sum_assured']} must be > 0"))
        if not (1 <= detail["term_years"] <= 40):
            failures.append(("term_years_in_range", f"term_years {detail['term_years']} must be between 1 and 40"))
    elif lob == "property":
        if detail["property_value"] <= 0:
            failures.append(("property_value_positive", f"property_value {detail['property_value']} must be > 0"))
    return failures


def validate_quote_requested(payload: dict, lob: str, conn) -> list[tuple[str, str]]:
    return validate_lob_detail(lob, payload["lob_detail"])


def validate_quote_priced(payload: dict, lob: str, conn) -> list[tuple[str, str]]:
    failures = []
    if payload["premium_amount"] <= 0:
        failures.append(("premium_amount_positive", f"premium_amount {payload['premium_amount']} must be > 0"))
    exists = conn.execute(text("SELECT 1 FROM stg_quote WHERE quote_id = :id"), {"id": payload["quote_id"]}).first()
    if not exists:
        failures.append(("quote_must_exist", f"quote_id {payload['quote_id']} not yet confirmed in stg_quote"))
    return failures


def validate_policy_bound(payload: dict, lob: str, conn) -> list[tuple[str, str]]:
    failures = []
    if payload["premium_amount"] <= 0:
        failures.append(("premium_amount_positive", f"premium_amount {payload['premium_amount']} must be > 0"))
    if payload["effective_date"] > payload["expiry_date"]:
        failures.append(("effective_before_expiry", "effective_date must not be after expiry_date"))
    exists = conn.execute(text("SELECT 1 FROM stg_quote WHERE quote_id = :id"), {"id": payload["quote_id"]}).first()
    if not exists:
        failures.append(("quote_must_exist", f"quote_id {payload['quote_id']} not yet confirmed in stg_quote"))
    return failures


def validate_claim_submitted(payload: dict, lob: str, conn) -> list[tuple[str, str]]:
    failures = []
    if payload["claim_amount"] <= 0:
        failures.append(("claim_amount_positive", f"claim_amount {payload['claim_amount']} must be > 0"))
    incident_date = payload.get("incident_date")
    if incident_date and date.fromisoformat(incident_date) > date.today():
        failures.append(("incident_date_not_future", f"incident_date {incident_date} is in the future"))
    exists = conn.execute(text("SELECT 1 FROM stg_policy WHERE policy_id = :id"), {"id": payload["policy_id"]}).first()
    if not exists:
        failures.append(("policy_must_exist", f"policy_id {payload['policy_id']} not yet confirmed in stg_policy"))
    return failures


def validate_claim_processed(payload: dict, lob: str, conn) -> list[tuple[str, str]]:
    failures = []
    row = conn.execute(
        text("SELECT claim_amount FROM stg_claim WHERE claim_id = :id"), {"id": payload["claim_id"]}
    ).mappings().first()
    if not row:
        failures.append(("claim_must_exist", f"claim_id {payload['claim_id']} not yet confirmed in stg_claim"))
        return failures
    if payload["status"] == "approved":
        approved = payload.get("approved_amount")
        if approved is None or approved <= 0:
            failures.append(("approved_amount_positive", f"approved_amount {approved} must be > 0 when approved"))
        elif float(approved) > float(row["claim_amount"]):
            failures.append(
                (
                    "approved_amount_within_claim",
                    f"approved_amount {approved} exceeds claim_amount {row['claim_amount']}",
                )
            )
    return failures


def validate_claim_paid(payload: dict, lob: str, conn) -> list[tuple[str, str]]:
    failures = []
    if payload["amount"] <= 0:
        failures.append(("payment_amount_positive", f"amount {payload['amount']} must be > 0"))
    row = conn.execute(
        text("SELECT status, approved_amount FROM stg_claim WHERE claim_id = :id"), {"id": payload["claim_id"]}
    ).mappings().first()
    if not row:
        failures.append(("claim_must_exist", f"claim_id {payload['claim_id']} not yet confirmed in stg_claim"))
        return failures
    if row["status"] not in ("approved", "paid"):
        failures.append(("claim_must_be_approved", f"claim status is '{row['status']}', payment requires 'approved'"))
    elif row["approved_amount"] is not None and float(payload["amount"]) > float(row["approved_amount"]):
        failures.append(
            ("payment_within_approved", f"payment amount {payload['amount']} exceeds approved_amount {row['approved_amount']}")
        )
    return failures


# Referential ("parent not confirmed yet") failures are often transient - the parent
# event may simply not have been processed yet (Kafka gives no cross-topic ordering
# guarantee, and a consumer that's just restarted can lag behind a fast pipeline).
# Business-rule failures (bad values) are never transient - retrying them is pointless.
RETRYABLE_RULES = {"quote_must_exist", "policy_must_exist", "claim_must_exist"}


VALIDATORS = {
    "quote-requested": validate_quote_requested,
    "quote-priced": validate_quote_priced,
    "policy-bound": validate_policy_bound,
    "claim-submitted": validate_claim_submitted,
    "claim-processed": validate_claim_processed,
    "claim-paid": validate_claim_paid,
}
