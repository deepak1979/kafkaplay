"""Fabricated (never real) data generators for batch demo data: new customers,
brokers, and per-LOB quote/claim detail payloads, all plausible-looking but synthetic.
"""
import random

from faker import Faker

from .rating import CONSTRUCTION_MULTIPLIER, INDUSTRY_MULTIPLIER

fake = Faker()


def fresh_customer(lob: str) -> dict:
    customer = {
        "full_name": fake.name(),
        "email": fake.unique.email(),
        "phone": fake.phone_number(),
    }
    if lob == "life":
        customer["date_of_birth"] = fake.date_of_birth(minimum_age=21, maximum_age=70).isoformat()
    return customer


def maybe_broker() -> dict | None:
    if random.random() < 0.4:
        return {"full_name": fake.name(), "email": fake.unique.email()}
    return None


def random_lob_detail(lob: str) -> dict:
    if lob == "liability":
        return {
            "coverage_limit": random.choice([250_000, 500_000, 750_000, 1_000_000, 2_000_000]),
            "occurrence_type": random.choice(["occurrence", "claims-made"]),
            "deductible": random.choice([1_000, 2_500, 5_000, 10_000]),
            "industry_class": random.choice(list(INDUSTRY_MULTIPLIER.keys())),
        }
    if lob == "life":
        return {
            "sum_assured": random.choice([100_000, 250_000, 500_000, 750_000, 1_000_000]),
            "term_years": random.choice([10, 15, 20, 25, 30]),
            "smoker": random.random() < 0.2,
            "beneficiary_name": fake.name(),
        }
    if lob == "property":
        return {
            "property_address": fake.address().replace("\n", ", "),
            "property_value": random.choice([200_000, 350_000, 500_000, 650_000, 900_000]),
            "construction_type": random.choice(list(CONSTRUCTION_MULTIPLIER.keys())),
            "flood_zone": random.random() < 0.25,
        }
    raise ValueError(lob)


def random_claim_amount() -> float:
    # Deliberately spans the $50k auto-approve threshold so batches produce both
    # approved and rejected claims, not just one outcome.
    return round(random.uniform(1_000, 65_000), 2)


def random_incident_date() -> str:
    return fake.date_between(start_date="-90d", end_date="today").isoformat()


def random_claim_description() -> str:
    return fake.sentence(nb_words=10)
