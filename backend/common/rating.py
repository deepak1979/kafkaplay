"""Illustrative, simplified rating rules per line of business - not actuarial,
just enough to produce a plausible premium from the quote's lob_detail fields."""

INDUSTRY_MULTIPLIER = {
    "retail": 0.8,
    "construction": 1.6,
    "technology": 0.7,
    "manufacturing": 1.3,
    "hospitality": 1.1,
}

CONSTRUCTION_MULTIPLIER = {
    "frame": 1.0,
    "masonry": 0.85,
    "steel": 0.9,
    "mixed": 1.1,
}


def rate_liability(detail: dict) -> tuple[float, dict]:
    coverage_limit = float(detail["coverage_limit"])
    deductible = float(detail["deductible"])
    industry_mult = INDUSTRY_MULTIPLIER.get(detail["industry_class"].lower(), 1.0)
    base_rate = 0.01
    premium = max(100.0, coverage_limit * base_rate * industry_mult - deductible * 0.05)
    return round(premium, 2), {"base_rate": base_rate, "risk_score": industry_mult, "loadings": 0.0}


def rate_life(detail: dict) -> tuple[float, dict]:
    sum_assured = float(detail["sum_assured"])
    term_years = int(detail["term_years"])
    smoker_loading = 1.5 if detail["smoker"] else 1.0
    base_rate = 0.0008
    premium = max(50.0, sum_assured * base_rate * term_years * smoker_loading)
    return round(premium, 2), {"base_rate": base_rate, "risk_score": smoker_loading, "loadings": 0.0}


def rate_property(detail: dict) -> tuple[float, dict]:
    property_value = float(detail["property_value"])
    construction_mult = CONSTRUCTION_MULTIPLIER.get(detail["construction_type"].lower(), 1.0)
    flood_loading = 1.3 if detail["flood_zone"] else 1.0
    base_rate = 0.004
    premium = max(75.0, property_value * base_rate * construction_mult * flood_loading)
    return round(premium, 2), {"base_rate": base_rate, "risk_score": construction_mult, "loadings": flood_loading}


RATERS = {
    "liability": rate_liability,
    "life": rate_life,
    "property": rate_property,
}


def rate_quote(lob: str, detail: dict) -> tuple[float, dict]:
    return RATERS[lob](detail)
