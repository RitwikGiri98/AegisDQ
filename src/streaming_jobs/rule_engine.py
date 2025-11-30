# src/streaming_jobs/rule_engine.py
from typing import List, Dict, Any

VALID_CURRENCIES = {"USD", "EUR", "INR", "GBP"}
VALID_COUNTRIES = {"US", "IN", "UK", "DE", "FR"}

def check_null_amount(event: Dict[str, Any]) -> Dict[str, Any]:
    passed = event.get("amount") is not None
    return {
        "rule_id": "R001",
        "rule_name": "null_amount_check",
        "rule_type": "null_check",
        "passed": passed,
        "severity": "ERROR" if not passed else "INFO",
        "message": "" if passed else "amount should not be null",
    }

def check_amount_range(event: Dict[str, Any]) -> Dict[str, Any]:
    amount = event.get("amount")
    if amount is None:
        passed = False
        msg = "amount is null"
    else:
        passed = 0 < amount <= 10_000
        msg = "" if passed else "amount out of expected range (0, 10000]"

    return {
        "rule_id": "R002",
        "rule_name": "amount_range_check",
        "rule_type": "range_check",
        "passed": passed,
        "severity": "WARN" if not passed else "INFO",
        "message": msg,
    }

def check_currency_valid(event: Dict[str, Any]) -> Dict[str, Any]:
    currency = event.get("currency")
    passed = currency in VALID_CURRENCIES
    return {
        "rule_id": "R003",
        "rule_name": "currency_valid_check",
        "rule_type": "domain_check",
        "passed": passed,
        "severity": "ERROR" if not passed else "INFO",
        "message": "" if passed else f"invalid currency: {currency}",
    }

def check_country_valid(event: Dict[str, Any]) -> Dict[str, Any]:
    country = event.get("country")
    passed = country in VALID_COUNTRIES
    return {
        "rule_id": "R004",
        "rule_name": "country_valid_check",
        "rule_type": "domain_check",
        "passed": passed,
        "severity": "ERROR" if not passed else "INFO",
        "message": "" if passed else f"invalid country: {country}",
    }

def run_all_rules(event: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Run all rules on a single event."""
    rules = [
        check_null_amount,
        check_amount_range,
        check_currency_valid,
        check_country_valid,
    ]
    results = [rule(event) for rule in rules]
    for r in results:
        r["event_id"] = event.get("event_id")
        r["dataset_name"] = "transactions"
    return results
