# src/ingestion/event_generator.py
import uuid
import random
from datetime import datetime, timezone

COUNTRIES = ["US", "IN", "UK", "DE", "FR"]
CHANNELS = ["web", "app", "branch", "api"]
CURRENCIES = ["USD", "EUR", "INR", "GBP"]

def generate_event() -> dict:
    """Generate a single synthetic transaction-like event."""
    event = {
        "event_id": str(uuid.uuid4()),
        "user_id": f"user_{random.randint(1, 1000)}",
        "amount": round(random.uniform(1, 1000), 2),
        "currency": random.choice(CURRENCIES),
        "country": random.choice(COUNTRIES),
        "channel": random.choice(CHANNELS),
        "timestamp": datetime.now(timezone.utc).isoformat()
    }

    # Inject some bad data on purpose to trigger DQ failures
    if random.random() < 0.05:
        event["amount"] = None  # null amount
    if random.random() < 0.05:
        event["currency"] = "XXX"  # invalid currency

    return event
