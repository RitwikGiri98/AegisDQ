# src/ingestion/kafka_producer.py
import json
import time
from kafka import KafkaProducer

from .event_generator import generate_event

TOPIC_NAME = "raw_events"
BOOTSTRAP_SERVERS = "localhost:9092"

def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
    )

def run_producer(events_per_second: float = 5.0):
    producer = create_producer()
    interval = 1.0 / events_per_second

    print(f"Producing to topic '{TOPIC_NAME}' at ~{events_per_second} events/sec...")

    try:
        while True:
            event = generate_event()
            key = event["user_id"]
            producer.send(TOPIC_NAME, key=key, value=event)
            print(f"Produced event_id={event['event_id']} amount={event['amount']} currency={event['currency']}")
            time.sleep(interval)
    except KeyboardInterrupt:
        print("Stopping producer...")
    finally:
        producer.flush()
        producer.close()

if __name__ == "__main__":
    run_producer(events_per_second=5.0)
