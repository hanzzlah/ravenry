import json
import os
from confluent_kafka import Producer
from dotenv import load_dotenv
from ravenry.clickstream import build_clickstream_batch

load_dotenv()

def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")

def run():
    conf = {
        "bootstrap.servers": os.getenv("AIVEN_BOOTSTRAP_SERVER"),
        "security.protocol": "SSL",
        "ssl.ca.location": "certs/ca.pem",
        "ssl.certificate.location": "certs/service.cert",
        "ssl.key.location": "certs/service.key",
    }
    producer = Producer(conf)
    events = build_clickstream_batch(clean_count=50)

    for event in events:
        producer.produce(
            topic="clickstream",
            key=event["session_id"].encode("utf-8"),
            value=json.dumps(event).encode("utf-8"),
            callback=delivery_report,
        )

    producer.flush(timeout=10)
    print(f"Published {len(events)} clickstream events to Aiven Kafka.")

if __name__ == "__main__":
    run()