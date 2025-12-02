# temp_processor.py

import json
from collections import defaultdict

from kafka import KafkaConsumer, KafkaProducer


TOPIC_TEMP_RAW = "sensors.temperature.raw"
BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC_TEMP_ENRICHED = "sensors.temperature.enriched"
TOPIC_TEMP_ALERTS = "alerts.temperature"

def make_consumer():
    return KafkaConsumer(
        TOPIC_TEMP_RAW,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        auto_offset_reset="earliest",   # start from beginning for demo
        enable_auto_commit=True,
        group_id="temp-processor",
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )


def make_producer():
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks = 'all',
        retries = 3
    )


def main():
    consumer = make_consumer()
    producer = make_producer()

    # State per sensor for debouncing
    state = defaultdict(lambda: {"high_count": 0, "low_count": 0})

    print(f"[processor] Listening to {TOPIC_TEMP_RAW} and producing to "
          f"{TOPIC_TEMP_ENRICHED} and {TOPIC_TEMP_ALERTS} ...")

    try:
        for msg in consumer:
            sensor_id = msg.key
            data = msg.value
            temp_c = data["temp_c"]

            s = state[sensor_id]

            # Update counters for high/low
            if temp_c >= 100:
                s["high_count"] += 1
            else:
                s["high_count"] = 0

            if temp_c <= 0:
                s["low_count"] += 1
            else:
                s["low_count"] = 0

            status = "OK"
            alert_payload = None

            # High temperature rule: >= 100°C for >= 2 consecutive readings
            if s["high_count"] >= 2:
                status = "HIGH"
                alert_payload = {
                    "sensor_id": data["sensor_id"],
                    "ts_event": data["ts_event"],
                    "temp_c": temp_c,
                    "threshold_type": "HIGH",
                    "rule_id": "TEMP>=100C_2X",
                    "message": f"Temperature above 100°C (debounced) at {data['location']}",
                }

            # Low temperature rule: <= 0°C for >= 3 consecutive readings
            elif s["low_count"] >= 3:
                status = "LOW"
                alert_payload = {
                    "sensor_id": data["sensor_id"],
                    "ts_event": data["ts_event"],
                    "temp_c": temp_c,
                    "threshold_type": "LOW",
                    "rule_id": "TEMP<=0C_3X",
                    "message": f"Temperature below 0°C (debounced) at {data['location']}",
                }

            enriched = dict(data)
            enriched["status"] = status

            # Send enriched event
            producer.send(
                TOPIC_TEMP_ENRICHED,
                key=sensor_id,
                value=enriched,
            )
            print(f"[processor] Enriched: {enriched}")

            # If there is an alert, send it too
            if alert_payload is not None:
                producer.send(
                    TOPIC_TEMP_ALERTS,
                    key=sensor_id,
                    value=alert_payload,
                )
                print(f"[processor] ALERT emitted: {alert_payload}")

            producer.flush()

    except KeyboardInterrupt:
        print("\n[processor] Stopped by user.")
    finally:
        consumer.close()
        producer.close()


if __name__ == "__main__":
    main()