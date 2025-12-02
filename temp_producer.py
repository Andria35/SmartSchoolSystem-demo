# temp_producer.py

import json
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC_TEMP_RAW = "sensors.temperature.raw"

def utc_now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def main():
    sensor_id = "Edge-Temp-01"
    location = "BoilerRoom"

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks = 'all',
        retries = 3
    )

    print(f"[producer] Sending temperature readings for {sensor_id} to {TOPIC_TEMP_RAW} ...")

    try:
        while True:
            temp = random.gauss(22, 3)

            if random.random() < 0.3:
                temp = random.uniform(100, 120)

            payload = {
                "sensor_id": sensor_id,
                "ts_event": utc_now_iso(),
                "temp_c": round(temp, 1),
                "location": location,
            }

            producer.send(
                TOPIC_TEMP_RAW,
                key=sensor_id,
                value=payload,
            )

            print(f"[producer] Sent: {payload}")
            producer.flush()

            time.sleep(2)

    except KeyboardInterrupt:
        print("\n[producer] Stopped by user.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()