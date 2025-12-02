# alert_dashboard.py

import json

from kafka import KafkaConsumer

BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC_TEMP_ALERTS = "alerts.temperature"

def main():
    consumer = KafkaConsumer(
        TOPIC_TEMP_ALERTS,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="alert-dashboard",
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    print(f"[dashboard] Listening for alerts on {TOPIC_TEMP_ALERTS} ...")

    try:
        for msg in consumer:
            alert = msg.value
            print(
                f"\n🔥 ALERT ({alert['threshold_type']}) "
                f"[{alert['ts_event']}] sensor={alert['sensor_id']}, "
                f"temp={alert['temp_c']}°C, location=?, rule={alert['rule_id']}\n"
                f"→ {alert['message']}"
            )

    except KeyboardInterrupt:
        print("\n[dashboard] Stopped by user.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()