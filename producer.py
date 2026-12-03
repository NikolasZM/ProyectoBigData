import json
import os
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "iot-sensors")
INTERVAL_SEC = float(os.environ.get("PRODUCE_INTERVAL_SEC", "1.0"))

ROOMS = ["101", "102", "103", "201", "202", "203", "301", "302"]


def build_reading(room_id: str) -> dict:
    roll = random.random()

    temperature_c = round(random.uniform(20.5, 26.8), 2)
    noise_db = round(random.uniform(35.0, 58.0), 2)
    power_kwh = round(random.uniform(0.8, 3.8), 2)

    if roll < 0.06:
        temperature_c = round(random.uniform(28.5, 34.0), 2)
    elif roll < 0.12:
        noise_db = round(random.uniform(66.0, 82.0), 2)
    elif roll < 0.16:
        power_kwh = round(random.uniform(4.6, 7.5), 2)

    return {
        "room_id": room_id,
        "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "temperature_c": temperature_c,
        "noise_db": noise_db,
        "power_kwh": power_kwh,
    }


def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP.split(","),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
    )
    print(f"Publicando en Kafka ({KAFKA_BOOTSTRAP}) -> topic '{TOPIC}' cada {INTERVAL_SEC}s...")

    try:
        while True:
            room_id = random.choice(ROOMS)
            payload = build_reading(room_id)
            producer.send(TOPIC, key=room_id, value=payload)
            producer.flush()
            print("Enviado:", payload)
            time.sleep(INTERVAL_SEC)
    except KeyboardInterrupt:
        print("Productor detenido.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
