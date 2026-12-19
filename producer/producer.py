"""Simula sensores urbanos y publica sus lecturas como JSON en Kafka."""
import json
import logging
import os
import random
import time
from datetime import datetime, timezone

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("producer")


def build_reading(sensor_id: str) -> dict:
    return {
        "sensor_id": sensor_id,
        "temperature": round(random.uniform(10.0, 35.0), 2),
        "humidity": round(random.uniform(30.0, 90.0), 2),
        "air_quality_index": random.randint(10, 180),
        "timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
    }


def main() -> None:
    from kafka import KafkaProducer
    from kafka.errors import NoBrokersAvailable

    servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    topic = os.environ["KAFKA_TOPIC"]
    sensors = [f"sensor-{i:02d}" for i in range(1, int(os.getenv("NUM_SENSORS", "10")) + 1)]
    interval = float(os.getenv("INTERVAL_SECONDS", "1"))

    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=servers,
                key_serializer=str.encode,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                retries=5,
            )
            break
        except NoBrokersAvailable:
            log.warning("Kafka no disponible, reintentando en 5 s")
            time.sleep(5)

    def on_error(exc):
        log.error("Error al enviar: %s", exc)

    while True:
        for sensor_id in sensors:
            reading = build_reading(sensor_id)
            # La clave garantiza que cada sensor vaya siempre a la misma partición
            producer.send(topic, key=sensor_id, value=reading).add_errback(on_error)
            log.info("enviado %s", json.dumps(reading))
        producer.flush()
        time.sleep(interval)


if __name__ == "__main__":
    main()
