import json 
import logging 
import os 
import random 
import signal 
import time 
from datetime import datetime, timezone

from confluent_kafka import Producer 

log = logging.getLogger("producer")
running = True 

def build_reading(sensor_id):
    return {
        "sensor_id" : sensor_id,
        "temperature" : round(random.uniform(10.0, 38.0), 2),
        "humidity" : round(random.uniform(30.0, 95.0), 2),
        "air_quality_index" : random.randint(0, 300),
        "timestamp" : datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
    }

def on_delivery(err, msg):
    if err:
        log.error("Error de entrega: %s", err)
    else:
        log.info("OK particion=%s offset=%s %s",
                 msg.partition(), msg.offset(), msg.value().decode())

def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    topic = os.environ["KAFKA_TOPIC"]
    interval = float(os.getenv("PRODUCER_INTERAVL_SECONDS", "1"))
    num_sensors = int(os.getenv("PRODUCER_NUM_SENSORS", "12"))
    sensors = [f"sensor-{i:03d}" for i in range(1, num_sensors + 1)]
    producer = Producer({"bootstrap.servers":os.environ["KAFKA_BOOTSTRAP_SERVERS"], "acks": "all"})

    while running:
        for sensor_id in sensors:
            #La clave garantiza que cada sensor vaya siempre a la misma particion
            producer.produce(topic, key=sensor_id,
                             value=json.dumps(build_reading(sensor_id)),
                             on_delivery=on_delivery)
            producer.poll(0)
            time.sleep(interval)

    producer.flush(10)

if __name__ == "__main__":
    main()
