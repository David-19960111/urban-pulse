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

