import json
import time
import random
from datetime import datetime, timezone
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8"),
)

MACHINES = ["machine-1", "machine-2", "machine-3"]
TOPIC = "sensor-readings"

def read_sensor(machine_id):
    base_vibration = 2.0   
    base_temp = 45.0       

    vibration = base_vibration + random.gauss(0, 0.3)
    temperature = base_temp + random.gauss(0, 1.0)

    # simulate machine-2 occasionally drifting toward a fault condition
    if machine_id == "machine-2" and random.random() < 0.1:
        vibration += random.uniform(3, 6)
        temperature += random.uniform(5, 10)

    return {
        "machine_id": machine_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "vibration_mm_s": round(vibration, 3),
        "temperature_c": round(temperature, 2),
    }

if __name__ == "__main__":
    print(f"Producing to '{TOPIC}'... Ctrl+C to stop.")
    try:
        while True:
            for machine_id in MACHINES:
                reading = read_sensor(machine_id)
                producer.send(TOPIC, key=machine_id, value=reading)
                print(reading)
            producer.flush()
            time.sleep(1)
    except KeyboardInterrupt:
        print("Stopped.")
    finally:
        producer.close()