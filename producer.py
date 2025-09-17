from kafka import KafkaProducer
import json
import time
import random
from datetime import datetime, timedelta

producer = KafkaProducer(
    bootstrap_servers=['kafka:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("Producer uruchomiony. Wysyłam dane co 1 sekund...")

while True:
    start = datetime.utcnow()
    end = start + timedelta(minutes=random.randint(5, 30))
    data = {
        "car_id": f"car_{random.randint(1, 5)}",
        "start_time": start.isoformat(),
        "end_time": end.isoformat(),
        "distance": round(random.uniform(2.0, 20.0), 2)
    }
    producer.send("gps_data", value=data)
    print("Wysłano:", data)
    time.sleep(1)
