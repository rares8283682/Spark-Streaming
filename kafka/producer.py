import json
import os
import sys
import time
from kafka import KafkaProducer

sys.path.append(os.path.join(os.path.dirname(__file__), ".."))
from utils.schema import csv_row_to_json

producer = KafkaProducer(bootstrap_servers="localhost:9092", key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: v.encode("utf-8"),)

csv_path = os.path.join(os.path.dirname(__file__), "..", "data", "transactions.csv")

print("Starting Kafka producer (sending JSON events to 'transactions')...")

count = 0
try:
    with open(csv_path, "r", encoding="utf-8") as f:
        header = f.readline()
        for line in f:
            line = line.strip()
            if not line:
                continue

            json_str = csv_row_to_json(line)
            if json_str is None:
                continue

            user_id = str(json.loads(json_str)["user_id"])
            producer.send("transactions", key=user_id, value=json_str)
            count += 1
            print(f"Sent #{count}: {json_str}")
            time.sleep(0.5)

except KeyboardInterrupt:
    print("\nProducer stopped.")
finally:
    producer.flush()
    producer.close()
    print(f"Done, sent {count} events.")
