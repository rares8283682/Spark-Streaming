import json
from kafka import KafkaConsumer

consumer = KafkaConsumer("transactions", bootstrap_servers="localhost:9092", group_id="debug-group",
    auto_offset_reset="latest", key_deserializer=lambda k: k.decode("utf-8") if k else None,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")) if v else None,)

print("Kafka debug consumer started, listening on 'transactions'...")

try:
    for msg in consumer:
        print(f"[partition={msg.partition}, offset={msg.offset}, key={msg.key}] {msg.value}")
except KeyboardInterrupt:
    print("\nConsumer stopped.")
finally:
    consumer.close()