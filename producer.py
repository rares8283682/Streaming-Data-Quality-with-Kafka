import os
import time
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: v.encode("utf-8")
)

file_path = os.path.join(os.path.dirname(__file__), "flights_summary.json")

print("Producer started, sending lines from flights_summary.json...")

count = 0
try:
    with open(file_path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue

            producer.send("flights-raw", value=line)
            count += 1
            print(f"Sent #{count}: {line}")
            time.sleep(0.5)

except KeyboardInterrupt:
    print("\nProducer stopped.")
finally:
    producer.flush()
    producer.close()
    print(f"Done, sent {count} lines.")
