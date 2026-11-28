import json
from confluent_kafka import Consumer

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "data-consumer-group", # The name of the group reading the data
    "auto.offset.reset": "latest",  # Use "earliest" to read past unread messages
})

consumer.subscribe(["random-data"]) # the name of the kafka topic to read from (where the data is being published)
print("Listening for random data...")

try:
    while True:
        msg = consumer.poll(timeout=1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue

        data = json.loads(msg.value().decode("utf-8"))
        print(f"Received Data (at {data['timestamp']})")
except KeyboardInterrupt:
    print("Stopping consumer...")
finally:
    consumer.close()
