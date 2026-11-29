import json
import random
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer

producer = Producer({"bootstrap.servers": "localhost:9092"})
TOPIC = "random-data"   # must match the listener

for i in range(20):
    data = {
        "transaction_id": str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "symbol": random.choice(["BTC-USD", "ETH-USD", "SOL-USD"]),
        "side": random.choice(["buy", "sell"]),
        "quantity": round(random.uniform(0.01, 5), 4),
        "price": round(random.uniform(100, 60000), 2),
    }
    producer.produce(TOPIC, value=json.dumps(data).encode("utf-8"))
    print(f"Sent {i + 1}: {data['symbol']} {data['side']}")
    time.sleep(0.5)

producer.flush()   # make sure everything is delivered before exiting