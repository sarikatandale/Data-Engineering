import requests, json, time, uuid, random
from kafka import KafkaProducer
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

experiment_id = "github_stream"
variants = ["control", "treatment"]

print("Starting GitHub Event Producer...")

while True:
    try:
        response = requests.get('https://api.github.com/events')
        events = response.json()

        for event in events:
            user_id = event["actor"]["id"]
            variant = random.choice(variants)

            event_type = "exposure" if random.random() < 0.7 else "conversion"

            payload = {
                "event_id": event["id"],
                "event_type": event_type,
                "user_id": str(user_id),
                "experiment_id": experiment_id,
                "variant": variant,
                "event_time": datetime.utcnow().isoformat()
            }

            producer.send("experiment_events", payload)

        time.sleep(10)
    except Exception as e:
        print(f"Error: {e}")
        time.sleep(10)
