from kafka import KafkaConsumer
import json

# Initializes the Kafka consumer to connect to the local Redpanda broker,
# reads from the beginning of the topic, and deserializes JSON messages.
consumer = KafkaConsumer(
    'green-trips',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    group_id='green-consumer-q3',
    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
    consumer_timeout_ms=5000  # Exits the loop automatically after 5 seconds of inactivity.
)

count = 0

print("Reading messages from Redpanda...")

# Iterates through all messages currently in the topic.
for message in consumer:
    ride = message.value
    # Increments the counter if the trip distance strictly exceeds 5.0.
    if ride.get('trip_distance', 0) > 5.0:
        count += 1

print(f"Trips with distance > 5.0: {count}")