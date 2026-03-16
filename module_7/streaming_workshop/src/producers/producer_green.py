import pandas as pd
from kafka import KafkaProducer
import json
from time import time

# Initializes the Kafka producer to connect to the local Redpanda broker
# and serializes outgoing message values as JSON bytes.
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

# Loads the Green Taxi dataset from the local parquet file.
df = pd.read_parquet('green_tripdata_2025-10.parquet')

# Isolates only the specific columns required for the data pipeline.
columns = [
    'lpep_pickup_datetime', 
    'lpep_dropoff_datetime', 
    'PULocationID', 
    'DOLocationID', 
    'passenger_count', 
    'trip_distance', 
    'tip_amount', 
    'total_amount'
]
df = df[columns]

# Replace all NaN values with 0 so Flink's JSON parser doesn't crash
df = df.fillna(0)

# Casts datetime columns to strings to ensure PyFlink can parse them correctly later.
df['lpep_pickup_datetime'] = df['lpep_pickup_datetime'].astype(str)
df['lpep_dropoff_datetime'] = df['lpep_dropoff_datetime'].astype(str)

print(f"Sending {len(df)} rows to Redpanda...")

# Begins timing the data transmission.
t0 = time()

# Iterates through the DataFrame and sends each row to the Redpanda topic.
for row in df.itertuples(index=False):
    # Converts the named tuple to a dictionary safely.
    row_dict = {col: getattr(row, col) for col in row._fields}
    producer.send('green-trips', value=row_dict)

# Blocks until all asynchronous messages have been successfully delivered.
producer.flush()

# Ends timing and prints the total duration.
t1 = time()
print(f'took {(t1 - t0):.2f} seconds')