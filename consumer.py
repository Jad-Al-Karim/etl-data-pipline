import json
import psycopg2
from kafka import KafkaConsumer

# Connect to PostgreSQL using the Docker network
conn = psycopg2.connect(
    dbname="crypto_db",
    user="crypto_user",
    password="crypto_password",
    host="postgres",
    port="5432"
)
cursor = conn.cursor()

# Create the table
cursor.execute("""
    CREATE TABLE IF NOT EXISTS crypto_prices (
        id SERIAL PRIMARY KEY,
        currency VARCHAR(50),
        price_usd NUMERIC,
        recorded_at BIGINT
    )
""")
conn.commit()

# Connect to Kafka
consumer = KafkaConsumer(
    'market_data',
    bootstrap_servers=['broker:19092'],
    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
    auto_offset_reset='earliest'
)

print("Listening for messages...")
for message in consumer:
    data = message.value
    cursor.execute(
        "INSERT INTO crypto_prices (currency, price_usd, recorded_at) VALUES (%s, %s, %s)",
        (data['currency'], data['price_usd'], data['timestamp'])
    )
    conn.commit()
    print(f"Saved to DB: {data}")