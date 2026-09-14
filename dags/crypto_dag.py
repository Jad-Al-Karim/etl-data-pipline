from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import json
import time
import requests
from kafka import KafkaProducer

def fetch_and_produce():
    # Using the free, unblocked Binance Public API
    url = "https://api.binance.com/api/v3/ticker/price?symbol=BTCUSDT"
    response = requests.get(url)
    data = response.json()
    
    producer = KafkaProducer(
        bootstrap_servers=['broker:19092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    # Binance returns {"symbol": "BTCUSDT", "price": "60000.00"}
    price = float(data['price'])
    timestamp = int(time.time() * 1000)
    
    payload = {"currency": "Bitcoin", "price_usd": price, "timestamp": timestamp}
    
    producer.send('market_data', value=payload)
    producer.flush()
    print(f"Produced event: {payload}")

default_args = {
    'owner': 'data_engineer',
    'start_date': datetime(2023, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG('crypto_kafka_pipeline', default_args=default_args, schedule_interval='*/1 * * * *', catchup=False) as dag:
    produce_task = PythonOperator(
        task_id='fetch_api_and_produce_to_kafka',
        python_callable=fetch_and_produce
    )
