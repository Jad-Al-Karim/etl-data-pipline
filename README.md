# Real-Time Event-Driven ETL Pipeline

An automated, containerized data engineering pipeline that extracts live financial data, streams it through a message broker, and loads it into a relational database. 

This project demonstrates core data engineering concepts, including data orchestration, event-driven architecture, and infrastructure-as-code.

## 🛠️ Tech Stack
* **Orchestration:** Apache Airflow
* **Message Broker:** Apache Kafka 
* **Database:** PostgreSQL 
* **Processing:** Python (kafka-python, psycopg2, requests)
* **Infrastructure:** Docker & Docker Compose

## 🏗️ Pipeline Architecture
1. **Extract:** An Apache Airflow DAG runs every minute, triggering a Python script to fetch live cryptocurrency pricing from a public API.
2. **Stream:** The script acts as a Kafka Producer, publishing the raw JSON payload to a Kafka topic (`market_data`). 
3. **Load:** A continuously running Python Kafka Consumer listens to the topic, parses the JSON, and executes a SQL `INSERT` query to load the data into a PostgreSQL table.

## 🚀 How to Run Locally
This project is fully containerized. You do not need Kafka, Airflow, or PostgreSQL installed on your local machine to run it.

1. Clone this repository.
2. Start the infrastructure: `docker compose up -d`
3. Access the UIs:
   * **Kafka UI:** `http://localhost:8080` 
   * **Airflow UI:** `http://localhost:8081` 
