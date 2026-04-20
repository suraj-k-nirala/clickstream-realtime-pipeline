# Clickstream Realtime Pipeline

![Kafka](https://img.shields.io/badge/Kafka-231F20?style=flat&logo=apachekafka&logoColor=white)
![Spark](https://img.shields.io/badge/Spark_Streaming-E25A1C?style=flat&logo=apachespark&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-017CEE?style=flat&logo=apacheairflow&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?style=flat&logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=flat&logo=docker&logoColor=white)

A real-time ecommerce clickstream pipeline that ingests user events from a Kafka topic, processes them through a **Bronze → Silver → Gold** medallion architecture using Spark Structured Streaming, and persists results to PostgreSQL. Airflow handles scheduled gold layer aggregations.

---

## Architecture

```
┌──────────────┐        ┌──────────────┐        ┌─────────────────────────────────────┐
│   Producer   │──────▶│    Kafka     │──────▶│         Spark Streaming              │
│              │        │              │        │                                     │
│ 1 event/sec  │        │ clickstream  │        │  Bronze  →  Silver  →  Gold         │
│ fake clicks  │        │ _events      │        │  (raw)      (clean)    (aggregated) │
└──────────────┘        └──────────────┘        └─────────────────────────────────────┘
                                                              │
                              ┌───────────────────────────────┼───────────────────────┐
                              │                               │                       │
                              ▼                               ▼                       ▼
                     ┌──────────────┐              ┌──────────────┐        ┌──────────────────┐
                     │bronze_events │              │silver_events │        │gold_product      │
                     │              │              │              │        │_summary          │
                     │ raw events   │              │ validated    │        │                  │
                     │ as-is        │              │ events       │        │ clicks/purchases │
                     └──────────────┘              └──────┬───────┘        └────────┬─────────┘
                                                          │                          │
                                                          │ invalid events           ▼
                                                          │                ┌──────────────────┐
                                                          ▼                │     Airflow      │
                                                 ┌──────────────────┐     │  every 10 min    │
                                                 │  Dead Letter     │     │  gold refresh    │
                                                 │  Queue (Kafka)   │     └──────────────────┘
                                                 │  rejection reason│
                                                 │  attached        │
                                                 └──────────────────┘
```

---

## Tech Stack

| Tool | Role |
|---|---|
| Apache Kafka | Event streaming — ingests click events at ~1 event/sec |
| Spark Structured Streaming | Real-time processing across medallion layers |
| PostgreSQL | Persistent storage for all three layers |
| Apache Airflow | Scheduled gold layer refresh every 10 minutes |
| Docker / Docker Compose | Fully containerised local environment |

---

## Medallion Layers

| Layer | Table | Description |
|---|---|---|
| Bronze | `bronze_events` | Raw events written directly from Kafka, no transformations |
| Silver | `silver_events` | Validated and cleaned events; invalid records routed to DLQ |
| Gold | `gold_product_summary` | Aggregated click and purchase counts per product |

Invalid events are rejected to a Kafka **Dead Letter Queue** topic with the rejection reason attached.

---

## Project Structure

```
├── producer/
│   └── clickstream_producer.py   # Generates fake click events → Kafka
├── spark_jobs/
│   └── stream_processor.py       # Spark Structured Streaming — bronze/silver/gold
├── airflow/
│   └── dags/clickstream_dag.py   # Airflow DAG — gold layer refresh every 10 min
├── db/
│   └── init.sql                  # PostgreSQL schema
├── Dockerfile                    # Custom Spark image (psycopg2, kafka-python)
├── docker-compose.yml
├── setup.sh                      # Creates Kafka topics and Airflow connection
└── requirements.txt
```

---

## Running Locally

**Prerequisites:** Docker and Docker Compose installed.

```bash
# 1. Copy .env.example to .env and fill in your values
cp .env.example .env

# 2. Start all services
docker-compose up -d --build

# 3. Create Kafka topics and Airflow connection
bash setup.sh

# 4. Start the event producer
python producer/clickstream_producer.py

# 5. Submit the Spark streaming job
docker exec -it clickstream-realtime-pipeline-spark-master-1 \
  /opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0,org.postgresql:postgresql:42.6.0 \
  /opt/spark_jobs/stream_processor.py
```

---

## Service URLs

| Service | URL | Credentials |
|---|---|---|
| Spark UI | http://localhost:8080 | — |
| Airflow UI | http://localhost:8081 | admin / admin |
| Kafka | localhost:9092 | — |
| PostgreSQL | localhost:5432 | — |
