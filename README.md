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

## Data Flow

Every click event goes through the following steps:

1. Producer generates a fake ecommerce event every second and sends it to Kafka
2. Spark reads events from Kafka every 5 seconds as a micro-batch
3. Raw events are written to `bronze_events` as-is — no transformations
4. Events are validated — nulls, invalid timestamps, unknown event types are rejected
5. Invalid events are sent to Dead Letter Queue with rejection reason attached
6. Valid events are cleaned and written to `silver_events`
7. Click and purchase counts are aggregated per product and upserted into `gold_product_summary`
8. Airflow refreshes `gold_product_summary` every 10 minutes from `silver_events`

---

## Data Quality Checks

The following checks are applied before writing to the Silver layer:

- `user_id`, `product_id`, `event_type` must not be null
- `event_timestamp` must not be null or zero
- `event_type` must be one of: `page_view`, `add_to_cart`, `purchase`, `remove_from_cart`, `wishlist`

Events that fail any of these checks are routed to the Dead Letter Queue with the rejection reason attached for later investigation and reprocessing.

---

## Design Decisions

**Why Kafka?**
Kafka acts as a buffer between the producer and Spark. If Spark goes down, events are not lost — they stay in Kafka until Spark comes back up. This decouples the producer from the consumer.

**Why Medallion Architecture?**
Raw data is always preserved in Bronze. This means if the Silver or Gold logic changes, we can reprocess from Bronze without losing any data. It also makes debugging easier — we can see exactly what came in vs what passed validation.

**Why 5 second trigger in Spark?**
Processing every 1 second would create too many small writes to PostgreSQL. 5 seconds batches events together, reducing database load while still keeping the pipeline near real-time.

**Why Dead Letter Queue?**
Instead of silently dropping bad events, they are sent to a separate Kafka topic with the rejection reason. This allows the team to investigate data quality issues and reprocess events after fixing the root cause.

**Why Airflow?**
Spark handles real-time aggregation but Airflow provides a scheduled refresh of the Gold layer every 10 minutes. This ensures the Gold layer is always up to date even if Spark misses some events.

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
