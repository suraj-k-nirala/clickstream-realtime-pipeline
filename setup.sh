#!/bin/bash

echo "Starting Clickstream Pipeline Setup..."

echo "Step 1: Starting Docker services..."
docker-compose up -d
echo "Waiting for services to be ready..."
sleep 30

echo "Step 2: Creating Kafka topics..."
docker exec -it clickstream-realtime-pipeline-kafka-1 kafka-topics --create --topic clickstream_events --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
docker exec -it clickstream-realtime-pipeline-kafka-1 kafka-topics --create --topic clickstream_dead_letter --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

echo "Step 3: Installing dependencies in Spark container..."
docker exec clickstream-realtime-pipeline-spark-master-1 pip install psycopg2-binary kafka-python

echo "Step 4: Adding PostgreSQL connection to Airflow..."
docker exec clickstream-realtime-pipeline-airflow-1 airflow connections add postgres_clickstream \
    --conn-type postgres \
    --conn-host postgres \
    --conn-login clickstream \
    --conn-password clickstream123 \
    --conn-port 5432 \
    --conn-schema clickstream_db

echo "Setup complete!"
echo ""
echo "To start the pipeline:"
echo "  Terminal 1: python producer/clickstream_producer.py"
echo "  Terminal 2: docker exec -it clickstream-realtime-pipeline-spark-master-1 /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0,org.postgresql:postgresql:42.6.0 /opt/spark_jobs/stream_processor.py"
echo ""
echo "  Spark UI:   http://localhost:8080"
echo "  Airflow UI: http://localhost:8081 (admin/admin)"
