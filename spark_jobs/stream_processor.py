import json
import logging
import os
import psycopg2
from kafka import KafkaProducer
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, from_unixtime
from pyspark.sql.types import StructType, StructField, StringType, LongType

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)

KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "kafka:29092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "clickstream_events")
DEAD_LETTER_TOPIC = "clickstream_dead_letter"

PG_HOST = os.environ.get("POSTGRES_HOST", "postgres")
PG_DB = os.environ.get("POSTGRES_DB", "clickstream_db")
PG_USER = os.environ.get("POSTGRES_USER", "clickstream")
PG_PASS = os.environ.get("POSTGRES_PASSWORD", "clickstream123")
PG_URL = f"jdbc:postgresql://{PG_HOST}:5432/{PG_DB}"
PG_PROPS = {"user": PG_USER, "password": PG_PASS, "driver": "org.postgresql.Driver"}

schema = StructType([
    StructField("user_id", StringType()),
    StructField("session_id", StringType()),
    StructField("product_id", StringType()),
    StructField("event_type", StringType()),
    StructField("page_url", StringType()),
    StructField("event_timestamp", LongType())
])

spark = SparkSession.builder \
    .appName("ClickstreamProcessor") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", KAFKA_TOPIC) \
    .option("startingOffsets", "earliest") \
    .option("failOnDataLoss", "false") \
    .load()

parsed_df = raw_df.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")


VALID_EVENT_TYPES = {"page_view", "add_to_cart", "purchase", "remove_from_cart", "wishlist"}

dlq_producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)


def get_pg_conn():
    return psycopg2.connect(host=PG_HOST, dbname=PG_DB, user=PG_USER, password=PG_PASS)


def write_bronze(df):
    df.write.jdbc(url=PG_URL, table="bronze_events", mode="append", properties=PG_PROPS)


def send_to_dlq(row, reason):
    event = row.asDict()
    event["rejection_reason"] = reason
    dlq_producer.send(DEAD_LETTER_TOPIC, value=event)


def validate(df):
    valid_df = df.filter(
        col("user_id").isNotNull() &
        col("product_id").isNotNull() &
        col("event_type").isNotNull() &
        col("event_timestamp").isNotNull() &
        (col("event_timestamp") > 0) &
        col("event_type").isin(*VALID_EVENT_TYPES)
    )
    invalid_df = df.subtract(valid_df)
    invalid_count = invalid_df.count()
    if invalid_count > 0:
        logger.warning(f"Data quality check: {invalid_count} invalid events rejected")
        for row in invalid_df.collect():
            if not row["user_id"] or not row["product_id"] or not row["event_type"]:
                reason = "missing required fields"
            elif row["event_timestamp"] is None or row["event_timestamp"] <= 0:
                reason = "invalid timestamp"
            else:
                reason = "invalid event_type"
            send_to_dlq(row, reason)
            logger.warning(f"Event sent to DLQ — reason: {reason}, event: {row.asDict()}")
    return valid_df


def write_silver(df):
    silver_df = validate(df) \
        .withColumn("event_time", from_unixtime(col("event_timestamp") / 1000).cast("timestamp")) \
        .drop("event_timestamp")
    silver_df.write.jdbc(url=PG_URL, table="silver_events", mode="append", properties=PG_PROPS)
    return silver_df


def write_gold(df):
    total_clicks = df.groupBy("product_id").count().collect()
    purchase_counts = df.filter(col("event_type") == "purchase").groupBy("product_id").count().collect()

    purchase_map = {row["product_id"]: row["count"] for row in purchase_counts}

    conn = get_pg_conn()
    cur = conn.cursor()
    for row in total_clicks:
        cur.execute("""
            INSERT INTO gold_product_summary (product_id, total_clicks, purchase_count, last_updated)
            VALUES (%s, %s, %s, NOW())
            ON CONFLICT (product_id)
            DO UPDATE SET
                total_clicks = gold_product_summary.total_clicks + EXCLUDED.total_clicks,
                purchase_count = gold_product_summary.purchase_count + EXCLUDED.purchase_count,
                last_updated = NOW()
        """, (row["product_id"], row["count"], purchase_map.get(row["product_id"], 0)))
    conn.commit()
    cur.close()
    conn.close()


def process_batch(batch_df, batch_id):
    if batch_df.count() == 0:
        return
    try:
        write_bronze(batch_df)
        silver_df = write_silver(batch_df)
        write_gold(silver_df)
        logger.info(f"Batch {batch_id} processed — bronze, silver, gold updated")
    except Exception as e:
        logger.error(f"Batch {batch_id} failed: {e}")


parsed_df.writeStream \
    .foreachBatch(process_batch) \
    .option("checkpointLocation", "/tmp/spark_checkpoint") \
    .trigger(processingTime="5 seconds") \
    .start() \
    .awaitTermination()
