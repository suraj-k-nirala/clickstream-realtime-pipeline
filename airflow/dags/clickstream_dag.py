from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5)
}

with DAG(
    dag_id="clickstream_pipeline_dag",
    default_args=default_args,
    description="Refresh gold layer aggregations from silver events",
    schedule_interval="*/10 * * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False
) as dag:

    refresh_gold = PostgresOperator(
        task_id="refresh_gold_product_summary",
        postgres_conn_id="postgres_clickstream",
        sql="""
            INSERT INTO gold_product_summary (product_id, total_clicks, purchase_count, last_updated)
            SELECT
                product_id,
                COUNT(*) AS total_clicks,
                SUM(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) AS purchase_count,
                NOW()
            FROM silver_events
            WHERE processed_time >= NOW() - INTERVAL '10 minutes'
            GROUP BY product_id
            ON CONFLICT (product_id)
            DO UPDATE SET
                total_clicks = EXCLUDED.total_clicks,
                purchase_count = EXCLUDED.purchase_count,
                last_updated = NOW();
        """
    )
