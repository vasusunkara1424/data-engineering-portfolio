"""
Airflow DAG: Daily ETL Pipeline
Roles: Data Platform Engineer, Data Infrastructure Engineer

Orchestrates the full daily data pipeline:
  1. Check source data availability
  2. Extract from source (S3/API)
  3. Run Spark transformation
  4. Load to data warehouse
  5. Run dbt models
  6. Run data quality checks
  7. Notify on completion
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.utils.trigger_rule import TriggerRule
import logging

logger = logging.getLogger(__name__)

# ── Default Args ──────────────────────────────────────────────────────────────
DEFAULT_ARGS = {
    "owner":            "data-engineering",
    "depends_on_past":  False,
    "email":            ["data-alerts@yourcompany.com"],
    "email_on_failure": True,
    "email_on_retry":   False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
}


# ── Python callables ──────────────────────────────────────────────────────────
def check_source_data(**context):
    """Check if today's source data is available. Branch accordingly."""
    ds = context["ds"]  # YYYY-MM-DD
    logger.info(f"Checking source data for {ds}")
    # Simulate check — in real life, query a metadata table or S3 listing
    data_available = True  # Replace with actual check
    return "extract_data" if data_available else "skip_pipeline"


def extract_data(**context):
    """Extract raw data from source system."""
    ds = context["ds"]
    logger.info(f"Extracting data for {ds}")
    # In real life: call extraction script or trigger API
    context["task_instance"].xcom_push(key="rows_extracted", value=15000)


def validate_extracted_data(**context):
    """Validate row counts and schema after extraction."""
    ti = context["task_instance"]
    rows = ti.xcom_pull(key="rows_extracted", task_ids="extract_data")
    logger.info(f"Validating {rows:,} extracted rows")
    if rows == 0:
        raise ValueError("No data extracted — pipeline halted")
    logger.info("Extraction validation passed")


def load_to_warehouse(**context):
    """Load transformed data into the data warehouse."""
    ds = context["ds"]
    logger.info(f"Loading data for {ds} into warehouse")
    # In real life: trigger Redshift COPY or BigQuery load job
    rows_loaded = 14950  # after dedup
    context["task_instance"].xcom_push(key="rows_loaded", value=rows_loaded)
    logger.info(f"Loaded {rows_loaded:,} rows")


def run_data_quality(**context):
    """Run Great Expectations / custom DQ checks."""
    ti = context["task_instance"]
    rows = ti.xcom_pull(key="rows_loaded", task_ids="load_to_warehouse")
    logger.info(f"Running data quality checks on {rows:,} rows")
    # In real life: call great_expectations validation runner
    logger.info("All data quality checks passed ✓")


def notify_success(**context):
    ds = context["ds"]
    ti = context["task_instance"]
    rows_loaded = ti.xcom_pull(key="rows_loaded", task_ids="load_to_warehouse") or 0
    logger.info(f"Pipeline SUCCESS for {ds} — {rows_loaded:,} rows loaded")
    # In real life: send Slack/email notification


# ── DAG Definition ────────────────────────────────────────────────────────────
with DAG(
    dag_id="daily_etl_pipeline",
    default_args=DEFAULT_ARGS,
    description="Daily ETL: extract → transform (Spark) → load → dbt → DQ",
    schedule="0 3 * * *",           # 3 AM UTC daily
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["etl", "daily", "production"],
) as dag:

    # ── Start ──────────────────────────────────────────────────────────────────
    start = EmptyOperator(task_id="start")

    # ── Check source data (branching) ──────────────────────────────────────────
    check_data = BranchPythonOperator(
        task_id="check_source_data",
        python_callable=check_source_data,
    )

    skip = EmptyOperator(task_id="skip_pipeline")

    # ── Extract ────────────────────────────────────────────────────────────────
    extract = PythonOperator(
        task_id="extract_data",
        python_callable=extract_data,
    )

    validate = PythonOperator(
        task_id="validate_extracted_data",
        python_callable=validate_extracted_data,
    )

    # ── Spark Transform ────────────────────────────────────────────────────────
    spark_transform = BashOperator(
        task_id="spark_transform",
        bash_command=(
            "spark-submit "
            "--master yarn "
            "--deploy-mode cluster "
            "--num-executors 4 "
            "--executor-memory 4g "
            "/opt/spark-jobs/transform_sales.py "
            "--date {{ ds }}"
        ),
    )

    # ── Load to Warehouse ──────────────────────────────────────────────────────
    load = PythonOperator(
        task_id="load_to_warehouse",
        python_callable=load_to_warehouse,
    )

    # ── dbt Run ────────────────────────────────────────────────────────────────
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="cd /opt/dbt && dbt run --target prod --select tag:daily",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="cd /opt/dbt && dbt test --target prod --select tag:daily",
    )

    # ── Data Quality ───────────────────────────────────────────────────────────
    dq_check = PythonOperator(
        task_id="data_quality_check",
        python_callable=run_data_quality,
    )

    # ── Refresh materialized view ──────────────────────────────────────────────
    refresh_mv = PostgresOperator(
        task_id="refresh_materialized_view",
        postgres_conn_id="postgres_default",
        sql="REFRESH MATERIALIZED VIEW CONCURRENTLY dw.agg_daily_sales;",
    )

    # ── Notify ─────────────────────────────────────────────────────────────────
    notify = PythonOperator(
        task_id="notify_success",
        python_callable=notify_success,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    end = EmptyOperator(
        task_id="end",
        trigger_rule=TriggerRule.ONE_SUCCESS,
    )

    # ── Dependencies ───────────────────────────────────────────────────────────
    start >> check_data >> [extract, skip]
    skip >> end
    extract >> validate >> spark_transform >> load >> dbt_run >> dbt_test >> dq_check >> refresh_mv >> notify >> end
