"""
STEP 3: Apache Airflow DAG
This is the file you'd drop into $AIRFLOW_HOME/dags/. The scheduler picks it
up automatically and runs it every night at 1 AM. Airflow itself never
touches the data - it only decides WHEN each script runs and WHAT happens
if one of them fails (retry, alert, stop the downstream tasks).
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.sensors.filesystem import FileSensor

PROJECT_DIR = "/home/claude/retail_project"

default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
    "email": ["data-eng-alerts@example.com"],
}

with DAG(
    dag_id="retail_etl_pipeline",
    description="Nightly retail ETL: S3 -> PySpark -> PostgreSQL -> analytics",
    default_args=default_args,
    schedule_interval="0 1 * * *",   # 1 AM daily, matches the doc's "Airflow starts the pipeline" step
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["retail", "etl", "pyspark", "postgres"],
) as dag:

    # 1) wait for today's file to actually land before doing anything
    wait_for_raw_file = FileSensor(
        task_id="wait_for_raw_orders_file",
        filepath=f"{PROJECT_DIR}/data/raw/orders.csv",
        poke_interval=30,
        timeout=60 * 30,
    )

    # 2) run the PySpark job: extract -> validate -> clean -> transform
    run_pyspark_etl = BashOperator(
        task_id="run_pyspark_etl",
        bash_command=f"spark-submit {PROJECT_DIR}/src/02_pyspark_etl.py",
    )

    def check_data_quality(**context):
        """Gate: if too much of today's file was bad, stop before loading garbage downstream."""
        import glob
        import pyarrow.parquet as pq
        quarantine_files = glob.glob(f"{PROJECT_DIR}/data/staging/quarantine_orders/*.parquet")
        total_files = glob.glob(f"{PROJECT_DIR}/data/staging/fact_orders_clean/*.parquet")
        bad = sum(pq.read_table(f).num_rows for f in quarantine_files)
        good = sum(pq.read_table(f).num_rows for f in total_files)
        bad_pct = bad / max(good + bad, 1)
        print(f"DQ check: {bad_pct:.2%} of rows quarantined")
        return "load_to_postgres" if bad_pct < 0.05 else "alert_data_quality_team"

    dq_gate = BranchPythonOperator(
        task_id="data_quality_gate",
        python_callable=check_data_quality,
    )

    load_to_postgres = BashOperator(
        task_id="load_to_postgres",
        bash_command=f"spark-submit --jars {PROJECT_DIR}/postgresql-42.7.2.jar {PROJECT_DIR}/src/03_load_to_postgres.py",
    )

    alert_data_quality_team = BashOperator(
        task_id="alert_data_quality_team",
        bash_command="echo 'ALERT: data quality below threshold - pipeline halted, notifying #data-eng'",
    )

    refresh_dashboards = BashOperator(
        task_id="refresh_dashboards",
        bash_command="echo 'Triggering BI dashboard refresh (e.g. Metabase/Looker cache invalidation)'",
    )

    wait_for_raw_file >> run_pyspark_etl >> dq_gate
    dq_gate >> load_to_postgres >> refresh_dashboards
    dq_gate >> alert_data_quality_team
