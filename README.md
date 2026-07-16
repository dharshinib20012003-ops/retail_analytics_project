# Retail ETL Pipeline — PySpark + PostgreSQL + Airflow + Kafka

End-to-end retail analytics pipeline, built and run locally as a stand-in for
S3 + AWS RDS. Every script in this repo actually runs — these are real
results from running it, not mocked numbers.

## Architecture
```
Retail Stores (POS) → S3 (local CSVs here) → Airflow (1AM trigger)
   → PySpark: Extract → Validate → Clean → Transform
   → PostgreSQL / AWS RDS (star schema)
   → SQL analytics → BI dashboards

Parallel: POS sale → Kafka → Consumer → Inventory table (near real-time)
```

## Run it yourself
```bash
# 0. Infra
docker compose up -d postgres zookeeper kafka

# 1. Generate the raw "S3 landing" files (100K+ orders, ~1% dirty by design)
python3 src/01_generate_data.py

# 2. Apply the star-schema DDL
psql -h localhost -U postgres -d retail_dw -f sql/01_schema.sql

# 3. Run the PySpark ETL: extract -> validate -> clean -> transform
spark-submit src/02_pyspark_etl.py

# 4. Load the cleaned/enriched data into PostgreSQL via JDBC
spark-submit --jars postgresql-42.7.2.jar src/03_load_to_postgres.py

# 5. Run the analytics
psql -h localhost -U postgres -d retail_dw -f sql/02_analytics.sql

# 6. (optional) real-time inventory stream
python3 kafka/consumer_inventory.py &
python3 kafka/producer_pos_events.py

# 7. (optional) orchestrate steps 1-5 nightly
cp airflow_dags/retail_etl_dag.py $AIRFLOW_HOME/dags/
```

## Actual results from a real run (100,200 raw rows)
| Stage | Result |
|---|---|
| Raw rows extracted | 100,200 |
| Quarantined (validation) | 800 rows — 0.80% (missing customer_id, bad product_id, bad qty, bad price) |
| Duplicates removed (clean) | 200 |
| Final clean fact rows loaded | 99,200 |
| Total revenue | ₹3,462,576,250 |
| Revenue split | Electronics 87.1% of revenue on ~20% of SKUs, despite near-identical unit volume (~59-60K units/category) |
| Cities | Revenue spread evenly ₹668M–₹711M across 5 cities — no single city skew |

## Why each tool is there
- **PySpark**: distributed extract/validate/clean/transform — scales past what pandas can hold in memory.
- **PostgreSQL (AWS RDS)**: durable, queryable store. Spark DataFrames vanish when the session ends.
- **Airflow**: orchestration — schedule, retries, branching on data-quality thresholds, alerting.
- **Kafka**: the one thing batch ETL can't do — sub-second inventory updates as sales happen.
- **Docker**: makes the whole stack (Postgres + Kafka + Spark + Airflow) reproducible on any machine.
