from airflow.decorators import dag, task
from datetime import datetime, timedelta
from airflow.providers.mysql.hooks.mysql import MySqlHook
import requests
import logging

@dag(
    dag_id="prod_todos_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="0 * * * *",   # every hour
    catchup=False,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2)
    }
)
def prod_pipeline():

    # 🔹 STEP 0: Start audit log
    @task
    def start_audit():
        hook = MySqlHook(mysql_conn_id="mysql_conn")
        custom_run_id = str(datetime.now())

        hook.run(f"""
            INSERT INTO airflow_db.pipeline_audit
            VALUES ('{custom_run_id}', 'RUNNING', 0, NOW(), NULL)
        """)

        return custom_run_id

    # 🔹 STEP 1: Get last processed timestamp
    @task
    def get_last_ts():
        hook = MySqlHook(mysql_conn_id="mysql_conn")

        result = hook.get_first("""
            SELECT last_updated_ts
            FROM airflow_db.pipeline_metadata
            WHERE pipeline_name = 'todos_pipeline'
        """)

        return result[0] if result else datetime(1970,1,1)

    # 🔹 STEP 2: Fetch data
    @task
    def fetch_data(last_ts):
        data = requests.get("https://jsonplaceholder.typicode.com/todos").json()

        # simulate timestamps (for learning)
        for i, item in enumerate(data):
            item["updated_at"] = datetime(2026, 4, 25) + timedelta(minutes=i)

        # incremental filter
        new_data = [item for item in data if item["updated_at"] > last_ts]

        logging.info(f"Fetched {len(new_data)} new records")
        return new_data

    # 🔹 STEP 3: Validate data
    @task
    def validate(data):
        if not data:
            raise ValueError("No data received")

        valid = [d for d in data if "id" in d and "title" in d]

        if not valid:
            raise ValueError("No valid data")

        return valid

    # 🔹 STEP 4: Load to staging
    @task
    def load_staging(data):
        hook = MySqlHook(mysql_conn_id="mysql_conn")

        hook.run("TRUNCATE TABLE airflow_db.todos_staging")

        rows = [(d["id"], d["title"], d["updated_at"]) for d in data]

        hook.insert_rows(
            table="airflow_db.todos_staging",
            rows=rows,
            target_fields=["id", "title", "updated_at"]
        )

        return len(rows)

    # 🔹 STEP 5: Transform + load final
    @task
    def transform_load():
        hook = MySqlHook(mysql_conn_id="mysql_conn")

        query = """
        INSERT INTO airflow_db.todos_final (id, title, updated_at)
        SELECT id, UPPER(title), updated_at
        FROM airflow_db.todos_staging
        ON DUPLICATE KEY UPDATE
        title = VALUES(title),
        updated_at = VALUES(updated_at)
        """

        hook.run(query)

    # 🔹 STEP 6: Update metadata
    @task
    def update_metadata(data):
        if not data:
            return

        max_ts = max(d["updated_at"] for d in data)

        hook = MySqlHook(mysql_conn_id="mysql_conn")

        hook.run(f"""
            UPDATE airflow_db.pipeline_metadata
            SET last_updated_ts = '{max_ts}'
            WHERE pipeline_name = 'todos_pipeline'
        """)

    # 🔹 STEP 7: End audit
    @task
    def end_audit(custom_run_id, count):
        hook = MySqlHook(mysql_conn_id="mysql_conn")

        hook.run(f"""
            UPDATE airflow_db.pipeline_audit
            SET status = 'SUCCESS',
                records_processed = {count},
                end_time = NOW()
            WHERE run_id = '{custom_run_id}'
        """)

    # DAG FLOW
    custom_run_id = start_audit()
    last_ts = get_last_ts()
    data = fetch_data(last_ts)
    valid = validate(data)
    count = load_staging(valid)

    transform = transform_load()
    meta = update_metadata(valid)

    transform >> meta
    end_audit(custom_run_id, count)

prod_pipeline()