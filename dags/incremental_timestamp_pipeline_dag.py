from airflow.decorators import dag, task
from datetime import datetime
from airflow.providers.mysql.hooks.mysql import MySqlHook
import requests
import logging

@dag(
    dag_id="incremental_timestamp_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False
)
def incremental_timestamp_pipeline():

    # 🔹 STEP 1: Get last processed timestamp
    @task
    def get_last_ts():
        hook = MySqlHook(mysql_conn_id="mysql_conn")

        result = hook.get_first("""
            SELECT last_updated_ts
            FROM airflow_db.pipeline_metadata
            WHERE pipeline_name = 'todos_pipeline'
        """)

        last_ts = result[0] if result else datetime(1970,1,1)
        logging.info(f"Last timestamp: {last_ts}")
        return str(last_ts)

    # 🔹 STEP 2: Fetch only new/updated data
    @task
    def fetch_new_data(last_ts):
        url = "https://jsonplaceholder.typicode.com/todos"
        data = requests.get(url).json()

        # ⚠️ API doesn’t have timestamp → simulate one
        for item in data:
            item["updated_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        # ✅ Incremental filter
        new_data = [
            item for item in data 
            if item["updated_at"] > last_ts
        ]

        logging.info(f"New records: {len(new_data)}")
        return new_data

    # 🔹 STEP 3: UPSERT into final table
    @task
    def load_to_mysql(data):
        if not data:
            logging.info("No new data")
            return None

        hook = MySqlHook(mysql_conn_id="mysql_conn")

        query = """
        INSERT INTO airflow_db.todos_final (id, title, updated_at)
        VALUES (%s, %s, %s)
        ON DUPLICATE KEY UPDATE
        title = VALUES(title),
        updated_at = VALUES(updated_at)
        """

        for item in data:
            hook.run(query, parameters=(
                item["id"],
                item["title"].upper(),
                item["updated_at"]
            ))

        max_ts = max(item["updated_at"] for item in data)
        logging.info(f"Max timestamp processed: {max_ts}")

        return max_ts

    # 🔹 STEP 4: Update metadata
    @task
    def update_last_ts(max_ts):
        if not max_ts:
            return

        hook = MySqlHook(mysql_conn_id="mysql_conn")

        hook.run(f"""
            UPDATE airflow_db.pipeline_metadata
            SET last_updated_ts = '{max_ts}'
            WHERE pipeline_name = 'todos_pipeline'
        """)

        logging.info(f"Updated last timestamp to {max_ts}")

    # DAG FLOW
    last_ts = get_last_ts()
    new_data = fetch_new_data(last_ts)
    max_ts = load_to_mysql(new_data)
    update_last_ts(max_ts)

incremental_timestamp_pipeline()