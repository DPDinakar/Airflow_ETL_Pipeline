from airflow.decorators import dag, task
from datetime import datetime, timedelta
from airflow.providers.mysql.hooks.mysql import MySqlHook
import requests
import logging

@dag(
    dag_id="batch_api_to_mysql",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=2),
        "email": ["dinakardp2000@gmail.com"],
        "email_on_failure": True,
        "email_on_retry": True
    }
)
def batch_api_to_mysql():

    # 🔹 STEP 1: FETCH DATA
    @task
    def fetch_data():
        try:
            url = "https://jsonplaceholder.typicode.com/todos"
            response = requests.get(url, timeout=10)
            response.raise_for_status()
            data = response.json()
            
            logging.info(f"Fetched {len(data)} records from API")
            logging.info(f"Sample record: {data[:10]}")
            return data[:10]
        except Exception as e:
            logging.error(f"Error fetching data from API: {e}")
            raise

    
    @task
    def validate_data(data):
        valid = []

        for item in data:
            if "id" in item and "title" in item:
                valid.append(item)
        logging.info(f"valid records: {valid}")
        return valid

    # 🔹 STEP 2: LOAD TO STAGING
    @task
    def load_to_staging(data):
        try:
            hook = MySqlHook(mysql_conn_id="mysql_conn")

            # Optional: clear staging each run
            hook.run("TRUNCATE TABLE airflow_db.todos_staging")

            values = [(item["id"], item["title"]) for item in data]

            hook.insert_rows(
                table="airflow_db.todos_staging",
                rows=values,
                target_fields=["id", "title"]
            )
            logging.info(f"Inserted {len(values)} records into staging")
            logging.info(f"Sample staging record: {values[:10]}")
        except Exception as e:
            logging.error(f"Error loading data to staging: {e}")
            raise

    # 🔹 STEP 3: TRANSFORM + LOAD TO FINAL
    @task
    def transform_and_load():
        try:
            hook = MySqlHook(mysql_conn_id="mysql_conn")

            query = """
            INSERT INTO airflow_db.todos_final (id, title)
            SELECT id, UPPER(title)
            FROM airflow_db.todos_staging
            ON DUPLICATE KEY UPDATE
            title = VALUES(title)
            """

            hook.run(query)
            logging.info("Transformed and loaded data to final table")
            logging.info("final data sample: SELECT * FROM airflow_db.todos_final LIMIT 10")
        except Exception as e:
            logging.error(f"Error in transform and load: {e}")
            raise
    @task
    def verify_final():
        hook = MySqlHook(mysql_conn_id="mysql_conn")

        result = hook.get_records("""
            SELECT id, title 
            FROM airflow_db.todos_final 
            LIMIT 10
        """)

        logging.info("Final Table Data:")
        for row in result:
            logging.info(row)

        return result
    data = fetch_data()
    validate = validate_data(data)
    staging = load_to_staging(validate)
    staging >> transform_and_load() >> verify_final()

batch_api_to_mysql()