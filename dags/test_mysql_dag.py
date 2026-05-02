from airflow.decorators import dag, task
from datetime import datetime
from airflow.providers.mysql.hooks.mysql import MySqlHook

@dag(
    dag_id="test_mysql_connection",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False
)
def test_mysql():

    @task
    def fetch_data():
        return {"id": 1, "title": "hello airflow"}

    @task
    def load_to_mysql(data):
        hook = MySqlHook(mysql_conn_id="mysql_conn")

        query = """
            INSERT INTO airflow_db.todos (id, title)
            VALUES (%s, %s)
            ON DUPLICATE KEY UPDATE title = VALUES(title)
        """

        hook.run(query, parameters=(data["id"], data["title"]))

    data = fetch_data()
    load_to_mysql(data)

test_mysql()
