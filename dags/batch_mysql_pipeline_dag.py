from airflow.decorators import dag, task
from datetime import datetime
from airflow.providers.mysql.hooks.mysql import MySqlHook

@dag(
    dag_id="batch_mysql_pipeline"
)
def batch_mysql_pipeline():

    @task
    def fetch_data():
        return [
            {"id": 1, "title": "task1"},
            {"id": 2, "title": "task2"},
            {"id": 3, "title": "task3"},
        ]

    @task
    def transform(row):
        return {
            "id": row["id"],
            "title": row["title"].upper()
        }

    @task
    def load_to_mysql(row):
        from airflow.providers.mysql.hooks.mysql import MySqlHook

        hook = MySqlHook(mysql_conn_id="mysql_conn")

        query = """
        INSERT INTO airflow_db.todos (id, title)
        VALUES (%s, %s)
        ON DUPLICATE KEY UPDATE title = VALUES(title)
        """

        hook.run(query, parameters=(row["id"], row["title"]))
        
    data = fetch_data()
    transformed = transform.expand(row=data)
    load_to_mysql.expand(row=transformed)
    
batch_mysql_pipeline()