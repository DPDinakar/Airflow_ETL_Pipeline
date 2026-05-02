from airflow.decorators import dag, task
from datetime import datetime
from airflow.providers.mysql.hooks.mysql import MySqlHook

@dag(
    dag_id="new_mysql_dag",
)
def new_mysql_dag():
    @task
    def fetch():
        import requests
        return requests.get("https://jsonplaceholder.typicode.com/todos/1").json()
    
    @task
    def transform(data):
        return {
            "id": data["id"],
            "title": data["title"].upper()
        }
        
    @task
    def load(data):
        hook = MySqlHook(mysql_conn_id="mysql_conn")

        hook.run(
            """
            INSERT INTO airflow_db.todos (id, title) VALUES (%s, %s)
            ON DUPLICATE KEY UPDATE 
            title = VALUES(title)
            """,          
            parameters=(data["id"], data["title"])
        )
        
    data = fetch()
    processed = transform(data)
    load(processed)
    
new_mysql_dag()