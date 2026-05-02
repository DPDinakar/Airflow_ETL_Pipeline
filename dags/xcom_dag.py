from airflow import DAG
from airflow.decorators import dag, task

@dag(
    dag_id='xcom_dag'
    )
def xcom_dag():
    
    @task
    def fetched_data():
        fetched_data = {"data": [1, 2, 3, 4, 5]}
        return fetched_data
    
    @task
    def process_data(fetched_data):
        processed_data = [x * 2 for x in fetched_data["data"]]
        return processed_data
    
    @task
    def print_data(processed_data):
        final_data = {"Processed data": processed_data}
        print(final_data)
        return final_data
    
    data = fetched_data()
    processed = process_data(data)
    final = print_data(processed)
    
    data >> processed >> final
    
xcom_dag()