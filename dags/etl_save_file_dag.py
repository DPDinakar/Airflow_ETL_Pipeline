from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime
from airflow.decorators import dag, task
import requests
import json
import logging


@dag(
    dag_id='etl_save_file',
    )
def etl_save_file():
    
    @task
    def etl_file_pipeline():
        url = "https://jsonplaceholder.typicode.com/todos/1"
        response = requests.get(url)
        data = response.json()
        logging.info(f"Fetched data: {data}")
        return data
    
    @task
    def process_data(data):
        processed_data = {
            "id": data["id"],
            "title": data["title"].upper(),
        }
        logging.info(f"Processed data: {processed_data}")
        return processed_data
    
    @task
    def save_to_file(processed_data):
        file_path = "/tmp/output.json"
        with open(file_path, 'w') as f:
            json.dump(processed_data, f)
        logging.info(f"Data saved to {file_path}")
        
    data = etl_file_pipeline()
    processed = process_data(data)
    save_to_file(processed)
    

etl_save_file()
        