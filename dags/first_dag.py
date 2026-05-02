from airflow import DAG
from airflow.decorators import task, dag
from airflow.operators.bash import BashOperator
from datetime import datetime   

@dag(
    dag_id='first_dag',
    )
def first_dag():
    
    @task
    def first_task():
        print("This is the first task")
        
    @task
    def second_task():
        print("This is the second task")
        
    @task
    def version_task():
        print("This is the version task")
        
    @task.bash
    def run_script():
        return "python3 /opt/airflow/scripts/etl.py"
    
    first = first_task()
    second = second_task()
    version = version_task()
    bash = run_script()
    
    first >> second >> version >> bash
    
first_dag()
    
    