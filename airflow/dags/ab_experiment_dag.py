from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from datetime import datetime, timedelta
import subprocess

default_args = {
    'owner': 'data-engineer',
    'start_date': datetime(2026, 1, 22),
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}

dag = DAG('ab_experiment_reconciliation',
          default_args=default_args,
          schedule_interval='@daily')

# Handles late/missed kafka data
def run_batch_pipeline():
    subprocess.run(["spark-submit", "/opt/spark/batch_pipeline.py"])

batch_task = PythonOperator(
    task_id='run_batch_pipeline',
    python_callable=run_batch_pipeline,
    dag=dag
)
