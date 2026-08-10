from airflow.sdk import dag, task, asset
from pendulum import datetime, duration
from dags.13_assets import fetch_data
import os

@asset(
    schedule=fetch_data,
    uri="opt/airflow/logs/data/data_processed.txt",
    name="process_data"
)
def process_data(self):
    os.makedirs(os.path.dirname(self.uri), exist_ok=True)
    with open(self.uri, "w") as f:
        f.write(f"Data processed at {datetime.now('UTC')}\n")
    print(f"Data processed and written to {self.uri}")