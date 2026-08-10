from airflow.sdk import dag, task
from pendulum import datetime, duration
from airflow.timetables.cron import DeltaTriggerTimetable

@dag(
    dag_id="third_schedule_dag",
    start_date=datetime(year=2023, month=1, day=1, tz="UTC"),
    schedule=DeltaTriggerTimetable(duration="1 day"),
    end_date=datetime(year=2023, month=1, day=31, tz="UTC"),
    is_paused_upon_creation=False,
    catchup=True
)
def third_schedule_dag():

    @task.python
    def first_task():
        print("Hello World")

    @task.python
    def second_task():
        print("Hello World Again")

    @task.python
    def third_task():
        print("Hello World Again and Again")

    first_task() >> second_task() >> third_task()

third_schedule_dag()