from airflow.sdk import dag, task
from pendulum import datetime
from airflow.timetables.cron import CronTimetable

@dag(
    dag_id="second_schedule_dag",
    start_date=datetime(year=2023, month=1, day=1, tz="UTC"),
    schedule=CronTimetable("0 16 * * MON-FRI",timezone="UTC"),
    end_date=datetime(year=2023, month=1, day=31, tz="UTC"),
    is_paused_upon_creation=False,
    catchup=True
)
def second_schedule_dag():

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

second_schedule_dag()