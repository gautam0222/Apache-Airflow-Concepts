from airflow.sdk import dag, task
from pendulum import datetime
from airflow.timetables.events import EventTimetable

special_dates = EventTimetable(
    events=[
        datetime(year=2023, month=1, day=1, tz="UTC"),
        datetime(year=2023, month=1, day=15, tz="UTC"),
        datetime(year=2023, month=1, day=31, tz="UTC")
    ]
)

@dag(
    schedule=special_dates,
    start_date=datetime(year=2023, month=1, day=1, tz="UTC"),
    end_date=datetime(year=2023, month=1, day=31, tz="UTC"),
    is_paused_upon_creation=False,
    catchup=True
)
def special_event_dag():

    @task.python
    def special_event_task(**kwargs):
        execution_date = kwargs["logical_date"]
        print(f"Executing special event task for {execution_date}")

    special_event_task()

special_event_dag()


