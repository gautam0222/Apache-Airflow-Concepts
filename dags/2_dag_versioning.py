from airflow.sdk import dag, task

@dag(
    dag_id="versioned_dag"
)
def versioned_dag():

    @task.python
    def first_task():
        print("Hello World")

    @task.python
    def second_task():
        print("Hello World Again")

    @task.python
    def third_task():
        print("Hello World Again and Again")

    @task.python
    def fourth_task():
        print("Hello World Again and Again and Again")

    first_task() >> second_task() >> third_task() >> fourth_task()

versioned_dag()