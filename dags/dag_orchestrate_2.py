from airflow.sdk import dag, task

@dag(
    dag_id="second_orchestration_dag"
)
def second_orchestration_dag():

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

second_orchestration_dag()