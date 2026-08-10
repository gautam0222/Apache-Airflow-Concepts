from airflow.sdk import dag, task

@dag(
    dag_id="first_orchestration_dag"
)
def first_orchestration_dag():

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

first_orchestration_dag()