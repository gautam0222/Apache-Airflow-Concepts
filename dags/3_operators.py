from airflow.sdk import dag, task
from airflow.operators.bash import BashOperator

@dag(
    dag_id="bash_dag"
)
def bash_dag():

    @task.python
    def first_task():
        print("Hello World")

    @task.python
    def second_task():
        print("Hello World Again")

    @task.bash
    def bash_task_modern():
        return "echo https://airflow.apache.org/docs/apache-airflow/stable/tutorial.html"

    bash_task_oldschool= BashOperator(
        task_id="bash_task_oldschool",
        bash_command="echo https://airflow.apache.org/docs/apache-airflow/stable/tutorial.html"
    )

    first_task() >> second_task() >> bash_task_modern() >> bash_task_oldschool()

bash_dag()