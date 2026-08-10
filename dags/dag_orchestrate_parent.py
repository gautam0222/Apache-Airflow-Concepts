from dag_orchestrate_1 import first_orchestration_dag
from dag_orchestrate_2 import second_orchestration_dag
from airflow.sdk import dag, task

@dag(
    dag_id="orchestrate_parent_dag" 
)
def orchestrate_parent_dag():

    @task.python
    def trigger_first_orchestration_dag():
        first_orchestration_dag()

    @task.python
    def trigger_second_orchestration_dag():
        second_orchestration_dag()

    trigger_first_orchestration_dag() >> trigger_second_orchestration_dag()

orchestrate_parent_dag()