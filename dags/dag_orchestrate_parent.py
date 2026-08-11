from dag_orchestrate_1 import first_orchestration_dag
from dag_orchestrate_2 import second_orchestration_dag
from airflow.sdk import dag, task
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

@dag(
    dag_id="orchestrate_parent_dag" 
)
def orchestrate_parent_dag():

    trigger_first_dag = TriggerDagRunOperator(
        task_id="trigger_first_orchestration_dag",
        trigger_dag_id="first_orchestration_dag",
        wait_for_completion=True
    )

    trigger_second_dag = TriggerDagRunOperator(
        task_id="trigger_second_orchestration_dag",
        trigger_dag_id="second_orchestration_dag",
        wait_for_completion=True
    )

    trigger_first_dag >> trigger_second_dag

orchestrate_parent_dag()    