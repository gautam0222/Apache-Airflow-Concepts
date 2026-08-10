from airflow.sdk import dag, task

@dag(
    dag_id="xcoms_dag_manual"
)
def xcoms_dag_manual():

    @task.python
    def first_task(**kwargs):

        ti = kwargs['ti']

        print("Extracting data from source")
        fetched_data = {"data": [1, 2, 3, 4, 5]}
        ti.xcom_push(key="return_result", value=fetched_data)

    @task.python
    def second_task(**kwargs): 

        ti = kwargs['ti']

        fetched_data = ti.xcom_pull(task_ids="first_task", key="return_result")
        transformed_data = [x * 2 for x in fetched_data["data"]]

        ti.xcom_push(key="return_result", value=transformed_data)

    @task.python
    def third_task(**kwargs):
        ti = kwargs['ti']
        data = ti.xcom_pull(task_ids="second_task", key="return_result")
        return sum(data)

    first=first_task()
    second=second_task()
    third=third_task()

    first >> second >> third

xcoms_dag_manual()