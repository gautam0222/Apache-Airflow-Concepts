from airflow.sdk import dag, task

@dag(
    dag_id="xcoms_dag_auto"
)
def xcoms_dag_auto():

    @task.python
    def first_task():
        print("Extracting data from source")
        fetched_data = {"data": [1, 2, 3, 4, 5]}
        return fetched_data

    @task.python
    def second_task(data:dict):
        fetched_data = data["data"]
        transformed_data = [x * 2 for x in fetched_data]
        return transformed_data

    @task.python
    def third_task(data:list):
        return sum(data) 

    first=first_task()
    second=second_task(first)
    third=third_task(second)

xcoms_dag_auto()