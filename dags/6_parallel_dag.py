from airflow.sdk import dag, task

@dag(
    dag_id="parallel_dag"
)
def parallel_dag():

    @task.python
    def first_task(**kwargs):
        print("Extracting data from source")
        ti = kwargs['ti']
        extracted_data_dict = {"api_extracted_data": [1, 2, 3],
                               "db_extracted_data": [4, 5, 6],
                               "s3_extracted_data": [7, 8, 9]}
        ti.xcom_push(key="return_value", value=extracted_data_dict)

    @task.python
    def second_task(**kwargs):
        ti= kwargs['ti']
        api_extracted_data = ti.xcom_pull(task_ids="first_task", key="return_value")["api_extracted_data"]
        print(f"Transforming API data: {api_extracted_data}")
        transformed_api_data = [x * 2 for x in api_extracted_data]
        ti.xcom_push(key="return_value", value=transformed_api_data)

    @task.python
    def third_task(**kwargs):
        ti= kwargs['ti']
        db_extracted_data = ti.xcom_pull(task_ids="first_task", key="return_value")["db_extracted_data"]
        print(f"Transforming DB data: {db_extracted_data}")
        transformed_db_data = [x * 2 for x in db_extracted_data]
        ti.xcom_push(key="return_value", value=transformed_db_data)

    @task.python
    def fourth_task(**kwargs):
        ti= kwargs['ti']
        s3_extracted_data = ti.xcom_pull(task_ids="first_task", key="return_value")["s3_extracted_data"]
        print(f"Transforming S3 data: {s3_extracted_data}")
        transformed_s3_data = [x * 2 for x in s3_extracted_data]
        ti.xcom_push(key="return_value", value=transformed_s3_data)

    @task.bash
    def load_task(**kwargs):
        ti= kwargs['ti']
        transformed_api_data = ti.xcom_pull(task_ids="second_task", key="return_value")
        transformed_db_data = ti.xcom_pull(task_ids="third_task", key="return_value")
        transformed_s3_data = ti.xcom_pull(task_ids="fourth_task", key="return_value")
        return f"echo Loading transformed data: {transformed_api_data + transformed_db_data + transformed_s3_data}"

    first_task >> [second_task(), third_task(), fourth_task()] >> load_task()

parallel_dag()