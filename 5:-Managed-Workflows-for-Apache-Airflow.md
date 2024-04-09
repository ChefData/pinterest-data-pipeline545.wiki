# Managed Workflows for Apache Airflow

The following wiki illustrates how you can set up Airflow and use it to trigger Databricks jobs on AWS MWAA.

The emphasis in this wiki was on the integration of Apache Airflow and Amazon MWAA. Apache Airflow, an open-source platform designed for orchestrating workflows, provided a flexible and visual representation of complex data processing pipelines. The DatabricksSubmitRunOperator, a key component in Airflow, enabled the seamless submission and execution of Databricks jobs. Amazon MWAA, a fully managed service, simplified the deployment and operation of Apache Airflow, offering scalability and cost-effectiveness without the burden of managing underlying infrastructure.

The wiki also covered the setup of Airflow to trigger Databricks jobs on AWS MWAA, illustrating the process of creating a DAG, uploading it to the MWAA environment, and triggering the DAG to run a Databricks Notebook.

Overall, this Pinterest Data Pipeline Project provides a comprehensive guide for implementing a robust and scalable data processing solution in the AWS Cloud, with a particular focus on orchestrating workflows using Apache Airflow and Amazon MWAA.

In conclusion, this walkthrough has detailed the comprehensive process of emulating Pinterest's data processing system through batch processing using the AWS Cloud. The project involves configuring an EC2 Kafka client, connecting an MSK cluster to an S3 bucket, setting up an API in API Gateway, reading, cleaning, and querying data on Databricks, and setting up workflows in Airflow to trigger Databricks jobs.

Batch processing, as elucidated in the walkthrough, is a crucial data processing technique that involves collecting, processing, and storing data in scheduled intervals. Pinterest strategically employs batch processing in scenarios where immediate responses are not critical, enabling efficient resource utilisation, scalability, and systematic data management.

> [!Note]
>
> During this project, the AWS account had already been provided with access to an MWAA environment, 'Databricks-Airflow-env' and to its S3 bucket 'mwaa-dags-bucket'.
> Thus, the following were not required:
>
> - To create an API token in Databricks to connect to the AWS account
> - To set up the MWAA-Databricks connection
> - To create the `requirements.txt` file
>   - This informs `MWAA` which Python libraries are required to create a Databricks connection.
>   - This `requirements.txt` file will contain: `apache-airflow[databricks]`

## Setup Databricks jobs

Airflow allows users to define dependencies between tasks, ensuring that tasks are executed in the correct order. Tasks can be set to run sequentially, in parallel, or based on specific conditions. The tasks in Airflow are instances of the "operator" class and are implemented as small Python scripts. Since they are simply Python scripts, operators in Airflow can perform many tasks: they can poll for some precondition (also called a sensor) to be true before succeeding, perform ETL directly, or trigger external systems like Databricks.

For this project, five notebooks were created in Databricks to experiment with Airflow dependencies between tasks.

- The notebook [airflow_load_data.ipynb](databricks/airflow/airflow_load_data.ipynb) was created to directly load the data from the S3 bucket
- The notebook [airflow_clean_pin.ipynb](databricks/airflow/airflow_clean_pin.ipynb) was created to clean the df_pin data
- The notebook [airflow_clean_geo.ipynb](databricks/airflow/airflow_clean_geo.ipynb) was created to clean the df_geo data
- The notebook [airflow_clean_user.ipynb](databricks/airflow/airflow_clean_user.ipynb) was created to clean the df_user data
- The notebook [airflow_query_data.ipynb](databricks/airflow/airflow_query_data.ipynb) was created to query the cleaned data to gain valuable insights

When the workflow is run through the MWAA environment, the data will be loaded first, then all three cleaning jobs will be activated, and once the data has been cleaned, the data will be analysed.
![Alt text](README_Images/Airflow_Graph.png)

## Create a DAG

The AWS account was granted permission to upload and update the DAG `0ab336d6fcf7_dag` from the following file [0ab336d6fcf7_dag.py](../0ab336d6fcf7_dag.py) to the S3 bucket `mwaa-dags-bucket/dags/`. This DAG will run a Databricks Notebook on a daily schedule.

The file [0ab336d6fcf7_dag.py](../databricks/0ab336d6fcf7_dag.py) is essentially a script DAG which constructs three `DatabricksSubmitRunOperator` tasks and then sets the dependency at the end.

When using the DatabricksSubmitRunOperator, configuration parameters are provided that specify details about the Databricks job. This typically includes the Databricks workspace URL, an access token or personal access token (PAT) for authentication, the type of job to run (e.g., Spark job, Python script), and other job-specific settings.

The DatabricksSubmitRunOperator interacts with the Databricks Jobs API to submit and manage jobs. This API allows you to programmatically create, run, and monitor jobs on the Databricks platform.

## Upload the DAG to a MWAA environment

In the `S3` console:

- Navigate to the `dags/` folder.

![Alt text](README_Images/MWAA_mwaa-dags-bucket.png)

- Click 'Upload' and drag across the prepared Airflow DAG python file.

![Alt text](README_Images/MWAA_DAGS_Folder.png)

## Trigger a DAG that runs a Databricks Notebook

In the `MWAA` console

- Click `Open Airflow UI`
![Alt text](README_Images/MWAA_Airflow_environments.png)

- Once uploaded to the `DAGs` folder, the new DAG will be available in the Airflow UI on the MWAA environment under `paused DAGs`.
![Alt text](README_Images/MWAA_Airflow_folder.png)

- In order to manually trigger the DAG, it will first have to be unpaused.

- Click on the `DAG` name
![Alt text](README_Images/Airflow_Tree.png)

- Coloured blocks show the status of the `DatabricksSubmitRunOperator`.
  - A successful run will be shown with green blocks.
  - Hover over the blocks to gain more insight into potential errors.

The batch data has now been uploaded, cleaned and then sent to AWS MWAA for further processing to orchestrate the data workflow.

Further details about the workflow can be seen in the tabs within the Airflow UI, such as a calendar and a Gantt chart.
![Alt text](README_Images/Airflow_Calendar.png)
![Alt text](README_Images/Airflow_Gantt.png)
